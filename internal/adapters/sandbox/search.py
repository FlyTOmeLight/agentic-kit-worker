import base64
import errno
import json
import os
import posixpath
import re
import shutil
import stat
import subprocess
import sys
from collections import deque
from contextlib import ExitStack, closing, contextmanager, nullcontext
from itertools import islice
from threading import Thread

FILE_LIMIT = 50 * 1024 * 1024
CHUNK = 64 * 1024
OUTPUT_LIMIT = 384 * 1024
OUTPUT_ERROR = "search output exceeds 384 KiB. Narrow the search or reduce context."


class InputError(Exception):
    pass


def glob_regex(pattern):
    # Translate glob tokens while keeping ordinary wildcards inside a path segment.
    tokens = r"\\.|(?<![^/{,])\*\*/|\*+|\[(?:\\.|[^\]\\])+\]|."
    symbols = {"**/": "(?:.*/)?", "?": "[^/]", "{": "(?:", "}": ")"}
    depth = 0

    def translate(match):
        nonlocal depth
        token = match[0]
        depth += (token == "{") - (token == "}")
        if token == "**":
            start, end = match.span()
            recursive = (not start or pattern[start - 1] in "/{,") and (end == len(pattern) or pattern[end] in "},")
            return ".*" if recursive else "[^/]*"
        if token in symbols:
            return symbols[token]
        if token.startswith("*"):
            return "[^/]*"
        if token.startswith("["):
            chars = token[1:-1]
            if chars.startswith("!"):
                chars = "^" + chars[1:]
            return "(?!/)[" + chars + "]"
        if token == "," and depth:
            return "|"
        return re.escape(token.removeprefix("\\"))

    try:
        return re.compile(re.sub(tokens, translate, pattern, flags=re.S), re.S).fullmatch
    except (re.error, RecursionError):
        raise InputError("invalid search glob")


DIR = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
FILE = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK


class SymlinkError(InputError):
    def __init__(self):
        super().__init__("search path must not use symbolic links")


@contextmanager
def open_path(base, path, flags=DIR):
    fd = os.open("/", DIR) if base is None else os.dup(base)
    try:
        parts = path.strip("/").split("/")
        for index, part in enumerate(parts):
            if part in ("", ".."):
                raise InputError("invalid search path")
            try:
                child = os.open(part, flags if index == len(parts) - 1 else DIR, dir_fd=fd)
            except OSError as error:
                if error.errno == errno.ELOOP or (
                    error.errno == errno.ENOTDIR
                    and stat.S_ISLNK(os.stat(part, dir_fd=fd, follow_symlinks=False).st_mode)
                ):
                    raise SymlinkError() from error
                raise
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


def walk_files(base):
    # Keep directory descriptors out of the traversal stack.
    pending = [(".", True)]
    while pending:
        path, directory = pending.pop()
        if not directory:
            yield path
            continue
        try:
            with open_path(base, path) as fd:
                children = []
                for name in sorted(os.listdir(fd), reverse=True):
                    if re.search(r"[\udc80-\udcff]", name):
                        continue
                    try:
                        mode = os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode
                    except FileNotFoundError:
                        continue
                    if stat.S_ISDIR(mode) or stat.S_ISREG(mode):
                        child = name if path == "." else path + "/" + name
                        children.append((child, stat.S_ISDIR(mode)))
        except (FileNotFoundError, NotADirectoryError, SymlinkError):
            continue
        pending.extend(children)


def read_file(fd):
    info = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode) or info.st_size > FILE_LIMIT:
        return None
    with os.fdopen(os.dup(fd), "rb") as source:
        data = source.read(FILE_LIMIT + 1)
        source.seek(0)
    if len(data) <= FILE_LIMIT and b"\0" not in data:
        return data


def workspace_file(base, name, contents=True, max_size=None):
    try:
        if not contents:
            parent, leaf = posixpath.split(name)
            with open_path(base, parent or ".") as fd:
                info = os.stat(leaf, dir_fd=fd, follow_symlinks=False)
                return stat.S_ISREG(info.st_mode) and (max_size is None or info.st_size <= max_size)
        with open_path(base, name, FILE) as fd:
            return read_file(fd)
    except (FileNotFoundError, NotADirectoryError, SymlinkError):
        return None


def context(data, start, end, before, after):
    newline = b"\n" if isinstance(data, bytes) else "\n"
    for _ in range(before):
        if not start:
            break
        start = data.rfind(newline, 0, start - 1) + 1
        if end - start > OUTPUT_LIMIT:
            raise InputError(OUTPUT_ERROR)
    for _ in range(after):
        if end == len(data):
            break
        found = data.find(newline, end)
        end = len(data) if found < 0 else found + 1
        if end - start > OUTPUT_LIMIT:
            raise InputError(OUTPUT_ERROR)
    if end - start > OUTPUT_LIMIT:
        raise InputError(OUTPUT_ERROR)
    return data[start:end]


def match_spans(regex, data):
    newline = b"\n" if isinstance(data, bytes) else "\n"
    line = 1
    start = 0
    for match in regex.finditer(data):
        last = max(match.start(), match.end() - 1)
        if last < start:
            continue
        # Advance to the first affected physical line. start also marks the
        # end of all previously emitted lines, so overlapping hits are skipped.
        jump = data.rfind(newline, start, match.start())
        if jump >= 0:
            line += data.count(newline, start, jump + 1)
            start = jump + 1
        while start <= last and start < len(data):
            found = data.find(newline, start)
            end = len(data) if found < 0 else found + 1
            yield line, start, end
            line, start = line + 1, end


def write_snapshot(stream, data):
    try:
        with stream:
            view = memoryview(data)
            for i in range(0, len(view), CHUNK):
                stream.write(view[i:i + CHUNK])
    except OSError:
        # The search can finish or be killed before consuming all of stdin.
        pass


@contextmanager
def ripgrep(args, snapshot=None):
    source = subprocess.PIPE if snapshot is not None else subprocess.DEVNULL
    proc = subprocess.Popen(args, stdin=source, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    writer = None
    try:
        if snapshot is not None:
            writer = Thread(target=write_snapshot, args=(proc.stdin, snapshot))
            writer.start()
        yield proc
    finally:
        if proc.poll() is None:
            proc.kill()
        if writer is not None and writer.ident is not None:
            writer.join()
        if proc.stdin is not None:
            proc.stdin.close()
        proc.stdout.close()
        proc.wait()


class Fields:
    """Read a bounded field without treating newlines in filenames as separators."""
    def __init__(self, stream):
        self.stream = stream
        self.pending = b""

    def read(self, separator, limit):
        value = bytearray()
        while chunk := self.pending or self.stream.read1(8192):
            field, found, self.pending = chunk.partition(separator)
            if limit:
                if len(value) + len(field) > limit:
                    raise InputError(OUTPUT_ERROR)
                value.extend(field)
            if found:
                return bytes(value)
        return bytes(value) if value else None


def rg_rows(proc, validation, base, single, includes):
    fields = Fields(proc.stdout)
    previous = None
    source = None
    while True:
        if single is None:
            name = fields.read(b"\0", 16384)
            if name is None:
                break
            name = name.decode("utf-8", errors="surrogateescape").removeprefix("./")
            if name != previous:
                source = None
                if not re.search(r"[\udc80-\udcff]", name) and includes(name):
                    source = workspace_file(base, name)
                previous = name
        else:
            name, source = single
        if source is None:
            if fields.read(b"\n", 0) is None:
                break
            continue
        number = fields.read(b":", 32)
        if number is None:
            break
        line, start = int(number), int(fields.read(b":", 32))
        text = fields.read(b"\n", OUTPUT_LIMIT)
        newline = source.find(b"\n", start)
        end = len(source) if newline < 0 else newline + 1
        # Validate directory hits against the file opened through the directory FD.
        if end - start > OUTPUT_LIMIT:
            raise InputError(OUTPUT_ERROR)
        original = source[start:end]
        if start >= end or text.removesuffix(b"\r") != original.removesuffix(b"\n").removesuffix(b"\r"):
            raise RuntimeError("search file changed during ripgrep")
        yield name, source, line, start, end
    check_exit(proc.wait(), validation)


def stream_rows(fd, regex, before, after):
    info = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode) or info.st_size > FILE_LIMIT:
        return
    with os.fdopen(os.dup(fd), "rb") as source:
        length = 0
        while chunk := source.read(CHUNK):
            length += len(chunk)
            if length > FILE_LIMIT or b"\0" in chunk:
                return
        source.seek(0)
        previous = deque()
        previous_bytes = 0
        number = 0

        def read_line(bounded=True):
            remaining = length - source.tell()
            if remaining <= 0:
                return b""
            if bounded:
                line = source.readline(min(OUTPUT_LIMIT + 1, remaining))
                if len(line) > OUTPUT_LIMIT:
                    raise InputError(OUTPUT_ERROR)
                return line
            return source.readline(remaining)

        while line := read_line(False):
            number += 1
            text = line[:-1].removesuffix(b"\r") if line.endswith(b"\n") else line
            over = len(line) > OUTPUT_LIMIT
            if over and (
                len(text) > 32 * 1024 * 1024
                or (len(text) > 16 * 1024 * 1024 and re.search(b"[\xf0-\xf7]", text))
            ):
                raise InputError("regex search on huge single-line files requires ripgrep in the sandbox image")
            if regex.search(text.decode("utf-8", errors="replace")):
                if over:
                    raise InputError(OUTPUT_ERROR)
                if len(previous) < min(before, number - 1):
                    raise InputError(OUTPUT_ERROR)
                match = bytearray().join(previous)
                match.extend(line)
                position = source.tell()
                for _ in range(after):
                    following = read_line(True)
                    if not following:
                        break
                    match.extend(following)
                    if len(match) > OUTPUT_LIMIT:
                        raise InputError(OUTPUT_ERROR)
                source.seek(position)
                if len(match) > OUTPUT_LIMIT:
                    raise InputError(OUTPUT_ERROR)
                yield number, bytes(match)
            if before:
                if over:
                    previous.clear()
                    previous_bytes = 0
                else:
                    previous.append(line)
                    previous_bytes += len(line)
                    while len(previous) > before or previous_bytes > OUTPUT_LIMIT:
                        previous_bytes -= len(previous.popleft())
            del line, text


def ascii_byte_safe(pattern):
    if not pattern.isascii():
        return False
    for token in re.findall(r"\\.|[^\\]", pattern, re.S):
        if token in (r"\w", r"\W", r"\d", r"\D", r"\s", r"\S", r"\b", r"\B", r"\u", r"\U", r"\N"):
            return False
    return True


def python_rows(req, base, single, includes, before, after):
    pattern = req["Pattern"]
    in_class = False
    for token in re.findall(r"\\[pP]\{|\\.|\[:\^?[a-z]+:\]|\[|\]", pattern, re.S):
        if token in (r"\p{", r"\P{") or (in_class and token.startswith("[:")):
            raise InputError("grep pattern uses regex syntax that requires ripgrep in the sandbox image")
        if token in ("[", "]"):
            in_class = token == "["
    multiline = req.get("Multiline")
    use_bytes = multiline and ascii_byte_safe(pattern)
    flags = (re.M | re.S if multiline else 0) | (re.I if req.get("IgnoreCase") else 0)
    try:
        regex = re.compile(pattern.encode("ascii") if use_bytes else pattern, flags)
    except (re.error, RecursionError):
        raise InputError("invalid grep regular expression")

    for name in walk_files(base) if single is None else (single,):
        if not includes(name):
            continue
        try:
            with (open_path(base, name, FILE) if single is None else nullcontext(base)) as fd:
                if not multiline:
                    for line, data in stream_rows(fd, regex, before, after):
                        yield name, line, data
                    continue
                data = read_file(fd)
        except (FileNotFoundError, NotADirectoryError, SymlinkError):
            continue
        if not data:
            continue
        if not use_bytes:
            if len(data) > 32 * 1024 * 1024 or (len(data) > 16 * 1024 * 1024 and re.search(b"[\xf0-\xf7]", data)):
                raise InputError("multiline Unicode regex on large files requires ripgrep in the sandbox image")
            data = data.decode("utf-8", errors="replace")
        for line, start, end in match_spans(regex, data):
            yield name, line, context(data, start, end, before, after)
        del data


def file_rows(base, proc, includes, max_size=None):
    fields = Fields(proc.stdout)
    while raw := fields.read(b"\0", 16384):
        name = raw.decode("utf-8", errors="surrogateescape").removeprefix("./")
        if not re.search(r"[\udc80-\udcff]", name) and includes(name) and workspace_file(base, name, False, max_size):
            yield name
    check_exit(proc.wait())


def literal_glob(name):
    return "/" + "".join("\\" + ch if ch in "\\[]*?{}" else ch for ch in name)


def rg_matches(args, expression, listing, filters, base, single, includes):
    validation = args + expression + ["-"]
    if single is not None:
        snapshot = read_file(base) if includes(single) else None
        with ripgrep(args + ["--text"] + expression + ["-"], snapshot) as proc:
            yield from rg_rows(proc, validation, base, (single, snapshot), includes)
        return
    command = args + ["--with-filename", "--null"]
    if listing is None:
        with ripgrep(command + filters + expression + ["."]) as proc:
            yield from rg_rows(proc, validation, base, None, includes)
        return

    # Use rg only to list glob candidates before opening the true intersection.
    with ripgrep(listing) as proc:
        names = file_rows(base, proc, includes, FILE_LIMIT)
        batch = list(islice(names, 128))
        if not batch:
            with ripgrep(validation) as check:
                yield from rg_rows(check, validation, base, ("", None), includes)
        while batch:
            batch_globs = [arg for name in batch for arg in ("--glob", literal_glob(name))]
            # Keep directory mode so rg still enforces --max-filesize and --no-follow.
            with ripgrep(command + batch_globs + expression + ["."]) as grep:
                yield from rg_rows(grep, validation, base, None, includes)
            batch = list(islice(names, 128))


def check_exit(code, validation=None):
    if code == 2 and validation:
        check = subprocess.run(validation, input=b"", stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if check.returncode == 2:
            raise InputError("invalid grep regular expression")
    if code not in (0, 1):
        raise RuntimeError("ripgrep failed with exit code %d" % code)


def encode_results(rows, path, single):
    results = []
    size = 2
    for name, line, data in rows:
        item = {"Path": path if single else posixpath.join(path, name)}
        if line is not None:
            if len(data) > OUTPUT_LIMIT:
                raise InputError(OUTPUT_ERROR)
            if isinstance(data, bytes):
                data = data.decode("utf-8", errors="replace")
            item.update(Line=line, Content=data.replace("\r\n", "\n").removesuffix("\n"))
        # Escape characters that would expand when execd JSON-encodes stdout.
        encoded = json.dumps(item, separators=(",", ":"), ensure_ascii=False)
        encoded = re.sub(r"[<>&\u2028\u2029]", lambda m: "\\u%04x" % ord(m[0]), encoded)
        size += len(encoded.encode("utf-8")) + bool(results)
        if size > OUTPUT_LIMIT:
            raise InputError(OUTPUT_ERROR)
        results.append((item["Path"], line or 0, encoded))
    return "[" + ",".join(row[2] for row in sorted(results)) + "]"


def search(req):
    workspace, path = req["Workspace"], req["Path"]
    if not workspace.startswith("/") or workspace == "/":
        raise InputError("invalid search workspace")
    if path != workspace and not path.startswith(workspace + "/"):
        raise InputError("search path escapes the workspace")

    pattern = req.get("Pattern")
    kind = "file or directory" if pattern else "directory"
    with ExitStack() as opened:
        try:
            root = opened.enter_context(open_path(None, workspace))
        except (FileNotFoundError, NotADirectoryError) as error:
            raise InputError("invalid search workspace") from error
        try:
            relative = path[len(workspace) + 1:]
            base = opened.enter_context(open_path(root, relative, FILE if pattern else DIR)) if relative else root
        except (FileNotFoundError, NotADirectoryError) as error:
            raise InputError("search path must be an existing " + kind) from error
        info = os.fstat(base)
        if stat.S_ISDIR(info.st_mode):
            os.fchdir(base)
            return search_open(req, base, None)
        if not pattern or not stat.S_ISREG(info.st_mode):
            raise InputError("search path must be an existing " + kind)
        if info.st_size > FILE_LIMIT:
            raise InputError("search file exceeds 50 MiB")
        return search_open(req, base, posixpath.basename(path))


def search_open(req, base, single):
    pattern = req.get("Pattern")
    glob = req.get("Glob", "")
    anchored = not pattern or "/" in glob
    matcher = glob_regex(glob) if glob else None
    suffix = req.get("Suffix", "")

    def includes(name):
        return name.lower().endswith(suffix) and (
            not matcher or matcher(name if anchored else posixpath.basename(name))
        )

    executable = shutil.which("rg")
    if not pattern and executable is None:
        files = (name for name in walk_files(base) if includes(name))
        return encode_results(((name, None, None) for name in islice(files, 200)), req["Path"], False)

    before, after = req.get("Before", 0), req.get("After", 0)
    if executable is None:
        with closing(python_rows(req, base, single, includes, before, after)) as rows:
            return encode_results(islice(rows, 100), req["Path"], single is not None)

    args = [executable, "--no-config", "--hidden", "--no-ignore", "--no-follow", "--sort=path"]
    filters = ["--glob", ("/" if anchored else "") + glob] if glob else []
    listing = args + ["--files", "--null"] + filters
    if not pattern:
        with ripgrep(listing) as proc:
            files = file_rows(base, proc, includes)
            return encode_results(((name, None, None) for name in islice(files, 200)), req["Path"], False)

    args += ["--no-heading", "--line-number", "--byte-offset", "--color=never",
             "--crlf", "--encoding", "none", "--max-filesize", str(FILE_LIMIT)]
    if req.get("Multiline"):
        args += ["--multiline", "--multiline-dotall"]
    if req.get("IgnoreCase"):
        args.append("--ignore-case")
    expression = ["-e", pattern, "--"]
    if not glob and suffix:
        filters = ["--iglob", "*" + suffix]
    candidates = listing if glob and suffix else None
    with closing(rg_matches(args, expression, candidates, filters, base, single, includes)) as rows:
        matches = ((name, line, context(data, start, end, before, after))
                   for name, data, line, start, end in islice(rows, 100))
        return encode_results(matches, req["Path"], single is not None)


try:
    request = json.loads(base64.b64decode(sys.argv[1]))
    sys.stdout.buffer.write(search(request).encode("utf-8"))
except InputError as error:
    # The Sandbox receipt exposes stdout to the caller for a correctable exit.
    print(error)
    sys.exit(2)
