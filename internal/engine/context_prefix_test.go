package engine

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/contextbuilder"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/cloudwego/eino/schema"
)

func TestDecodeSnapshotRejectsUnsupportedPolicy(t *testing.T) {
	snapshot := contextbuilder.Snapshot{
		MemoryMode: contextbuilder.MemoryOff,
		Policy:     contextbuilder.Policy{Version: "context-v4"},
	}
	// EncodeSnapshot rejects unsupported policies, so reproduce the stored envelope directly.
	payload, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	run := &durable.Run{ContextSnapshot: durable.ContextSnapshot{
		Format:        contextbuilder.SnapshotFormatV1,
		PolicyVersion: snapshot.Policy.Version,
		Digest:        durable.Hash(payload),
		Payload:       payload,
	}}
	if _, err := decodeSnapshot(run); !errors.Is(err, contextbuilder.ErrUnsupportedPolicy) {
		t.Fatalf("decodeSnapshot error = %v, want unsupported policy", err)
	}
}

func TestModelSnapshotDefaultPolicy(t *testing.T) {
	if got := (&execution{run: &durable.Run{}}).modelSnapshot().Policy.Version; got != contextbuilder.PolicyVersionV5 {
		t.Fatalf("fallback snapshot uses %s", got)
	}
}

func TestCompactionThreshold(t *testing.T) {
	for _, tc := range []struct {
		pct     int
		usedPct int64
		trigger bool
	}{
		{pct: 0, usedPct: 79, trigger: false},
		{pct: 0, usedPct: 80, trigger: true},
		{pct: 75, usedPct: 79, trigger: true},
		{pct: 95, usedPct: 85, trigger: false},
	} {
		s := &execution{
			run:                             &durable.Run{Spec: durable.Spec{Query: "query"}},
			compactionProactiveThresholdPct: tc.pct,
			snapshot: &contextbuilder.Snapshot{
				Policy: contextbuilder.Policy{Version: contextbuilder.PolicyVersionV5},
			},
		}
		input := []*schema.Message{schema.UserMessage("query")}
		for _, id := range []string{"early", "late"} {
			input = append(
				input,
				schema.AssistantMessage(
					"",
					[]schema.ToolCall{
						{
							ID:       id,
							Function: schema.FunctionCall{Name: "lookup", Arguments: "{}"},
						},
					},
				),
				schema.ToolMessage(strings.Repeat("data", 3000), id),
			)
		}
		_, full, _, err := s.prepareModelInput(t.Context(), input, nil, 0, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		// Without a summarizer, the fallback ladder makes the trigger observable.
		for _, budget := range []contextbuilder.Budget{
			{MaxInputBytes: full.InputBytes * 100 / tc.usedPct},
			{ContextWindow: full.InputTokens*100/tc.usedPct + 100, OutputReserve: 100},
		} {
			s.snapshot.Budget = budget
			_, got, _, err := s.prepareModelInput(t.Context(), input, nil, 0, 0, 0)
			if err != nil || (got.LadderPreviewed > 0) != tc.trigger {
				t.Fatalf("%+v budget=%+v info=%+v error=%v", tc, budget, got, err)
			}
		}
	}
}

func TestFullCutRequiresPairedIDs(t *testing.T) {
	batch := func(ids ...string) durable.SessionMessage {
		m := durable.SessionMessage{Message: durable.Message{Role: "assistant"}}
		for _, id := range ids {
			m.ToolCalls = append(m.ToolCalls, durable.ToolCall{ID: id})
		}
		return m
	}
	result := func(id string) durable.SessionMessage {
		return durable.SessionMessage{Message: durable.Message{Role: "tool", ToolCallID: id}}
	}
	for _, rows := range [][]durable.SessionMessage{
		{batch("a", "b"), result("a"), result("a")},
		{batch("a", "b"), result("b")},
		{batch("a"), batch("b"), result("a"), result("b")},
		{batch(""), result("")},
		{batch("a", "a"), result("a")},
	} {
		if _, err := compactionCut(rows, true); !errors.Is(err, durable.ErrConflict) {
			t.Fatalf("accepted unpaired rows %+v error=%v", rows, err)
		}
	}
	rows := []durable.SessionMessage{batch("a", "b"), result("b"), result("a")}
	for _, tc := range []struct {
		full bool
		want int
	}{{full: false, want: 0}, {full: true, want: 3}} {
		if cut, err := compactionCut(rows, tc.full); err != nil || cut != tc.want {
			t.Fatalf("full=%t cut=%d error=%v", tc.full, cut, err)
		}
	}
	if cut, err := compactionCut(append(rows, batch("c"), result("c")), true); err != nil || cut != 3 {
		t.Fatalf("multi-batch cut=%d error=%v", cut, err)
	}
	// Partial cuts only validate rows[:cut] (matching durable.validateCompactionBoundary);
	// an incomplete kept tail must not fail the cut with ErrConflict.
	if cut, err := compactionCut(append(rows, batch("c", "d"), result("c")), false); err != nil || cut != 3 {
		t.Fatalf("partial cut with incomplete tail=%d error=%v", cut, err)
	}
}

func TestCheckpointIgnoresLegacyTopLevelFileIndex(t *testing.T) {
	const legacy = `{
		"version":3, "checkpoint":"YWJj",
		"artifactFiles":[{"uri":"/obsolete"}],
		"pendingCompaction":{"artifactFiles":[{"uri":"/pending"}]},
		"compactedArtifacts":[{"firstKeptSeq":3,"files":[{"uri":"/active"}]}]
	}`
	var s execution
	if err := json.Unmarshal([]byte(legacy), &s.state); err != nil {
		t.Fatal(err)
	}
	pending := s.state.PendingCompaction
	active := s.state.activeCompactedArtifacts(3)
	if s.state.Version != 3 || string(s.state.Checkpoint) != "abc" ||
		pending == nil || len(pending.ArtifactFiles) != 1 || pending.ArtifactFiles[0].URI != "/pending" ||
		len(active) != 1 || active[0].URI != "/active" {
		t.Fatalf("recovered checkpoint = %s", s.encode())
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(s.encode(), &fields); err != nil {
		t.Fatal(err)
	}
	if _, ok := fields["artifactFiles"]; ok {
		t.Fatal("obsolete top-level file index survived the checkpoint rewrite")
	}
}

func TestArtifactGenerationsAndVisibleCalls(t *testing.T) {
	file := func(path, action string) durable.FileArtifact {
		return durable.FileArtifact{Path: path, Action: action}
	}
	row := func(seq int64, id string, files ...durable.FileArtifact) durable.SessionMessage {
		return durable.SessionMessage{
			Seq:     seq,
			Message: durable.Message{Role: "tool", ToolCallID: id, Artifacts: files},
		}
	}
	var state State
	state.stageCompactedArtifacts(0, 3, []durable.SessionMessage{row(2, "a", file("/a", "written"))})
	state.stageCompactedArtifacts(3, 5, []durable.SessionMessage{row(4, "b", file("/a", "edited"))})
	encoded, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	var recovered State
	if err := json.Unmarshal(encoded, &recovered); err != nil {
		t.Fatal(err)
	}
	if recovered.activeCompactedArtifacts(0) != nil || recovered.activeCompactedArtifacts(2) != nil ||
		recovered.activeCompactedArtifacts(4)[0].Action != "written" || recovered.activeCompactedArtifacts(5)[0].Action != "edited" {
		t.Fatalf("wrong generations: %s", encoded)
	}
	recovered.stageCompactedArtifacts(3, 7, []durable.SessionMessage{row(6, "c", file("/c", "written"))})
	if got := recovered.activeCompactedArtifacts(7); len(recovered.CompactedArtifacts) != 2 || len(got) != 2 ||
		got[0].URI != "/c" || got[1].Action != "written" || recovered.activeCompactedArtifacts(5)[0].Action != "written" {
		t.Fatalf("stale pending generation survived: %+v", recovered.CompactedArtifacts)
	}
	turn := projectedTurn{originals: map[string]*schema.Message{"tool:x": schema.ToolMessage("ok", "x")}}
	live := turn.liveArtifactFiles(durable.ContextProjection{FirstKeptSeq: 7, Messages: []durable.SessionMessage{
		row(5, "x", file("/old", "written")), row(7, "missing", file("/missing", "written")),
		row(8, "x", file("/a", "written"), file("/b", "written"), file("/a", "edited")),
	}})
	if got := live["x"]; len(live) != 1 || len(got) != 2 || got[0].URI != "/a" || got[0].Action != "edited" ||
		got[1].URI != "/b" || got[1].Source != "workspace" || !got[1].Accessible {
		t.Fatalf("live files=%+v", live)
	}
}
