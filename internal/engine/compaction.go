package engine

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/contextbuilder"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
	"github.com/cloudwego/eino/schema"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const summaryFailureLimit = 3

type SummaryInput struct {
	Spec            durable.Spec
	PreviousSummary string
	Messages        []durable.Message
	Steers          []string
	MaxOutputTokens int
	RecordUsage     func(ctx context.Context, usage *schema.TokenUsage, tokens int64, validatedSummary string) error
}

type SamePrefixSummaryInput struct {
	Spec            durable.Spec
	PrefixMessages  []*schema.Message
	Tools           []*schema.ToolInfo
	ToolChoice      string
	SummaryPrompt   string
	MaxOutputTokens int
	RecordUsage     func(ctx context.Context, usage *schema.TokenUsage, tokens int64, validatedSummary string, validationErr error) error
}

type SamePrefixSummarizer interface {
	SummarizeSamePrefix(context.Context, SamePrefixSummaryInput) (string, error)
}

var ErrModelUsageUnavailable = errors.New("model token usage unavailable")

type Summarizer interface {
	Summarize(context.Context, SummaryInput) (string, error)
}

func (s *execution) compactContext(
	ctx context.Context, snapshot *contextbuilder.Snapshot, projection durable.ContextProjection,
	counter contextbuilder.Counter, reactiveAttempt int, targetTokens, targetBytes int64, hardLimit bool,
	toolsDigest string, byteTrigger int64,
) (durable.ContextProjection, error) {
	rows := projection.Messages
	if len(rows) == 0 {
		return projection, nil
	}
	summary := projection.Summary
	var head []durable.Message
	if summary == "" {
		summary = snapshot.Materials.BaseSummary
		for _, group := range snapshot.Materials.History {
			for _, m := range group.Messages {
				msg := durable.Message{
					Role:       string(m.Role),
					Content:    m.Content,
					ToolCallID: m.ToolCallID,
				}
				if len(m.Attachments) > 0 {
					if msg.Content != "" {
						msg.Content += "\n\n"
					}
					msg.Content += contextbuilder.AttachmentSummaryText(m.Attachments)
				}
				for _, call := range m.ToolCalls {
					msg.ToolCalls = append(
						msg.ToolCalls,
						durable.ToolCall{
							ID:        call.ID,
							Name:      call.Name,
							Arguments: call.Arguments,
						},
					)
				}
				head = append(head, msg)
			}
		}
	}

	historicalCount := len(head)
	isV5 := snapshot.Policy.Version == contextbuilder.PolicyVersionV5
	var cut int
	if isV5 {
		var err error
		cut, err = compactionCutV5(rows, hardLimit || reactiveAttempt > 0)
		if err != nil {
			return projection, err
		}
	} else {
		cut = compactionCut(rows, counter, reactiveAttempt, targetTokens, targetBytes)
	}
	firstKept := rows[len(rows)-1].Seq + 1
	if cut < len(rows) {
		firstKept = rows[cut].Seq
	}
	var pins []compactedPin
	var latestSkillPin *compactedSkillPin
	toolNames := make(map[string]string)
	for _, row := range rows[:cut] {
		for _, call := range row.ToolCalls {
			toolNames[call.ID] = call.Name
		}
		if pin, ok := interactionPin(row); ok {
			pins = append(pins, pin)
		}
		if row.Role == "tool" && toolNames[row.ToolCallID] == loadSkillToolName {
			if skillPin, ok := buildSkillPin(row.Seq, row.Content); ok {
				latestSkillPin = skillPin
			}
		}
		if row.Kind != "User" {
			head = append(head, row.Message)
		} else if len(row.Attachments) > 0 {
			head = append(head, durable.Message{
				Role:    row.Role,
				Content: contextbuilder.AttachmentSummaryText(contextAttachments(row.Attachments)),
			})
		}
	}
	if len(head) == 0 && (summary == "" || projection.Summary != "") {
		return projection, nil
	}
	if request := s.samePrefixRequest(
		snapshot,
		projection,
		cut,
		reactiveAttempt,
		toolsDigest,
		byteTrigger,
		counter,
	); request != nil {
		pending := &PendingCompaction{
			SourceFirstKeptSeq: projection.FirstKeptSeq,
			TargetFirstKeptSeq: firstKept,
			Strategy:           "same_prefix",
			InteractionPins:    pins,
			SkillPin:           latestSkillPin,
			ArtifactFiles:      compactedFiles(rows[:cut]),
		}
		_, _, err := s.dispatchSummary(ctx, summaryDispatch{prefix: request, pending: pending}, 1)
		if err == nil {
			if err := s.reconcilePendingCompaction(ctx); err != nil {
				return projection, err
			}
			return durable.ContextProjection{
				Summary:      s.run.CompactedSummary,
				FirstKeptSeq: s.run.FirstKeptSeq,
				Messages:     rows[cut:],
			}, nil
		}
		var soft *summaryFailure
		if !errors.As(err, &soft) || s.state.InflightModel != nil || ctx.Err() != nil {
			return projection, err
		}
		// Only the final outcome of the whole plan counts toward the breaker.
		slog.WarnContext(ctx, "CompactionFallback", "strategy", "same_prefix", "reason", soft.Error())
	}
	// Keep the unqualified messages available for existing progress digests.
	messagePrefix := s.run.ID + ":"
	summaryHead := slices.Clone(head)
	for i := historicalCount; i < len(summaryHead); i++ {
		message := &summaryHead[i]
		message.ToolCallID = qualifySummaryStepID(messagePrefix, message.ToolCallID)
		message.ToolCalls = slices.Clone(message.ToolCalls)
		for j := range message.ToolCalls {
			call := &message.ToolCalls[j]
			call.ID = qualifySummaryStepID(messagePrefix, call.ID)
		}
	}
	summary, err := s.summarizeChunks(ctx, snapshot.Budget, counter, summary, summaryHead, head)
	if err != nil {
		if ctx.Err() != nil {
			return projection, ctx.Err()
		}
		if s.state.InflightModel != nil || hardSummaryError(err) {
			return projection, err
		}
		var soft *summaryFailure
		if !errors.As(err, &soft) {
			return projection, err
		}
		s.state.SummaryConsecutiveFailures++
		if err := s.store.SaveState(ctx, s.run.Lease(), s.encode()); err != nil {
			return projection, err
		}
		return projection, s.store.RecordCompactionFailure(ctx, s.run.Lease(), s.redactor.RedactError(soft))
	}
	s.state.SummaryConsecutiveFailures = 0
	// Save pins before advancing the boundary. A worker lost between these
	// writes will render the original rows and ignore pins at or after the cut.
	s.state.mergeCompactionPins(pins, latestSkillPin)
	if isV5 {
		s.state.stageCompactedArtifacts(projection.FirstKeptSeq, firstKept, rows[:cut])
	}
	summary = s.redactor.RedactString(summary)
	persistCtx, persistCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer persistCancel()
	if err := s.store.SaveState(persistCtx, s.run.Lease(), s.encode()); err != nil {
		return projection, err
	}
	if err := s.store.CompactRun(persistCtx, s.run.Lease(), summary, firstKept); err != nil {
		return projection, err
	}
	s.state.SummaryProgress = nil
	s.run.CompactedSummary, s.run.FirstKeptSeq = summary, firstKept
	return durable.ContextProjection{Summary: summary, FirstKeptSeq: firstKept, Messages: rows[cut:]}, nil
}

func (state *State) mergeCompactionPins(pins []compactedPin, latestSkillPin *compactedSkillPin) {
	for _, pin := range pins {
		alreadySaved := false
		for _, saved := range state.CompactedInteractionPins {
			if saved.Seq == pin.Seq {
				alreadySaved = true
				break
			}
		}
		if !alreadySaved {
			state.CompactedInteractionPins = append(state.CompactedInteractionPins, pin)
		}
	}
	if latestSkillPin != nil &&
		(state.CompactedSkillPin == nil || latestSkillPin.Seq > state.CompactedSkillPin.Seq) {
		state.CompactedSkillPin = latestSkillPin
	}
}

func (s *execution) reconcilePendingCompaction(ctx context.Context) error {
	pending := s.state.PendingCompaction
	if pending == nil {
		return nil
	}
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if s.run.FirstKeptSeq < pending.TargetFirstKeptSeq {
		s.state.mergeCompactionPins(pending.InteractionPins, pending.SkillPin)
		s.state.stageCompactedArtifactsWithFiles(
			pending.SourceFirstKeptSeq,
			pending.TargetFirstKeptSeq,
			pending.ArtifactFiles,
		)
		s.state.SummaryConsecutiveFailures = 0
		if err := s.store.SaveState(persistCtx, s.run.Lease(), s.encode()); err != nil {
			return err
		}
		if err := s.store.CompactRun(
			persistCtx,
			s.run.Lease(),
			pending.Summary,
			pending.TargetFirstKeptSeq,
		); err != nil {
			if errors.Is(err, durable.ErrConflict) || errors.Is(err, durable.ErrInvalid) {
				previous := s.state
				s.state.PendingCompaction = nil
				s.state.SummaryProgress = nil
				s.state.SamePrefixDisabledForRun = true
				if saveErr := s.store.SaveState(persistCtx, s.run.Lease(), s.encode()); saveErr != nil {
					s.state = previous
					return saveErr
				}
				return s.store.RecordCompactionFailure(
					persistCtx,
					s.run.Lease(),
					s.redactor.RedactError(err),
				)
			}
			return err
		}
		s.run.CompactedSummary, s.run.FirstKeptSeq = pending.Summary, pending.TargetFirstKeptSeq
	}
	previous := s.state
	s.state.PendingCompaction, s.state.SummaryProgress = nil, nil
	if err := s.store.SaveState(persistCtx, s.run.Lease(), s.encode()); err != nil {
		s.state = previous
		return err
	}
	return nil
}

func qualifySummaryStepID(prefix, id string) string {
	if id == "" || strings.HasPrefix(id, prefix) {
		return id
	}
	return prefix + id
}

// Keep the latest complete batch unless overflow forces us to summarize
// the only remaining batch. Match durable's boundary checks on the compacted
// prefix before billing; for partial cuts, rows[cut:] stays uncompacted.
func compactionCutV5(rows []durable.SessionMessage, allowFull bool) (int, error) {
	pending := make(map[string]bool)
	cut := len(rows)
	batches := 0
	for i, row := range rows {
		switch row.Role {
		case "assistant":
			if len(pending) != 0 {
				if batches > 1 {
					return cut, nil
				}
				return 0, durable.ErrConflict
			}
			cut = i
			batches++
			for _, call := range row.ToolCalls {
				if call.ID == "" || pending[call.ID] {
					if batches > 1 {
						return cut, nil
					}
					return 0, durable.ErrConflict
				}
				pending[call.ID] = true
			}
		case "tool":
			if !pending[row.ToolCallID] {
				if batches > 1 {
					return cut, nil
				}
				return 0, durable.ErrConflict
			}
			delete(pending, row.ToolCallID)
		}
	}
	if len(pending) != 0 {
		if batches > 1 {
			return cut, nil
		}
		return 0, durable.ErrConflict
	}
	if allowFull && batches == 1 {
		return len(rows), nil
	}
	return cut, nil
}

// Cut only at assistant boundaries with no pending tool results. Always retain
// the newest tool batch. The first query is carried separately as a pinned block.
func compactionCut(
	rows []durable.SessionMessage,
	counter contextbuilder.Counter,
	attempt int,
	tokens, bytes int64,
) int {
	var starts []int
	pending := 0
	for i, row := range rows {
		switch row.Role {
		case "assistant":
			if pending == 0 {
				starts = append(starts, i)
			}
			pending += len(row.ToolCalls)
		case "tool":
			pending--
		}
	}
	if len(starts) == 0 {
		return len(rows)
	}
	divisor := int64(2)
	if attempt >= 2 {
		divisor = 1 << attempt
	}
	budget := summaryMeasure{tokens: tokens, bytes: bytes}.divide(divisor)
	var size summaryMeasure
	cut := starts[len(starts)-1]
	end := len(rows)
	for i := len(starts) - 1; i >= 0; i-- {
		start := starts[i]
		for _, row := range rows[start:end] {
			data, _ := json.Marshal(row.Message)
			size.add(measureSummary(counter, string(data)))
		}
		if !size.fits(budget) {
			break
		}
		cut, end = start, start
	}
	return cut
}

type summaryMeasure struct {
	tokens int64
	bytes  int64
}

func measureSummary(counter contextbuilder.Counter, text string) summaryMeasure {
	size := summaryMeasure{bytes: int64(len(text))}
	if counter != nil {
		size.tokens = counter.Count(text)
	}
	return size
}

func (m *summaryMeasure) add(n summaryMeasure) {
	m.tokens += n.tokens
	m.bytes += n.bytes
}

func (m summaryMeasure) fits(limit summaryMeasure) bool {
	return (limit.tokens == 0 || m.tokens <= limit.tokens) && (limit.bytes == 0 || m.bytes <= limit.bytes)
}

func (m summaryMeasure) divide(n int64) summaryMeasure {
	if m.tokens > 0 {
		m.tokens = max(1, m.tokens/n)
	}
	if m.bytes > 0 {
		m.bytes = max(1, m.bytes/n)
	}
	return m
}

func hardSummaryError(err error) bool {
	return errors.Is(err, durable.ErrUsageBudgetExceeded) || errors.Is(err, ErrModelPricingUnavailable) ||
		errors.Is(err, durable.ErrLeaseLost)
}

type summaryFailure struct{ error }

func (e *summaryFailure) Unwrap() error { return e.error }

func (s *execution) summarizeChunks(
	ctx context.Context, budget contextbuilder.Budget, counter contextbuilder.Counter,
	previous string, messages, originalMessages []durable.Message,
) (string, error) {
	limit := summaryMeasure{tokens: budget.InputTokenLimit(), bytes: budget.InputByteLimit()}
	if limit.tokens == 0 && limit.bytes == 0 {
		limit.bytes = 128 * 1024
	}
	maxOutput := summaryOutputLimit(budget)
	request := SummaryInput{Spec: s.run.Spec, PreviousSummary: previous, MaxOutputTokens: maxOutput}
	request.Spec.Query = capRunes(request.Spec.Query, 8000)
	// Leave one fifth of the window for the summary instructions and
	// message framing, with a minimum allowance for the fixed prompt.
	chunkLimit := limit
	if chunkLimit.tokens > 0 {
		chunkLimit.tokens -= max(256, chunkLimit.tokens/5)
	}
	if chunkLimit.bytes > 0 {
		chunkLimit.bytes -= max(1024, chunkLimit.bytes/5)
	}
	// Choose a stable set for the progress digest. Later chunks and provider
	// retries may narrow it as the previous summary and available window change.
	steers := fitSummarySteers(counter, chunkLimit, request, boundedSummarySteers(s.state.Steers))
	if len(steers) > 0 && len(messages) > 0 {
		request.Steers = steers
		if _, _, err := summaryChunk(
			counter,
			chunkLimit,
			request,
			[]summaryRecord{{message: messages[0]}},
		); err != nil {
			steers = nil
		}
	}
	digest, err := summaryInputDigest(previous, messages, originalMessages, steers)
	if err != nil {
		return "", err
	}
	consumed := 0
	fragment := ""
	if progress := s.state.SummaryProgress; progress != nil {
		if progress.InputDigest == digest && progress.Summary != "" &&
			progress.Consumed >= 0 && progress.Consumed <= len(messages) &&
			(progress.RemainingFragment == "" || progress.Consumed < len(messages)) {
			if progress.Consumed == len(messages) {
				return progress.Summary, nil
			}
			request.PreviousSummary = progress.Summary
			consumed, fragment = progress.Consumed, progress.RemainingFragment
		} else {
			s.state.SummaryProgress = nil
		}
	}
	if (limit.tokens > 0 && chunkLimit.tokens <= 0) || (limit.bytes > 0 && chunkLimit.bytes <= 0) {
		return "", &summaryFailure{
			error: errors.New("summary input window cannot fit the summary instructions"),
		}
	}
	records := make([]summaryRecord, len(messages)-consumed)
	for i, message := range messages[consumed:] {
		records[i].message = message
	}
	if fragment != "" {
		records[0] = newSummaryFragment(records[0].message, fragment)
	}
	attempt := 1
	for {
		request.Steers = fitSummarySteers(counter, chunkLimit, request, steers)
		chunk, rest, err := summaryChunk(counter, chunkLimit, request, records)
		if err != nil && len(request.Steers) > 0 {
			// Even the smallest message fragment takes space for its envelope.
			// Preserve the message when that envelope uses up the remaining room.
			request.Steers = nil
			chunk, rest, err = summaryChunk(counter, chunkLimit, request, records)
		}
		if err != nil {
			return "", &summaryFailure{error: err}
		}
		request.Messages = chunk
		nextProgress := SummaryProgress{InputDigest: digest, Consumed: len(messages) - len(rest)}
		if len(rest) > 0 {
			nextProgress.RemainingFragment = rest[0].fragment
		}
		next, rejected, err := s.dispatchSummary(
			ctx,
			summaryDispatch{chunk: request, progress: nextProgress},
			attempt,
		)
		if len(messages) > 0 && rejected && attempt < 3 {
			attempt++
			chunkLimit = chunkLimit.divide(2)
			continue
		}
		if err != nil || len(rest) == 0 {
			return next, err
		}
		request.PreviousSummary, records = next, rest
		attempt = 1
	}
}

func summaryInputDigest(
	previous string,
	messages, originalMessages []durable.Message,
	steers []string,
) (string, error) {
	digestMessages := messages
	if len(steers) == 0 {
		digestMessages = originalMessages
	}
	input, err := json.Marshal(struct {
		Previous string
		Messages []durable.Message
		Steers   []string `json:",omitempty"`
	}{Previous: previous, Messages: digestMessages, Steers: steers})
	if err != nil {
		return "", err
	}
	return durable.Hash(input), nil
}

func boundedSummarySteers(steers []string) []string {
	var bounded []string
	for i := len(steers) - 1; i >= 0 && len(bounded) < 10; i-- {
		if steer := steers[i]; strings.TrimSpace(steer) != "" {
			bounded = append(bounded, capRunes(steer, 2000))
		}
	}
	slices.Reverse(bounded)
	return bounded
}

// Give steering at most a quarter of the room after the task and prior summary.
// Select the latest entries first and present them in chronological order.
func fitSummarySteers(
	counter contextbuilder.Counter,
	limit summaryMeasure,
	request SummaryInput,
	steers []string,
) []string {
	if len(steers) == 0 {
		return nil
	}
	request.Steers = nil
	base := measureSummary(counter, string(summaryPayloadBase(request)))
	if !base.fits(limit) {
		return nil
	}
	if limit.tokens > 0 {
		limit.tokens = base.tokens + (limit.tokens-base.tokens)/4
	}
	if limit.bytes > 0 {
		limit.bytes = base.bytes + (limit.bytes-base.bytes)/4
	}
	fits := func() bool {
		return measureSummary(counter, string(summaryPayloadBase(request))).fits(limit)
	}
	for i := len(steers) - 1; i >= 0; i-- {
		steer := steers[i]
		request.Steers = slices.Insert(request.Steers, 0, steer)
		if fits() {
			continue
		}
		runes := []rune(steer)
		end := sort.Search(len(runes), func(n int) bool {
			request.Steers[0] = string(runes[:n+1])
			return !fits()
		})
		if end == 0 {
			return request.Steers[1:]
		}
		request.Steers[0] = string(runes[:end])
		break
	}
	return request.Steers
}

type summaryRecord struct {
	message  durable.Message
	fragment string
}

func newSummaryFragment(message durable.Message, fragment string) summaryRecord {
	return summaryRecord{
		message: durable.Message{
			Role: message.Role, ToolCallID: message.ToolCallID, Content: summaryFragmentPrefix + fragment,
		},
		fragment: fragment,
	}
}

func summaryPayloadBase(request SummaryInput) []byte {
	base, _ := json.Marshal(struct {
		Task            string   `json:"task"`
		PreviousSummary string   `json:"previousSummary"`
		Messages        []int    `json:"messages"`
		Steers          []string `json:"steers,omitempty"`
	}{
		Task:            request.Spec.Query,
		PreviousSummary: request.PreviousSummary,
		Messages:        []int{},
		Steers:          request.Steers,
	})
	return base
}

func summaryChunk(
	counter contextbuilder.Counter, limit summaryMeasure, request SummaryInput, records []summaryRecord,
) (chunk []durable.Message, rest []summaryRecord, err error) {
	base := summaryPayloadBase(request)
	size := measureSummary(counter, string(base))
	if !size.fits(limit) {
		return nil, nil, errors.New("task, previous summary and steers exceed the summary input window")
	}
	for i, record := range records {
		message := record.message
		data, _ := json.Marshal(message)
		size.add(measureSummary(counter, string(data)+","))
		if !size.fits(limit) {
			if i > 0 {
				return chunk, records[i:], nil
			}
			fragment := record.fragment
			if fragment == "" {
				fragment = string(data)
			}
			part := durable.Message{Role: message.Role, ToolCallID: message.ToolCallID}
			head, tail, err := splitSummaryMessage(counter, limit, base, part, fragment)
			if err != nil {
				return nil, nil, err
			}
			rest := records[1:]
			if tail != "" {
				rest = append([]summaryRecord{newSummaryFragment(message, tail)}, rest...)
			}
			return []durable.Message{head}, rest, nil
		}
		chunk = append(chunk, message)
	}
	return chunk, nil, nil
}

const summaryFragmentPrefix = "[Stored message fragment]\n"

func splitSummaryMessage(
	counter contextbuilder.Counter, limit summaryMeasure, base []byte,
	part durable.Message, data string,
) (durable.Message, string, error) {
	// Carry all data from oversized records across successive chunks.
	// Fragments are evidence, not provider tool calls.
	size := measureSummary(counter, string(base))
	end := sort.Search(len(data)+1, func(n int) bool {
		part.Content = summaryFragmentPrefix + data[:n]
		encoded, _ := json.Marshal(part)
		combined := size
		combined.add(measureSummary(counter, string(encoded)+","))
		return !combined.fits(limit)
	}) - 1
	for end > 0 && end < len(data) && !utf8.RuneStart(data[end]) {
		end--
	}
	if end <= 0 {
		return durable.Message{}, "", errors.New("summary input has no room for stored message fragments")
	}
	part.Content = summaryFragmentPrefix + data[:end]
	return part, data[end:], nil
}

type summaryDispatch struct {
	chunk    SummaryInput
	progress SummaryProgress
	prefix   *SamePrefixSummaryInput
	pending  *PendingCompaction
}

func (s *execution) dispatchSummary(
	ctx context.Context, request summaryDispatch, overflowAttempt int,
) (_ string, _ bool, resultErr error) {
	if err := s.checkPricing(ctx); err != nil {
		return "", false, err
	}
	if err := s.waitRetryNotBefore(ctx); err != nil {
		return "", false, err
	}
	if err := s.store.CheckUsageBudget(ctx, s.run.Lease()); err != nil {
		return "", false, err
	}
	s.state.InflightModel = &InflightModel{Kind: "summary", Sequence: s.state.SummaryCalls}
	if err := s.store.SaveState(ctx, s.run.Lease(), s.encode()); err != nil {
		s.state.InflightModel = nil
		return "", false, err
	}
	strategy := "chunked"
	if request.prefix != nil {
		strategy = request.pending.Strategy
	}
	ctx, span := otel.Tracer(tracerName).Start(ctx, "worker.summary.call",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.Int64("summary.call", s.state.SummaryCalls), attribute.String("summary.strategy", strategy)),
	)
	var retryCount int
	defer func() {
		span.SetAttributes(attribute.Int("retry.count", retryCount))
		recordSpanError(span, resultErr)
		span.End()
	}()
	var usageErr error
	recordUsage := func(usageCtx context.Context, usage *schema.TokenUsage, tokens int64, validatedSummary string, validationErr error) error {
		if usage == nil || s.state.InflightModel == nil {
			usageErr = ErrModelUsageUnavailable
			return usageErr
		}
		cost, costErr := s.usageCost(usage)
		previousState := s.state
		if costErr != nil {
			s.state.PricingFailure = costErr.Error()
		}
		call := s.state.SummaryCalls
		s.state.SummaryCalls++
		s.state.InflightModel = nil
		if request.prefix != nil {
			if validationErr != nil || strings.TrimSpace(validatedSummary) == "" {
				s.state.SamePrefixDisabledForRun = true
			} else if costErr == nil {
				pendingCopy := *request.pending
				pendingCopy.Summary = s.redactor.RedactString(validatedSummary)
				s.state.PendingCompaction = &pendingCopy
			}
		} else if validatedSummary != "" {
			progress := request.progress
			progress.Summary = s.redactor.RedactString(validatedSummary)
			s.state.SummaryProgress = &progress
		}
		usageErr = s.store.RecordUsageWithCost(
			usageCtx,
			s.run.Lease(),
			call,
			"summary",
			tokens,
			cost,
			s.encode(),
		)
		if usageErr != nil {
			s.state = previousState
			return usageErr
		}
		s.observeModelTokens(ctx, "summary", usage)
		usageErr = costErr
		return usageErr
	}
	var summary string
	var err error
	var observed *modelAttempt
	for transientRetry := 0; ; transientRetry++ {
		retryCount = transientRetry
		usageErr = nil
		summaryCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		var callCtx context.Context
		callCtx, observed = observeModelAttempt(summaryCtx)
		callCtx = WithSecretRedactor(callCtx, s.redactor)
		if request.prefix != nil {
			request.prefix.RecordUsage = recordUsage
			summary, err = s.summarizer.(SamePrefixSummarizer).SummarizeSamePrefix(callCtx, *request.prefix)
		} else {
			request.chunk.RecordUsage = func(ctx context.Context, usage *schema.TokenUsage, tokens int64, summary string) error {
				return recordUsage(ctx, usage, tokens, summary, nil)
			}
			summary, err = s.summarizer.Summarize(callCtx, request.chunk)
		}
		callCtxErr := summaryCtx.Err()
		cancel()
		if usageErr != nil || s.state.InflightModel == nil || hardSummaryError(err) {
			break
		}
		reason := s.modelRetry.classify(
			ctx,
			err,
			callCtxErr,
			summary != "",
			false,
			false,
			observed,
		)
		if reason == ZeroConsumptionNone {
			break
		}
		if retryErr := s.retryModel(
			ctx,
			transientRetry,
			reason,
			time.Duration(observed.retryAfter.Load()),
			err,
		); retryErr != nil {
			return "", false, retryErr
		}
	}
	if usageErr != nil {
		return "", false, usageErr
	}
	if hardSummaryError(err) {
		return "", false, err
	}
	if s.state.InflightModel != nil {
		if ctx.Err() != nil {
			return "", false, ctx.Err()
		}
		if request.prefix != nil {
			return s.handlePrefixRejection(ctx, observed, summary, err)
		}
		if !observed.allowsHTTPRejection(http.StatusBadRequest) || !isContextOverflowError(err) {
			return "", false, errors.Join(ErrModelUsageUnavailable, err)
		}
		marker := s.state.InflightModel
		s.state.InflightModel = nil
		if saveErr := s.store.RecordModelOverflow(
			ctx,
			s.run.Lease(),
			overflowAttempt,
			s.redactor.RedactError(err),
			s.encode(),
		); saveErr != nil {
			s.state.InflightModel = marker
			return "", false, saveErr
		}
		return "", true, &summaryFailure{error: err}
	}
	if request.prefix != nil {
		if s.state.PendingCompaction == nil {
			if err != nil {
				return "", false, &summaryFailure{error: err}
			}
			return "", false, &summaryFailure{error: errors.New("invalid same-prefix summary")}
		}
		return s.state.PendingCompaction.Summary, false, nil
	}
	if err == nil && strings.TrimSpace(summary) == "" {
		err = errors.New("summarizer returned an empty summary")
	}
	if err != nil {
		return "", false, &summaryFailure{error: err}
	}
	return s.redactor.RedactString(summary), false, nil
}
