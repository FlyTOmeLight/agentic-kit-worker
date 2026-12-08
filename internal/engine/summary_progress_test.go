package engine

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/contextbuilder"
	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
)

func TestBoundedSummarySteers(t *testing.T) {
	steers := []string{" \n"}
	for i := range 11 {
		steers = append(steers, fmt.Sprintf("steer %d", i), "")
	}
	long := strings.Repeat("界", 2001)
	steers = append(steers, long, " ")
	got := boundedSummarySteers(steers)
	if len(got) != 10 || got[0] != "steer 2" || got[8] != "steer 10" ||
		utf8.RuneCountInString(got[9]) != 2000 || !utf8.ValidString(got[9]) {
		t.Fatalf("bounded steers: count=%d", len(got))
	}
	got[0] = "different"
	if steers[5] != "steer 2" || steers[len(steers)-2] != long {
		t.Fatal("bounded steers share the persisted state slice")
	}
}

func TestSummaryProgressKeepsLegacyDigestAndIncludesSteers(t *testing.T) {
	const oldSummary = "## Objective & Constraints\nDo work\n## Confirmed Facts & Completed Work\nSaved\n## Errors & Fixes\nNone\n## Blockers & Open Questions\nNone\n## Next Actions\nCheck\n## Resource References\nNone"
	const prior = "previous summary"
	original := []durable.Message{{Role: "tool", ToolCallID: "turn_1_tool_0", Content: "evidence"}}
	projected := slices.Clone(original)
	projected[0].ToolCallID = "run:turn_1_tool_0"
	legacy, err := json.Marshal(struct {
		Previous string
		Messages []durable.Message
	}{Previous: prior, Messages: original})
	if err != nil {
		t.Fatal(err)
	}
	withSteers, err := json.Marshal(struct {
		Previous string
		Messages []durable.Message
		Steers   []string
	}{Previous: prior, Messages: projected, Steers: []string{"check the output"}})
	if err != nil {
		t.Fatal(err)
	}
	changed, err := summaryInputDigest(prior, projected, original, []string{"skip the output"})
	if err != nil || changed == durable.Hash(withSteers) || changed == durable.Hash(legacy) {
		t.Fatalf("steering did not change the digest: %q err=%v", changed, err)
	}
	for _, tc := range []struct {
		name   string
		digest string
		steers []string
		budget int64
	}{
		{name: "legacy with no steers", digest: durable.Hash(legacy), budget: 1},
		{name: "legacy with empty steers", digest: durable.Hash(legacy), steers: []string{" ", ""}, budget: 1},
		{name: "legacy with omitted steers", digest: durable.Hash(legacy), steers: []string{"check the output"}, budget: 1100},
		{name: "same transmitted steers", digest: durable.Hash(withSteers), steers: []string{"check the output"}, budget: 4096},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &execution{run: &durable.Run{ID: "run"}, state: State{
				Steers: tc.steers,
				SummaryProgress: &SummaryProgress{
					InputDigest: tc.digest,
					Summary:     oldSummary,
					Consumed:    len(original),
				},
			}}
			got, err := s.summarizeChunks(
				t.Context(),
				contextbuilder.Budget{MaxInputBytes: tc.budget},
				nil,
				prior,
				projected,
				original,
			)
			if err != nil || got != oldSummary {
				t.Fatalf("saved summary wasn't reused: %q, %v", got, err)
			}
		})
	}
}

func TestQualifySummaryStepIDIsIdempotent(t *testing.T) {
	for _, id := range []string{"", "run:turn_1_tool_0"} {
		if got := qualifySummaryStepID("run:", id); got != id {
			t.Errorf("qualified ID %q became %q", id, got)
		}
	}
}
