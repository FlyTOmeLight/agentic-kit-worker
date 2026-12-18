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

func TestCompactionThresholdBySnapshot(t *testing.T) {
	if got := (&execution{run: &durable.Run{}}).modelSnapshot().Policy.Version; got != contextbuilder.PolicyVersionV4 {
		t.Fatalf("legacy snapshot uses %s", got)
	}
	for _, tc := range []struct {
		version string
		pct     int
		trigger bool
	}{
		{version: contextbuilder.PolicyVersionV4, pct: 0, trigger: false},
		{version: contextbuilder.PolicyVersionV5, pct: 0, trigger: true},
		{version: contextbuilder.PolicyVersionV4, pct: 80, trigger: true},
		{version: contextbuilder.PolicyVersionV5, pct: 95, trigger: false},
	} {
		s := &execution{
			run: &durable.Run{Spec: durable.Spec{Query: "query"}}, compactionProactiveThresholdPct: tc.pct,
			snapshot: &contextbuilder.Snapshot{Policy: contextbuilder.Policy{Version: tc.version}},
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
			{MaxInputBytes: full.InputBytes * 100 / 85},
			{ContextWindow: full.InputTokens*100/85 + 100, OutputReserve: 100},
		} {
			s.snapshot.Budget = budget
			_, got, _, err := s.prepareModelInput(t.Context(), input, nil, 0, 0, 0)
			if err != nil || (got.LadderPreviewed > 0) != tc.trigger {
				t.Fatalf("%+v budget=%+v info=%+v error=%v", tc, budget, got, err)
			}
		}
	}
}

func TestV5FullCutRequiresPairedIDs(t *testing.T) {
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
		if _, err := compactionCutV5(rows, true); !errors.Is(err, durable.ErrConflict) {
			t.Fatalf("accepted unpaired rows %+v error=%v", rows, err)
		}
	}
	rows := []durable.SessionMessage{batch("a", "b"), result("b"), result("a")}
	for _, tc := range []struct {
		full bool
		want int
	}{{full: false, want: 0}, {full: true, want: 3}} {
		if cut, err := compactionCutV5(rows, tc.full); err != nil || cut != tc.want {
			t.Fatalf("full=%t cut=%d error=%v", tc.full, cut, err)
		}
	}
	if cut, err := compactionCutV5(append(rows, batch("c"), result("c")), true); err != nil || cut != 3 {
		t.Fatalf("multi-batch cut=%d error=%v", cut, err)
	}
	// Partial cuts only validate rows[:cut] (matching durable.validateCompactionBoundary);
	// an incomplete kept tail must not fail the cut with ErrConflict.
	if cut, err := compactionCutV5(append(rows, batch("c", "d"), result("c")), false); err != nil || cut != 3 {
		t.Fatalf("partial cut with incomplete tail=%d error=%v", cut, err)
	}
}

func TestV5ArtifactGenerationsAndVisibleCalls(t *testing.T) {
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
