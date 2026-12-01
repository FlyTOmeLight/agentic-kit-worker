package engine

import (
	"context"

	"github.com/FlyTOmeLight/agentic-kit-api/pkg/durable"
)

type artifactCollectorKey struct{}

type artifactCollector struct {
	files []durable.FileArtifact
}

// RecordFileArtifact reports file metadata from a trusted tool receipt. The
// tool boundary persists it only when this invocation completes successfully.
func RecordFileArtifact(ctx context.Context, artifact durable.FileArtifact) {
	if collector, ok := ctx.Value(artifactCollectorKey{}).(*artifactCollector); ok {
		collector.files = append(collector.files, artifact)
	}
}
