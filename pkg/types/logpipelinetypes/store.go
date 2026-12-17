package logpipelinetypes

import (
	"context"

	"github.com/SigNoz/signoz/pkg/valuer"
)

type Store interface {
	// RunInTx runs cb in a transaction that other RunInTx calls of the org wait for.
	RunInTx(ctx context.Context, orgID valuer.UUID, cb func(ctx context.Context) error) error

	Create(ctx context.Context, pipeline *LogPipeline) error

	// Get also returns a deleted pipeline.
	Get(ctx context.Context, orgID valuer.UUID, id valuer.UUID) (*LogPipeline, error)

	// List returns the pipelines that are not deleted, in order.
	List(ctx context.Context, orgID valuer.UUID) ([]*LogPipeline, error)

	// ListDeleted returns the last deleted pipeline first.
	ListDeleted(ctx context.Context, orgID valuer.UUID) ([]*LogPipeline, error)

	Update(ctx context.Context, pipeline *LogPipeline) error

	// ShiftPositions adds delta to the positions that are at least from, skipping deleted pipelines.
	ShiftPositions(ctx context.Context, orgID valuer.UUID, from int, delta int) error
}
