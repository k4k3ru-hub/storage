package market

import (
	"context"
	"fmt"

	"github.com/k4k3ru-hub/storage/go/parquet/client"
	"github.com/k4k3ru-hub/storage/go/parquet/dataset"
)

type OpenInterestObservationDatasetParams struct {
	Root                          string
	BeforeCompactionInputDeletion func(context.Context, dataset.CompactResult) error
}
type OpenInterestObservationDataset struct {
	dataset          *dataset.Dataset[OpenInterestObservation]
	requireSelection bool
}

// NewOpenInterestObservationDataset composes isolated v2 storage with provenance-aware exact deduplication.
//
// Version:
//   - 2026-11-02: Added.
func NewOpenInterestObservationDataset(c *client.Client, p OpenInterestObservationDatasetParams) (*OpenInterestObservationDataset, error) {
	return newOpenInterestObservationDataset(c, p, NewOpenInterestObservationCodec(), false)
}

// NewPublishedOpenInterestObservationDataset uses the v2 codec with explicit
// published selections, for a managed generation that stores receipt-time observations.
func NewPublishedOpenInterestObservationDataset(c *client.Client, p OpenInterestObservationDatasetParams) (*OpenInterestObservationDataset, error) {
	return newOpenInterestObservationDataset(c, p, &OpenInterestObservationCodec{strictSchema: true}, true)
}

// NewOpenInterestReceiptWindowDataset composes receipt-window storage in a dedicated root.
//
// Version:
//   - 2026-12-07: Added.
func NewOpenInterestReceiptWindowDataset(c *client.Client, p OpenInterestObservationDatasetParams) (*OpenInterestObservationDataset, error) {
	return newOpenInterestObservationDataset(c, p, NewOpenInterestReceiptWindowCodec(), true)
}

func newOpenInterestObservationDataset(c *client.Client, p OpenInterestObservationDatasetParams, codec *OpenInterestObservationCodec, requireSelection bool) (*OpenInterestObservationDataset, error) {
	if requireSelection && p.BeforeCompactionInputDeletion != nil {
		return nil, fmt.Errorf("published observations do not use a compaction deletion hook")
	}
	d, err := dataset.NewWithCompactionPolicy(c, codec, dataset.Params{Root: p.Root, PartitionColumns: intradayPartitionColumns(), BeforeCompactionInputDeletion: p.BeforeCompactionInputDeletion}, openInterestObservationCompactionPolicy{})
	if err != nil {
		return nil, err
	}
	return &OpenInterestObservationDataset{dataset: d, requireSelection: requireSelection}, nil
}

// Write validates and stores an observation part in the composed format.
//
// Version:
//   - 2026-11-02: Added.
func (d *OpenInterestObservationDataset) Write(ctx context.Context, p dataset.WriteParams[OpenInterestObservation]) (dataset.WriteResult, error) {
	for _, r := range p.Records {
		if err := r.Validate(); err != nil {
			return dataset.WriteResult{}, fmt.Errorf("failed to write observation: %w", err)
		}
	}
	return d.dataset.Write(ctx, p)
}

// Read reads observations from the composed root.
//
// Version:
//   - 2026-11-02: Added.
func (d *OpenInterestObservationDataset) Read(ctx context.Context, p dataset.ReadParams) (dataset.ReadResult[OpenInterestObservation], error) {
	if d.requireSelection {
		return dataset.ReadResult[OpenInterestObservation]{}, fmt.Errorf("published observations require an explicit selection")
	}
	return d.dataset.Read(ctx, p)
}

// ReadSelection reads the exact objects selected in a pinned partition reference.
func (d *OpenInterestObservationDataset) ReadSelection(ctx context.Context, p dataset.ReadParams, files []string) (dataset.ReadResult[OpenInterestObservation], error) {
	return d.dataset.ReadSelection(ctx, p, files)
}

// Compact compacts the composed root and publishes provenance before deleting inputs.
//
// Version:
//   - 2026-11-02: Added.
func (d *OpenInterestObservationDataset) Compact(ctx context.Context, p dataset.CompactParams) (dataset.CompactResult, error) {
	if d.requireSelection {
		return dataset.CompactResult{}, fmt.Errorf("published observations require explicit compaction selection")
	}
	return d.dataset.Compact(ctx, p)
}

// CompactSelection prepares an exact replacement set for publication by the caller.
// The selected input objects stay visible until the caller retires them.
func (d *OpenInterestObservationDataset) CompactSelection(ctx context.Context, p dataset.CompactParams, inputFiles []string) (dataset.CompactResult, error) {
	if !d.requireSelection {
		return dataset.CompactResult{}, fmt.Errorf("compaction selection requires a published observation dataset")
	}
	return d.dataset.CompactSelection(ctx, p, inputFiles)
}

type openInterestObservationCompactionPolicy struct{}

// CompactSingleObject permits complete low-frequency v2 hours with one input.
//
// Version:
//   - 2026-11-02: Added.
func (openInterestObservationCompactionPolicy) CompactSingleObject() bool { return true }

// Compare orders source context before economic values.
//
// Version:
//   - 2026-11-02: Added.
func (openInterestObservationCompactionPolicy) Compare(a, b OpenInterestObservation) int {
	if v := compareObservationContext(a.ObservationContext, b.ObservationContext); v != 0 {
		return v
	}
	if v := (openInterestCompactionPolicy{}).Compare(a.Value, b.Value); v != 0 {
		return v
	}
	return compareOptionalTime(a.RequestStartedTimestamp, b.RequestStartedTimestamp)
}

// DeduplicationKey preserves different sources, networks and collection runs.
//
// Version:
//   - 2026-11-02: Added.
func (openInterestObservationCompactionPolicy) DeduplicationKey(r OpenInterestObservation) (string, bool) {
	key, _ := (openInterestCompactionPolicy{}).DeduplicationKey(r.Value)
	if r.RequestStartedTimestamp != nil {
		key += ":" + optionalTimeKey(r.RequestStartedTimestamp)
	}
	return observationContextKey(r.ObservationContext) + ":" + key, true
}
