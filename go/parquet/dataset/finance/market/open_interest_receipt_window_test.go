package market

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/k4k3ru-hub/storage/go/parquet/client"
	"github.com/k4k3ru-hub/storage/go/parquet/dataset"
	"github.com/k4k3ru-hub/storage/go/parquet/store/local"
	pq "github.com/parquet-go/parquet-go"
)

func receiptWindowObservation() OpenInterestObservation {
	received := time.Unix(1_800_000_000, 432000).UTC()
	return OpenInterestObservation{
		Value: OpenInterest{
			EventTimestamp: received, ReceivedTimestamp: received,
			RawUnit: OpenInterestUnitBaseAsset, NotionalCurrency: "USDC",
		},
		ObservationContext: observationContext("mainnet", "receipt-window"),
	}
}

func TestOpenInterestReceiptWindowCodec(t *testing.T) {
	ctx := t.Context()
	v2 := NewOpenInterestObservationCodec()
	codec := NewOpenInterestReceiptWindowCodec()
	legacy := receiptWindowObservation()
	withWindow := legacy
	started := legacy.Value.ReceivedTimestamp.Add(-time.Millisecond)
	withWindow.RequestStartedTimestamp = &started

	var encoded bytes.Buffer
	if err := codec.Encode(ctx, &encoded, []OpenInterestObservation{legacy, withWindow}); err != nil {
		t.Fatal(err)
	}
	file, err := pq.OpenFile(bytes.NewReader(encoded.Bytes()), int64(encoded.Len()))
	if err != nil {
		t.Fatal(err)
	}
	startColumn, ok := file.Schema().Lookup("request_started_timestamp")
	if !ok || startColumn.MaxDefinitionLevel != 1 || startColumn.Node.Type().String() != pq.Timestamp(pq.Microsecond).Type().String() {
		t.Fatalf("unexpected acquisition start column: %+v", startColumn)
	}
	rows, err := codec.Decode(ctx, bytes.NewReader(encoded.Bytes()), int64(encoded.Len()))
	if err != nil || len(rows) != 2 {
		t.Fatalf("round trip: %d rows, %v", len(rows), err)
	}
	if rows[0].RequestStartedTimestamp != nil || rows[1].RequestStartedTimestamp == nil ||
		!rows[1].RequestStartedTimestamp.Equal(started) || !rows[1].Value.ReceivedTimestamp.Equal(legacy.Value.ReceivedTimestamp) {
		t.Fatalf("request window did not round trip: %+v", rows)
	}
	if _, err := v2.Decode(ctx, bytes.NewReader(encoded.Bytes()), int64(encoded.Len())); err == nil {
		t.Fatal("v2 codec accepted the receipt-window schema")
	}
	encoded.Reset()
	if err := v2.Encode(ctx, &encoded, []OpenInterestObservation{legacy}); err != nil {
		t.Fatal(err)
	}
	if _, err := codec.Decode(ctx, bytes.NewReader(encoded.Bytes()), int64(encoded.Len())); err == nil {
		t.Fatal("receipt-window codec accepted a file without the start column")
	}
	managedV2 := &OpenInterestObservationCodec{strictSchema: true}
	if _, err := managedV2.Decode(ctx, bytes.NewReader(encoded.Bytes()), int64(encoded.Len())); err != nil {
		t.Fatalf("managed decoder rejected the v2 schema: %v", err)
	}
	encoded.Reset()
	w := pq.NewGenericWriter[openInterestRow](&encoded)
	if _, err := w.Write([]openInterestRow{openInterestToRow(legacy.Value)}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := v2.Decode(ctx, bytes.NewReader(encoded.Bytes()), int64(encoded.Len())); err != nil {
		t.Fatalf("compatibility decoder rejected the legacy schema: %v", err)
	}
	if _, err := managedV2.Decode(ctx, bytes.NewReader(encoded.Bytes()), int64(encoded.Len())); err == nil {
		t.Fatal("managed v2 decoder accepted the legacy schema")
	}
	if err := v2.Encode(ctx, &bytes.Buffer{}, []OpenInterestObservation{withWindow}); err == nil {
		t.Fatal("v2 writer silently discarded the acquisition start")
	}

	reversed := withWindow
	afterReceipt := legacy.Value.ReceivedTimestamp.Add(time.Nanosecond)
	reversed.RequestStartedTimestamp = &afterReceipt
	if err := codec.Encode(ctx, &bytes.Buffer{}, []OpenInterestObservation{reversed}); err == nil {
		t.Fatal("writer accepted an inversion smaller than parquet timestamp precision")
	}
	nonReceipt := withWindow
	nonReceipt.Value.EventTimestamp = started
	if err := codec.Encode(ctx, &bytes.Buffer{}, []OpenInterestObservation{nonReceipt}); err == nil {
		t.Fatal("writer accepted a venue event time in a receipt-window file")
	}
}

func TestOpenInterestReceiptWindowCompaction(t *testing.T) {
	ctx := t.Context()
	store, err := local.New(local.Params{Root: t.TempDir(), FileMode: 0600})
	if err != nil {
		t.Fatal(err)
	}
	c, err := client.New(client.Params{Store: store})
	if err != nil {
		t.Fatal(err)
	}
	d, err := NewOpenInterestReceiptWindowDataset(c, OpenInterestObservationDatasetParams{Root: "market-data/open-interest"})
	if err != nil {
		t.Fatal(err)
	}
	base := receiptWindowObservation()
	window := base
	started := base.Value.ReceivedTimestamp.Add(-time.Millisecond)
	window.RequestStartedTimestamp = &started
	otherWindow := base
	otherStart := base.Value.ReceivedTimestamp.Add(-2 * time.Millisecond)
	otherWindow.RequestStartedTimestamp = &otherStart
	partition := dataset.Partition{
		"asset_class": "crypto", "venue": "hyperliquid", "instrument_type": "perpetual",
		"symbol": "SUI-USDC", "date": base.Value.EventTimestamp.Format(time.DateOnly),
		"hour": base.Value.EventTimestamp.Format("15"),
	}
	var files []string
	for _, row := range []OpenInterestObservation{window, otherWindow, base, window, base} {
		part, err := d.Write(ctx, dataset.WriteParams[OpenInterestObservation]{Partition: partition, Records: []OpenInterestObservation{row}})
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, part.Key)
	}
	params := dataset.CompactParams{Partition: partition, TargetFileSizeBytes: 1 << 20}
	readParams := dataset.ReadParams{Partition: partition}
	if _, err := d.Compact(ctx, params); err == nil {
		t.Fatal("receipt-window compaction allowed implicit input retirement")
	}
	if _, err := d.Read(ctx, readParams); err == nil {
		t.Fatal("receipt-window read used the directory instead of a published selection")
	}
	if _, err := d.CompactSelection(ctx, params, []string{files[0], files[0]}); err == nil {
		t.Fatal("compaction accepted duplicate input references")
	}
	if _, err := d.CompactSelection(ctx, params, []string{files[0] + ".missing"}); err == nil {
		t.Fatal("compaction accepted a missing input reference")
	}
	cmp, err := d.CompactSelection(ctx, params, files[:4])
	if err != nil || !cmp.Compacted || cmp.InputRows != 4 || len(cmp.InputFiles) != 4 || len(cmp.OutputFiles) != 1 {
		t.Fatalf("compaction: %+v, %v", cmp, err)
	}
	for _, key := range files {
		part, err := store.Open(ctx, key)
		if err != nil {
			t.Fatalf("input disappeared before publication: %s: %v", key, err)
		}
		if err := part.Close(); err != nil {
			t.Fatal(err)
		}
	}
	read, err := d.ReadSelection(ctx, readParams, cmp.OutputFiles)
	if err != nil || len(read.Records) != 3 {
		t.Fatalf("compacted read: %d rows, %v", len(read.Records), err)
	}
	outputKey := cmp.OutputFiles[0]
	cmp.OutputFiles[0] = "reused input slice"
	if read.Files[0] != outputKey {
		t.Fatalf("the selection changed previously read provenance: %v", read.Files)
	}
	starts := map[string]bool{}
	for _, row := range read.Records {
		starts[optionalTimeKey(row.RequestStartedTimestamp)] = true
	}
	if !starts[optionalTimeKey(nil)] || !starts[optionalTimeKey(&started)] || !starts[optionalTimeKey(&otherStart)] {
		t.Fatalf("compaction lost an acquisition interval: %v", starts)
	}

	rollback, err := NewPublishedOpenInterestObservationDataset(c, OpenInterestObservationDatasetParams{Root: "market-data/rollback"})
	if err != nil {
		t.Fatal(err)
	}
	part, err := rollback.Write(ctx, dataset.WriteParams[OpenInterestObservation]{Partition: partition, Records: []OpenInterestObservation{base}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rollback.Read(ctx, readParams); err == nil {
		t.Fatal("v2 managed observation reads accepted files outside the publication contract")
	}
	if _, err := rollback.Compact(ctx, params); err == nil {
		t.Fatal("v2 managed observation compaction allowed implicit input retirement")
	}
	rolledBack, err := rollback.ReadSelection(ctx, readParams, []string{part.Key})
	if err != nil || len(rolledBack.Records) != 1 || rolledBack.Records[0].RequestStartedTimestamp != nil {
		t.Fatalf("managed v2 read: %+v, %v", rolledBack, err)
	}
	legacy, err := NewOpenInterestObservationDataset(c, OpenInterestObservationDatasetParams{Root: "market-data/legacy"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.CompactSelection(ctx, params, []string{part.Key}); err == nil {
		t.Fatal("unmanaged v2 accepted compaction that retains its inputs")
	}
	withHook := OpenInterestObservationDatasetParams{Root: "market-data/managed", BeforeCompactionInputDeletion: func(context.Context, dataset.CompactResult) error {
		return nil
	}}
	if _, err := NewPublishedOpenInterestObservationDataset(c, withHook); err == nil {
		t.Fatal("managed v2 accepted a deletion hook it cannot use")
	}
}
