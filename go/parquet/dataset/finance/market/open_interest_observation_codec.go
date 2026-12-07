package market

import (
	"context"
	"fmt"
	"io"

	"github.com/k4k3ru-hub/storage/go/parquet/dataset"
	pq "github.com/parquet-go/parquet-go"
)

type openInterestObservationRow struct {
	EventTimestamp           int64    `parquet:"event_timestamp,timestamp(microsecond)"`
	ReceivedTimestamp        int64    `parquet:"received_timestamp,timestamp(microsecond)"`
	RawQuantity              float64  `parquet:"raw_quantity"`
	RawUnit                  string   `parquet:"raw_unit"`
	Quantity                 float64  `parquet:"quantity"`
	NotionalValue            float64  `parquet:"notional_value"`
	NotionalCurrency         string   `parquet:"notional_currency"`
	ConversionPrice          *float64 `parquet:"conversion_price,optional"`
	ConversionPriceType      string   `parquet:"conversion_price_type"`
	ConversionPriceTimestamp *int64   `parquet:"conversion_price_timestamp,timestamp(microsecond),optional"`
	ContractSize             *float64 `parquet:"contract_size,optional"`
	ContractSizeUnit         *string  `parquet:"contract_size_unit,optional"`
	ContractSizeCurrency     *string  `parquet:"contract_size_currency,optional"`
	Network                  *string  `parquet:"network,optional"`
	SourceID                 *string  `parquet:"source_id,optional"`
	CollectionRunID          *string  `parquet:"collection_run_id,optional"`
}

type openInterestReceiptWindowRow struct {
	EventTimestamp           int64    `parquet:"event_timestamp,timestamp(microsecond)"`
	ReceivedTimestamp        int64    `parquet:"received_timestamp,timestamp(microsecond)"`
	RawQuantity              float64  `parquet:"raw_quantity"`
	RawUnit                  string   `parquet:"raw_unit"`
	Quantity                 float64  `parquet:"quantity"`
	NotionalValue            float64  `parquet:"notional_value"`
	NotionalCurrency         string   `parquet:"notional_currency"`
	ConversionPrice          *float64 `parquet:"conversion_price,optional"`
	ConversionPriceType      string   `parquet:"conversion_price_type"`
	ConversionPriceTimestamp *int64   `parquet:"conversion_price_timestamp,timestamp(microsecond),optional"`
	ContractSize             *float64 `parquet:"contract_size,optional"`
	ContractSizeUnit         *string  `parquet:"contract_size_unit,optional"`
	ContractSizeCurrency     *string  `parquet:"contract_size_currency,optional"`
	Network                  *string  `parquet:"network,optional"`
	SourceID                 *string  `parquet:"source_id,optional"`
	CollectionRunID          *string  `parquet:"collection_run_id,optional"`
	RequestStartedTimestamp  *int64   `parquet:"request_started_timestamp,timestamp(microsecond),optional"`
}

const OpenInterestReceiptWindowSchema = "open-interest-receipt-window-v1"

type OpenInterestObservationCodec struct {
	receiptWindow bool
	strictSchema  bool
}

// NewOpenInterestObservationCodec creates the explicitly versioned observation codec; legacy codecs are unchanged.
//
// Version:
//   - 2026-11-02: Added.
func NewOpenInterestObservationCodec() *OpenInterestObservationCodec {
	return &OpenInterestObservationCodec{}
}

// NewOpenInterestReceiptWindowCodec creates the codec for receipt-derived observations with a local acquisition start.
//
// Version:
//   - 2026-12-07: Added.
func NewOpenInterestReceiptWindowCodec() *OpenInterestObservationCodec {
	return &OpenInterestObservationCodec{receiptWindow: true}
}

// NewBatchReader reads the selected observation format. The v2 codec also reads recognized legacy records.
//
// Version:
//   - 2026-11-02: Added.
//   - 2026-12-07: Require the exact receipt-window schema when that codec is selected.
func (c *OpenInterestObservationCodec) NewBatchReader(ctx context.Context, source dataset.ReadSource, size int64) (dataset.BatchReader[OpenInterestObservation], error) {
	if c.receiptWindow {
		schema := pq.SchemaOf(new(openInterestReceiptWindowRow))
		if err := validateObservationSchema(ctx, source, size, schema, schema, false); err != nil {
			return nil, err
		}
		inner, err := newBatchReader(ctx, source, size, openInterestReceiptWindowFromRow)
		if err != nil {
			return nil, err
		}
		return openInterestReceiptWindowReader{BatchReader: inner}, nil
	}
	current := pq.SchemaOf(new(openInterestObservationRow))
	legacy := current
	if !c.strictSchema {
		legacy = pq.SchemaOf(new(openInterestRow))
	}
	if err := validateObservationSchema(ctx, source, size, current, legacy, false); err != nil {
		return nil, err
	}
	return newBatchReader(ctx, source, size, openInterestObservationFromRow)
}

// NewBatchWriter validates new observations before encoding optional provenance columns.
//
// Version:
//   - 2026-11-02: Added.
func (c *OpenInterestObservationCodec) NewBatchWriter(ctx context.Context, destination io.Writer) (dataset.BatchWriter[OpenInterestObservation], error) {
	var inner dataset.BatchWriter[OpenInterestObservation]
	var err error
	if c.receiptWindow {
		inner, err = newBatchWriter(ctx, destination, openInterestReceiptWindowToRow)
	} else {
		inner, err = newBatchWriter(ctx, destination, openInterestObservationToRow)
	}
	if err != nil {
		return nil, err
	}
	return &validatedObservationWriter[OpenInterestObservation]{inner: inner, validate: c.validate}, nil
}

// Encode writes complete observations in the selected format.
//
// Version:
//   - 2026-11-02: Added.
func (c *OpenInterestObservationCodec) Encode(ctx context.Context, destination io.Writer, records []OpenInterestObservation) error {
	w, err := c.NewBatchWriter(ctx, destination)
	if err != nil {
		return err
	}
	if err = w.Write(ctx, records); err != nil {
		if closeErr := w.Close(); closeErr != nil {
			return fmt.Errorf("failed to encode observation: %w: close_error=%w", err, closeErr)
		}
		return err
	}
	return w.Close()
}

// Decode reads observations using the selected format without inventing provenance.
//
// Version:
//   - 2026-11-02: Added.
func (c *OpenInterestObservationCodec) Decode(ctx context.Context, source dataset.ReadSource, size int64) ([]OpenInterestObservation, error) {
	r, err := c.NewBatchReader(ctx, source, size)
	if err != nil {
		return nil, err
	}
	return readObservationRecords(ctx, r)
}

func (c *OpenInterestObservationCodec) validate(v OpenInterestObservation) error {
	if c.receiptWindow {
		return validateReceiptWindowObservation(v)
	}
	if v.RequestStartedTimestamp != nil {
		return fmt.Errorf("failed to write v2 open interest observation: request_started_timestamp=unsupported")
	}
	return v.Validate()
}

func validateReceiptWindowObservation(v OpenInterestObservation) error {
	if err := v.Validate(); err != nil {
		return err
	}
	if !v.Value.EventTimestamp.UTC().Equal(v.Value.ReceivedTimestamp.UTC()) {
		return fmt.Errorf("failed to validate receipt-window observation: event_timestamp=not_receipt_time")
	}
	return nil
}

type openInterestReceiptWindowReader struct {
	dataset.BatchReader[OpenInterestObservation]
}

func (r openInterestReceiptWindowReader) Read(ctx context.Context, records []OpenInterestObservation) (int, error) {
	n, err := r.BatchReader.Read(ctx, records)
	for i, record := range records[:n] {
		if validationErr := validateReceiptWindowObservation(record); validationErr != nil {
			return i, validationErr
		}
	}
	return n, err
}

func openInterestReceiptWindowToRow(v OpenInterestObservation) openInterestReceiptWindowRow {
	base := openInterestObservationToRow(v)
	row := openInterestReceiptWindowRow{
		EventTimestamp:           base.EventTimestamp,
		ReceivedTimestamp:        base.ReceivedTimestamp,
		RawQuantity:              base.RawQuantity,
		RawUnit:                  base.RawUnit,
		Quantity:                 base.Quantity,
		NotionalValue:            base.NotionalValue,
		NotionalCurrency:         base.NotionalCurrency,
		ConversionPrice:          base.ConversionPrice,
		ConversionPriceType:      base.ConversionPriceType,
		ConversionPriceTimestamp: base.ConversionPriceTimestamp,
		ContractSize:             base.ContractSize,
		ContractSizeUnit:         base.ContractSizeUnit,
		ContractSizeCurrency:     base.ContractSizeCurrency,
		Network:                  base.Network,
		SourceID:                 base.SourceID,
		CollectionRunID:          base.CollectionRunID,
	}
	if v.RequestStartedTimestamp != nil {
		started := v.RequestStartedTimestamp.UnixMicro()
		row.RequestStartedTimestamp = &started
	}
	return row
}

func openInterestReceiptWindowFromRow(row openInterestReceiptWindowRow) OpenInterestObservation {
	value := openInterestObservationFromRow(openInterestObservationRow{
		EventTimestamp:           row.EventTimestamp,
		ReceivedTimestamp:        row.ReceivedTimestamp,
		RawQuantity:              row.RawQuantity,
		RawUnit:                  row.RawUnit,
		Quantity:                 row.Quantity,
		NotionalValue:            row.NotionalValue,
		NotionalCurrency:         row.NotionalCurrency,
		ConversionPrice:          row.ConversionPrice,
		ConversionPriceType:      row.ConversionPriceType,
		ConversionPriceTimestamp: row.ConversionPriceTimestamp,
		ContractSize:             row.ContractSize,
		ContractSizeUnit:         row.ContractSizeUnit,
		ContractSizeCurrency:     row.ContractSizeCurrency,
		Network:                  row.Network,
		SourceID:                 row.SourceID,
		CollectionRunID:          row.CollectionRunID,
	})
	if row.RequestStartedTimestamp != nil {
		started := timeFromUnixMicro(*row.RequestStartedTimestamp)
		value.RequestStartedTimestamp = &started
	}
	return value
}

func openInterestObservationToRow(r OpenInterestObservation) openInterestObservationRow {
	v := openInterestToRow(r.Value)
	return openInterestObservationRow{
		EventTimestamp:           v.EventTimestamp,
		ReceivedTimestamp:        v.ReceivedTimestamp,
		RawQuantity:              v.RawQuantity,
		RawUnit:                  v.RawUnit,
		Quantity:                 v.Quantity,
		NotionalValue:            v.NotionalValue,
		NotionalCurrency:         v.NotionalCurrency,
		ConversionPrice:          v.ConversionPrice,
		ConversionPriceType:      v.ConversionPriceType,
		ConversionPriceTimestamp: v.ConversionPriceTimestamp,
		ContractSize:             v.ContractSize,
		ContractSizeUnit:         v.ContractSizeUnit,
		ContractSizeCurrency:     v.ContractSizeCurrency,
		Network:                  r.Network, SourceID: r.SourceID, CollectionRunID: r.CollectionRunID,
	}
}
func openInterestObservationFromRow(r openInterestObservationRow) OpenInterestObservation {
	v := openInterestRow{
		EventTimestamp:           r.EventTimestamp,
		ReceivedTimestamp:        r.ReceivedTimestamp,
		RawQuantity:              r.RawQuantity,
		RawUnit:                  r.RawUnit,
		Quantity:                 r.Quantity,
		NotionalValue:            r.NotionalValue,
		NotionalCurrency:         r.NotionalCurrency,
		ConversionPrice:          r.ConversionPrice,
		ConversionPriceType:      r.ConversionPriceType,
		ConversionPriceTimestamp: r.ConversionPriceTimestamp,
		ContractSize:             r.ContractSize,
		ContractSizeUnit:         r.ContractSizeUnit,
		ContractSizeCurrency:     r.ContractSizeCurrency,
	}
	return OpenInterestObservation{Value: openInterestFromRow(v), ObservationContext: ObservationContext{Network: r.Network, SourceID: r.SourceID, CollectionRunID: r.CollectionRunID}}
}
