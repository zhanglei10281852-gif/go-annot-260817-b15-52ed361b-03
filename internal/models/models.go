// Package models defines the domain types shared across the batchctl pipeline.
//
// The pipeline reads maintenance, safety and quality records from input
// directories, merges them into time-bucketed batches, validates each record
// against configurable rules and finally emits traceable batch reports and an
// exception ledger. The types in this package are plain data structures with no
// behaviour so that every other package can depend on them without introducing
// import cycles.
package models

import "time"

// RecordType identifies the source category of an observation.
type RecordType string

const (
	// TypeMaintenance covers equipment maintenance records.
	TypeMaintenance RecordType = "maintenance"
	// TypeSafety covers safety inspection records.
	TypeSafety RecordType = "safety"
	// TypeQuality covers incoming-material quality inspection records.
	TypeQuality RecordType = "quality"
)

// Record is a single normalised observation read from an input directory.
type Record struct {
	ID          string             `json:"id"`
	Type        RecordType         `json:"type"`
	Line        string             `json:"line"`
	EquipmentID string             `json:"equipment_id"`
	Timestamp   time.Time          `json:"timestamp"`
	Metrics     map[string]float64 `json:"metrics"`
	SourceFile  string             `json:"source_file,omitempty"`
}

// Aggregate holds per-metric statistics computed during the merge phase.
type Aggregate struct {
	Count int     `json:"count"`
	Sum   float64 `json:"sum"`
	Min   float64 `json:"min"`
	Max   float64 `json:"max"`
	Avg   float64 `json:"avg"`
}

// Batch is the merged unit produced by grouping records by line, equipment and
// time bucket.
type Batch struct {
	ID          string               `json:"id"`
	Key         string               `json:"key"`
	Type        RecordType           `json:"type"`
	Line        string               `json:"line"`
	EquipmentID string               `json:"equipment_id"`
	BucketStart time.Time            `json:"bucket_start"`
	BucketEnd   time.Time            `json:"bucket_end"`
	Records     []Record             `json:"records"`
	Aggregates  map[string]Aggregate `json:"aggregates"`
}

// Discrepancy captures a single validation failure for the exception ledger.
type Discrepancy struct {
	BatchID     string     `json:"batch_id"`
	RecordID    string     `json:"record_id"`
	Type        RecordType `json:"type"`
	Line        string     `json:"line"`
	EquipmentID string     `json:"equipment_id"`
	Severity    string     `json:"severity"`
	Code        string     `json:"code"`
	Field       string     `json:"field"`
	Detail      string     `json:"detail"`
	Timestamp   time.Time  `json:"timestamp"`
	SourceFile  string     `json:"source_file,omitempty"`
}

// IngestError records a file that could not be parsed during ingestion.
type IngestError struct {
	Path  string `json:"path"`
	Error string `json:"error"`
}

// BatchError records a non-fatal failure that occurred while processing a batch.
type BatchError struct {
	BatchID string `json:"batch_id"`
	Stage   string `json:"stage"`
	Error   string `json:"error"`
}

// Consistency is the certificate section emitted for quality batches.
type Consistency struct {
	VoltageSpread      float64 `json:"voltage_spread"`
	CapacitySpread     float64 `json:"capacity_spread"`
	VoltageConsistent  bool    `json:"voltage_consistent"`
	CapacityConsistent bool    `json:"capacity_consistent"`
	Pass               bool    `json:"pass"`
}

// BatchReport is the per-batch traceable output written to disk.
type BatchReport struct {
	BatchID       string               `json:"batch_id"`
	Key           string               `json:"key"`
	Type          RecordType           `json:"type"`
	Line          string               `json:"line"`
	EquipmentID   string               `json:"equipment_id"`
	BucketStart   time.Time            `json:"bucket_start"`
	BucketEnd     time.Time            `json:"bucket_end"`
	RecordCount   int                  `json:"record_count"`
	Aggregates    map[string]Aggregate `json:"aggregates"`
	Discrepancies []Discrepancy        `json:"discrepancies"`
	GeneratedAt   time.Time            `json:"generated_at"`
	Consistency   *Consistency         `json:"consistency,omitempty"`
	EnergyKWh     float64              `json:"energy_kwh"`
	LaborMinutes  float64              `json:"labor_minutes"`
}

// SummaryReport is the overall run summary written to the output directory.
type SummaryReport struct {
	RunID              string        `json:"run_id"`
	GeneratedAt        time.Time     `json:"generated_at"`
	From               time.Time     `json:"from,omitempty"`
	To                 time.Time     `json:"to,omitempty"`
	Line               string        `json:"line,omitempty"`
	DryRun             bool          `json:"dry_run"`
	Force              bool          `json:"force,omitempty"`
	TotalRecords       int           `json:"total_records"`
	TotalBatches       int           `json:"total_batches"`
	ReportedBatches    int           `json:"reported_batches"`
	SkippedBatches     int           `json:"skipped_batches"`
	TotalDiscrepancies int           `json:"total_discrepancies"`
	ErrorCount         int           `json:"error_count"`
	WarningCount       int           `json:"warning_count"`
	Batches            []string      `json:"batches"`
	IngestErrors       []IngestError `json:"ingest_errors"`
	BatchErrors        []BatchError  `json:"batch_errors,omitempty"`
}

// ExceptionLedger aggregates all discrepancies across batches in a single run.
type ExceptionLedger struct {
	RunID         string        `json:"run_id"`
	GeneratedAt   time.Time     `json:"generated_at"`
	Discrepancies []Discrepancy `json:"discrepancies"`
	ErrorCount    int           `json:"error_count"`
	WarningCount  int           `json:"warning_count"`
}
