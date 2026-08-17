package report

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"batchctl/internal/config"
	"batchctl/internal/models"
)

func testCfg(dir string) *config.Config {
	return &config.Config{
		OutputDir:             filepath.Join(dir, "output"),
		StateDir:              filepath.Join(dir, "state"),
		TimeBucket:            "1h",
		ReportMetrics:         config.ReportMetrics{Energy: "energy_kwh", Labor: "duration_min", Consistency: []string{"voltage", "capacity"}},
		ConsistencyThresholds: config.ConsistencyThresholds{VoltageSpread: 0.2, CapacitySpread: 50},
	}
}

func qualityBatch(dir string, voltages []float64) models.Batch {
	records := make([]models.Record, 0, len(voltages))
	ts := time.Date(2026, 8, 17, 8, 0, 0, 0, time.UTC)
	for i, v := range voltages {
		records = append(records, models.Record{
			ID: "q" + itoa(i), Type: models.TypeQuality, Line: "LINE-A", EquipmentID: "EQ-1",
			Timestamp: ts.Add(time.Duration(i) * time.Minute),
			Metrics:   map[string]float64{"voltage": v, "capacity": 100},
		})
	}
	min, max := voltages[0], voltages[0]
	for _, v := range voltages {
		if v < min {
			min = v
		}
		if v > max {
			max = v
		}
	}
	return models.Batch{
		ID:          "b-qual",
		Key:         "quality|LINE-A|EQ-1|2026",
		Type:        models.TypeQuality,
		Line:        "LINE-A",
		EquipmentID: "EQ-1",
		BucketStart: ts,
		BucketEnd:   ts.Add(time.Hour),
		Records:     records,
		Aggregates: map[string]models.Aggregate{
			"voltage":  {Count: len(voltages), Min: min, Max: max, Sum: sum(voltages), Avg: sum(voltages) / float64(len(voltages))},
			"capacity": {Count: len(voltages), Min: 100, Max: 100, Sum: float64(100 * len(voltages)), Avg: 100},
		},
	}
}

func itoa(i int) string {
	return string(rune('0' + i))
}

func sum(vals []float64) float64 {
	var s float64
	for _, v := range vals {
		s += v
	}
	return s
}

func TestWriteBatchReportQuality(t *testing.T) {
	dir := t.TempDir()
	cfg := testCfg(dir)
	gen, err := New(cfg, "run-test")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	batch := qualityBatch(dir, []float64{3.70, 3.72, 3.71})
	path, err := gen.WriteBatchReport(BatchInput{Batch: batch, Discrepancies: nil})
	if err != nil {
		t.Fatalf("WriteBatchReport: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("report not written: %v", err)
	}
	certPath := filepath.Join(filepath.Dir(path), "certificate.json")
	if _, err := os.Stat(certPath); err != nil {
		t.Fatalf("certificate not written: %v", err)
	}
	certData, _ := os.ReadFile(certPath)
	var cert models.Consistency
	if err := json.Unmarshal(certData, &cert); err != nil {
		t.Fatalf("parse cert: %v", err)
	}
	if cert.VoltageSpread > 0.2 && cert.VoltageConsistent {
		t.Fatalf("voltage consistency wrong: spread=%v consistent=%v", cert.VoltageSpread, cert.VoltageConsistent)
	}
	if !cert.Pass {
		t.Fatal("expected certificate to pass for tight voltages")
	}
}

func TestWriteBatchReportConsistencyFail(t *testing.T) {
	dir := t.TempDir()
	gen, _ := New(testCfg(dir), "run-test")
	batch := qualityBatch(dir, []float64{3.50, 3.90})
	path, err := gen.WriteBatchReport(BatchInput{Batch: batch})
	if err != nil {
		t.Fatalf("WriteBatchReport: %v", err)
	}
	certData, _ := os.ReadFile(filepath.Join(filepath.Dir(path), "certificate.json"))
	var cert models.Consistency
	json.Unmarshal(certData, &cert)
	if cert.Pass {
		t.Fatal("expected certificate to fail for wide voltage spread")
	}
	if cert.VoltageConsistent {
		t.Fatal("voltage should be inconsistent")
	}
}

func TestWriteExceptionLedger(t *testing.T) {
	dir := t.TempDir()
	gen, _ := New(testCfg(dir), "run-test")
	disc := []models.Discrepancy{
		{BatchID: "b1", RecordID: "r1", Severity: "error", Code: "missing_field", Field: "voltage"},
		{BatchID: "b1", RecordID: "r2", Severity: "warning", Code: "no_rule"},
		{BatchID: "b2", RecordID: "r3", Severity: "error", Code: "out_of_range", Field: "temperature"},
	}
	path, err := gen.WriteExceptionLedger(disc)
	if err != nil {
		t.Fatalf("WriteExceptionLedger: %v", err)
	}
	data, _ := os.ReadFile(path)
	var ledger models.ExceptionLedger
	if err := json.Unmarshal(data, &ledger); err != nil {
		t.Fatalf("parse ledger: %v", err)
	}
	if ledger.ErrorCount != 2 || ledger.WarningCount != 1 {
		t.Fatalf("counts = %d/%d, want 2/1", ledger.ErrorCount, ledger.WarningCount)
	}
	if len(ledger.Discrepancies) != 3 {
		t.Fatalf("discrepancies = %d, want 3", len(ledger.Discrepancies))
	}
	// Verify sorted by batch then record.
	if ledger.Discrepancies[0].BatchID != "b1" || ledger.Discrepancies[1].BatchID != "b1" {
		t.Fatalf("ledger not sorted by batch: %+v", ledger.Discrepancies)
	}
}

func TestWriteSummary(t *testing.T) {
	dir := t.TempDir()
	gen, _ := New(testCfg(dir), "run-test")
	summary := models.SummaryReport{
		RunID: "run-test", TotalRecords: 10, TotalBatches: 3, ReportedBatches: 3,
		Batches: []string{"b1", "b2", "b3"},
	}
	path, err := gen.WriteSummary(summary)
	if err != nil {
		t.Fatalf("WriteSummary: %v", err)
	}
	data, _ := os.ReadFile(path)
	var got models.SummaryReport
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("parse summary: %v", err)
	}
	if got.TotalBatches != 3 {
		t.Fatalf("batches = %d, want 3", got.TotalBatches)
	}
}
