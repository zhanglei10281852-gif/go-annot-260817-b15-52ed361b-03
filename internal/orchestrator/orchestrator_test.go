package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"path/filepath"
	"testing"
	"time"

	"batchctl/internal/config"
	"batchctl/internal/models"
	"batchctl/internal/state"
)

// setupPipeline creates temp dirs, a config, sample records and returns the
// orchestrator plus the output/state directory paths.
func setupPipeline(t *testing.T, records []models.Record) (*Orchestrator, *config.Config, string) {
	t.Helper()
	base := t.TempDir()
	maintDir := filepath.Join(base, "data", "maintenance")
	qualDir := filepath.Join(base, "data", "quality")
	os.MkdirAll(maintDir, 0o755)
	os.MkdirAll(qualDir, 0o755)

	for _, r := range records {
		dir := maintDir
		if r.Type == models.TypeQuality {
			dir = qualDir
		}
		data, _ := json.Marshal(r)
		os.WriteFile(filepath.Join(dir, r.ID+".json"), data, 0o644)
	}

	cfg := &config.Config{
		InputDirs:  map[string]string{"maintenance": maintDir, "quality": qualDir},
		OutputDir:  filepath.Join(base, "output"),
		StateDir:   filepath.Join(base, "state"),
		TimeBucket: "1h",
		Rules: map[string]config.Rule{
			"maintenance": {
				Required: []string{"temperature", "pressure", "duration_min", "energy_kwh"},
				Ranges: map[string]config.Range{
					"temperature":  {Min: 10, Max: 80},
					"pressure":     {Min: 0.5, Max: 5.0},
					"duration_min": {Min: 1, Max: 480},
					"energy_kwh":   {Min: 0, Max: 1000},
				},
			},
			"quality": {
				Required: []string{"voltage", "capacity", "internal_resistance"},
				Ranges: map[string]config.Range{
					"voltage":             {Min: 3.0, Max: 4.5},
					"capacity":            {Min: 50, Max: 500},
					"internal_resistance": {Min: 0, Max: 100},
				},
			},
		},
		ReportMetrics:         config.ReportMetrics{Energy: "energy_kwh", Labor: "duration_min", Consistency: []string{"voltage", "capacity"}},
		ConsistencyThresholds: config.ConsistencyThresholds{VoltageSpread: 0.2, CapacitySpread: 50},
		Workers:               2,
	}
	orch := New(cfg, log.New(os.Stderr, "test: ", log.LstdFlags))
	return orch, cfg, base
}

func goodMaintenanceRecords() []models.Record {
	ts := time.Date(2026, 8, 17, 8, 0, 0, 0, time.UTC)
	return []models.Record{
		{ID: "m1", Type: models.TypeMaintenance, Line: "LINE-A", EquipmentID: "EQ-1", Timestamp: ts,
			Metrics: map[string]float64{"temperature": 25, "pressure": 1.2, "duration_min": 30, "energy_kwh": 5}},
		{ID: "m2", Type: models.TypeMaintenance, Line: "LINE-A", EquipmentID: "EQ-1", Timestamp: ts.Add(20 * time.Minute),
			Metrics: map[string]float64{"temperature": 26, "pressure": 1.3, "duration_min": 25, "energy_kwh": 4}},
		{ID: "q1", Type: models.TypeQuality, Line: "LINE-A", EquipmentID: "EQ-1", Timestamp: ts,
			Metrics: map[string]float64{"voltage": 3.70, "capacity": 100, "internal_resistance": 15}},
	}
}

func TestOrchestratorFullRun(t *testing.T) {
	orch, cfg, _ := setupPipeline(t, goodMaintenanceRecords())
	res, err := orch.Run(context.Background(), Options{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Summary.TotalBatches != 2 {
		t.Fatalf("batches = %d, want 2", res.Summary.TotalBatches)
	}
	if res.Summary.ReportedBatches != 2 {
		t.Fatalf("reported = %d, want 2", res.Summary.ReportedBatches)
	}
	if res.Summary.TotalDiscrepancies != 0 {
		t.Fatalf("discrepancies = %d, want 0", res.Summary.TotalDiscrepancies)
	}
	for _, p := range res.BatchReports {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("report missing: %v", err)
		}
	}
	if _, err := os.Stat(res.SummaryPath); err != nil {
		t.Fatalf("summary missing: %v", err)
	}
	if _, err := os.Stat(res.LedgerPath); err != nil {
		t.Fatalf("ledger missing: %v", err)
	}
	store, err := state.New(cfg.StateDir)
	if err != nil {
		t.Fatalf("open state: %v", err)
	}
	snap := store.Snapshot()
	if len(snap) != 2 {
		t.Fatalf("state batches = %d, want 2", len(snap))
	}
	for id := range snap {
		if !store.IsDone(id, state.StageReported) {
			t.Fatalf("batch %s not reported in state", id)
		}
	}
}

func TestOrchestratorDryRun(t *testing.T) {
	orch, cfg, _ := setupPipeline(t, goodMaintenanceRecords())
	res, err := orch.Run(context.Background(), Options{DryRun: true})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !res.Summary.DryRun {
		t.Fatal("expected dry-run summary")
	}
	if res.Summary.TotalBatches != 2 {
		t.Fatalf("batches = %d, want 2", res.Summary.TotalBatches)
	}
	if res.Summary.ReportedBatches != 0 {
		t.Fatalf("dry-run should report 0 batches, got %d", res.Summary.ReportedBatches)
	}
	if len(res.BatchReports) != 0 {
		t.Fatalf("dry-run should write 0 reports, got %d", len(res.BatchReports))
	}
	entries, _ := os.ReadDir(cfg.OutputDir)
	if len(entries) != 0 {
		t.Fatalf("dry-run should not write outputs, found %d entries", len(entries))
	}
}

func TestOrchestratorResumeSkipsCompleted(t *testing.T) {
	orch, _, _ := setupPipeline(t, goodMaintenanceRecords())
	res1, err := orch.Run(context.Background(), Options{})
	if err != nil {
		t.Fatalf("first Run: %v", err)
	}
	if res1.Summary.ReportedBatches != 2 {
		t.Fatalf("first run reported = %d, want 2", res1.Summary.ReportedBatches)
	}
	res2, err := orch.Run(context.Background(), Options{})
	if err != nil {
		t.Fatalf("second Run: %v", err)
	}
	if res2.Summary.ReportedBatches != 0 {
		t.Fatalf("resume reported = %d, want 0", res2.Summary.ReportedBatches)
	}
	if res2.Summary.SkippedBatches != 2 {
		t.Fatalf("resume skipped = %d, want 2", res2.Summary.SkippedBatches)
	}
}

func TestOrchestratorForceReruns(t *testing.T) {
	orch, _, _ := setupPipeline(t, goodMaintenanceRecords())
	orch.Run(context.Background(), Options{})
	res, err := orch.Run(context.Background(), Options{Force: true})
	if err != nil {
		t.Fatalf("force Run: %v", err)
	}
	if res.Summary.ReportedBatches != 2 {
		t.Fatalf("force reported = %d, want 2", res.Summary.ReportedBatches)
	}
	if res.Summary.SkippedBatches != 0 {
		t.Fatalf("force skipped = %d, want 0", res.Summary.SkippedBatches)
	}
}

func TestOrchestratorValidationDiscrepancies(t *testing.T) {
	ts := time.Date(2026, 8, 17, 8, 0, 0, 0, time.UTC)
	records := []models.Record{
		{ID: "bad1", Type: models.TypeMaintenance, Line: "LINE-A", EquipmentID: "EQ-1", Timestamp: ts,
			Metrics: map[string]float64{"temperature": 200, "duration_min": 30, "energy_kwh": 5}},
	}
	orch, _, _ := setupPipeline(t, records)
	res, err := orch.Run(context.Background(), Options{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Summary.TotalDiscrepancies != 2 {
		t.Fatalf("discrepancies = %d, want 2 (out_of_range + missing_field)", res.Summary.TotalDiscrepancies)
	}
	if res.Summary.ErrorCount != 2 {
		t.Fatalf("error count = %d, want 2", res.Summary.ErrorCount)
	}
}

func TestOrchestratorCancelledContext(t *testing.T) {
	orch, _, _ := setupPipeline(t, goodMaintenanceRecords())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := orch.Run(ctx, Options{})
	if err == nil {
		t.Fatal("expected error from cancelled context")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestOrchestratorPartialFailureIngest(t *testing.T) {
	base := t.TempDir()
	maintDir := filepath.Join(base, "data", "maintenance")
	os.MkdirAll(maintDir, 0o755)
	ts := time.Date(2026, 8, 17, 8, 0, 0, 0, time.UTC)
	good := models.Record{ID: "m1", Type: models.TypeMaintenance, Line: "LINE-A", EquipmentID: "EQ-1", Timestamp: ts,
		Metrics: map[string]float64{"temperature": 25, "pressure": 1.2, "duration_min": 30, "energy_kwh": 5}}
	data, _ := json.Marshal(good)
	os.WriteFile(filepath.Join(maintDir, "m1.json"), data, 0o644)
	os.WriteFile(filepath.Join(maintDir, "bad.json"), []byte(`{broken`), 0o644)

	cfg := &config.Config{
		InputDirs:             map[string]string{"maintenance": maintDir},
		OutputDir:             filepath.Join(base, "output"),
		StateDir:              filepath.Join(base, "state"),
		TimeBucket:            "1h",
		Rules:                 map[string]config.Rule{"maintenance": {Required: []string{"temperature"}}},
		ReportMetrics:         config.ReportMetrics{Energy: "energy_kwh", Labor: "duration_min"},
		ConsistencyThresholds: config.ConsistencyThresholds{VoltageSpread: 0.2, CapacitySpread: 50},
		Workers:               2,
	}
	orch := New(cfg, log.New(os.Stderr, "test: ", log.LstdFlags))
	res, err := orch.Run(context.Background(), Options{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(res.Summary.IngestErrors) != 1 {
		t.Fatalf("ingest errors = %d, want 1", len(res.Summary.IngestErrors))
	}
	if res.Summary.TotalRecords != 1 {
		t.Fatalf("records = %d, want 1", res.Summary.TotalRecords)
	}
}

func TestOrchestratorEmptyInput(t *testing.T) {
	orch, _, _ := setupPipeline(t, nil)
	res, err := orch.Run(context.Background(), Options{})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Summary.TotalRecords != 0 || res.Summary.TotalBatches != 0 {
		t.Fatalf("expected empty run, got records=%d batches=%d", res.Summary.TotalRecords, res.Summary.TotalBatches)
	}
	if _, err := os.Stat(res.SummaryPath); err != nil {
		t.Fatalf("summary should still be written: %v", err)
	}
}

func TestOrchestratorDateFilter(t *testing.T) {
	orch, _, _ := setupPipeline(t, goodMaintenanceRecords())
	from := time.Date(2026, 8, 17, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 8, 17, 9, 0, 0, 0, time.UTC)
	res, err := orch.Run(context.Background(), Options{From: from, To: to})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Summary.TotalRecords != 3 {
		t.Fatalf("records = %d, want 3", res.Summary.TotalRecords)
	}
}

func TestOrchestratorLineFilter(t *testing.T) {
	orch, _, _ := setupPipeline(t, goodMaintenanceRecords())
	res, err := orch.Run(context.Background(), Options{Line: "LINE-B"})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.Summary.TotalRecords != 0 {
		t.Fatalf("records = %d, want 0 for LINE-B", res.Summary.TotalRecords)
	}
}
