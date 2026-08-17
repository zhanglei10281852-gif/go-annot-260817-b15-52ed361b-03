package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"batchctl/internal/models"
)

func writeRecord(t *testing.T, dir, name string, rec models.Record) {
	t.Helper()
	full := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	data, _ := json.Marshal(rec)
	if err := os.WriteFile(full, data, 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
}

func sampleRecord(id string, typ models.RecordType, line, eq string, ts time.Time, metrics map[string]float64) models.Record {
	return models.Record{
		ID: id, Type: typ, Line: line, EquipmentID: eq, Timestamp: ts, Metrics: metrics,
	}
}

func TestIngestRecords(t *testing.T) {
	base := t.TempDir()
	maintDir := filepath.Join(base, "maintenance")
	qualDir := filepath.Join(base, "quality")
	ts := time.Date(2026, 8, 17, 8, 30, 0, 0, time.UTC)
	writeRecord(t, maintDir, "r1.json", sampleRecord("M1", "maintenance", "LINE-A", "EQ-1", ts,
		map[string]float64{"temperature": 25.5, "pressure": 1.2}))
	writeRecord(t, maintDir, "r2.json", sampleRecord("M2", "maintenance", "LINE-A", "EQ-1", ts.Add(15*time.Minute),
		map[string]float64{"temperature": 26.0, "pressure": 1.3}))
	writeRecord(t, qualDir, "q1.json", sampleRecord("Q1", "quality", "LINE-A", "EQ-1", ts,
		map[string]float64{"voltage": 3.7, "capacity": 100}))

	ing := New(map[string]string{"maintenance": maintDir, "quality": qualDir}, Filter{})
	res, err := ing.Ingest(context.Background())
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if len(res.Records) != 3 {
		t.Fatalf("records = %d, want 3", len(res.Records))
	}
	if len(res.Errors) != 0 {
		t.Fatalf("errors = %d, want 0", len(res.Errors))
	}
}

func TestIngestMalformedJSON(t *testing.T) {
	base := t.TempDir()
	maintDir := filepath.Join(base, "maintenance")
	if err := os.MkdirAll(maintDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	good := sampleRecord("G1", "maintenance", "LINE-A", "EQ-1", time.Now().UTC(), map[string]float64{"temperature": 25})
	writeRecord(t, maintDir, "good.json", good)
	if err := os.WriteFile(filepath.Join(maintDir, "bad.json"), []byte(`{bad json`), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	ing := New(map[string]string{"maintenance": maintDir}, Filter{})
	res, err := ing.Ingest(context.Background())
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if len(res.Records) != 1 {
		t.Fatalf("records = %d, want 1", len(res.Records))
	}
	if len(res.Errors) != 1 {
		t.Fatalf("errors = %d, want 1", len(res.Errors))
	}
}

func TestIngestFilters(t *testing.T) {
	base := t.TempDir()
	maintDir := filepath.Join(base, "maintenance")
	ts := time.Date(2026, 8, 17, 8, 30, 0, 0, time.UTC)
	writeRecord(t, maintDir, "a.json", sampleRecord("A", "maintenance", "LINE-A", "EQ-1", ts, nil))
	writeRecord(t, maintDir, "b.json", sampleRecord("B", "maintenance", "LINE-B", "EQ-2", ts, nil))
	writeRecord(t, maintDir, "c.json", sampleRecord("C", "maintenance", "LINE-A", "EQ-1", ts.Add(48*time.Hour), nil))

	ing := New(map[string]string{"maintenance": maintDir}, Filter{
		Line: "LINE-A",
		From: ts.Add(-time.Hour),
		To:   ts.Add(2 * time.Hour),
	})
	res, err := ing.Ingest(context.Background())
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if len(res.Records) != 1 {
		t.Fatalf("records = %d, want 1 (only A matches line+date)", len(res.Records))
	}
	if res.Records[0].ID != "A" {
		t.Fatalf("record = %s, want A", res.Records[0].ID)
	}
}

func TestIngestToBoundaryIsExclusive(t *testing.T) {
	base := t.TempDir()
	maintDir := filepath.Join(base, "maintenance")
	to := time.Date(2026, 8, 17, 9, 0, 0, 0, time.UTC)
	writeRecord(t, maintDir, "before.json", sampleRecord("before", "maintenance", "LINE-A", "EQ-1", to.Add(-time.Minute), nil))
	writeRecord(t, maintDir, "at-boundary.json", sampleRecord("at-boundary", "maintenance", "LINE-A", "EQ-1", to, nil))

	ing := New(map[string]string{"maintenance": maintDir}, Filter{To: to})
	res, err := ing.Ingest(context.Background())
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if len(res.Records) != 1 || res.Records[0].ID != "before" {
		t.Fatalf("records = %+v, want only the record before the exclusive boundary", res.Records)
	}
}

func TestIngestCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	ing := New(map[string]string{"maintenance": t.TempDir()}, Filter{})
	_, err := ing.Ingest(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Ingest error = %v, want context.Canceled", err)
	}
}

func TestIngestCancelledContextWithoutInputs(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	ing := New(nil, Filter{})
	_, err := ing.Ingest(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Ingest error = %v, want context.Canceled", err)
	}
}

func TestIngestNonExistentDir(t *testing.T) {
	ing := New(map[string]string{"maintenance": "/nonexistent/path/xyz"}, Filter{})
	res, err := ing.Ingest(context.Background())
	if err != nil {
		t.Fatalf("Ingest on missing dir: %v", err)
	}
	if len(res.Records) != 0 {
		t.Fatalf("records = %d, want 0", len(res.Records))
	}
}

func TestIngestArrayFile(t *testing.T) {
	base := t.TempDir()
	maintDir := filepath.Join(base, "maintenance")
	if err := os.MkdirAll(maintDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	ts := time.Now().UTC()
	recs := []models.Record{
		sampleRecord("A1", "maintenance", "LINE-A", "EQ-1", ts, map[string]float64{"temperature": 25}),
		sampleRecord("A2", "maintenance", "LINE-A", "EQ-1", ts.Add(10*time.Minute), map[string]float64{"temperature": 26}),
	}
	data, _ := json.Marshal(recs)
	if err := os.WriteFile(filepath.Join(maintDir, "array.json"), data, 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	ing := New(map[string]string{"maintenance": maintDir}, Filter{})
	res, err := ing.Ingest(context.Background())
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if len(res.Records) != 2 {
		t.Fatalf("records = %d, want 2", len(res.Records))
	}
}
