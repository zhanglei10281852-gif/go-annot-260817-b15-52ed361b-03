package state

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"batchctl/internal/models"
)

func TestStatePersistLoadAndMarkDone(t *testing.T) {
	dir := t.TempDir()
	store, err := New(dir)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if store.IsDone("batch-1", StageMerged) {
		t.Fatal("batch-1 should not be merged yet")
	}
	if err := store.MarkDone("batch-1", StageMerged); err != nil {
		t.Fatalf("MarkDone: %v", err)
	}
	if !store.IsDone("batch-1", StageMerged) {
		t.Fatal("batch-1 should be merged now")
	}

	// Reload to verify persistence.
	store2, err := New(dir)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if !store2.IsDone("batch-1", StageMerged) {
		t.Fatal("batch-1 should still be merged after reload")
	}
}

func TestStateResumeSkipsCompleted(t *testing.T) {
	dir := t.TempDir()
	store, _ := New(dir)
	_ = store.MarkDone("b1", StageMerged)
	_ = store.MarkDone("b1", StageValidated)
	_ = store.MarkDone("b1", StageReported)

	snap := store.Snapshot()
	bs := snap["b1"]
	if !bs.Stages[StageMerged] || !bs.Stages[StageValidated] || !bs.Stages[StageReported] {
		t.Fatalf("all stages should be done: %+v", bs.Stages)
	}
}

func TestStateResetStages(t *testing.T) {
	dir := t.TempDir()
	store, _ := New(dir)
	_ = store.MarkDone("b1", StageMerged)
	_ = store.MarkDone("b1", StageValidated)
	_ = store.MarkDone("b1", StageReported)

	if err := store.ResetStages([]string{"b1"}, StageReported, StageValidated); err != nil {
		t.Fatalf("ResetStages: %v", err)
	}
	if store.IsDone("b1", StageReported) {
		t.Fatal("reported should be reset")
	}
	if store.IsDone("b1", StageValidated) {
		t.Fatal("validated should be reset")
	}
	if !store.IsDone("b1", StageMerged) {
		t.Fatal("merged should still be done")
	}
}

func TestStateSaveLoadBatch(t *testing.T) {
	dir := t.TempDir()
	store, _ := New(dir)
	batch := models.Batch{
		ID:   "b-load",
		Key:  "quality|LINE-A|EQ-1|2026",
		Type: models.TypeQuality,
		Aggregates: map[string]models.Aggregate{
			"voltage": {Count: 3, Sum: 11.1, Min: 3.6, Max: 3.8, Avg: 3.7},
		},
	}
	if err := store.SaveBatch(batch); err != nil {
		t.Fatalf("SaveBatch: %v", err)
	}
	loaded, err := store.LoadBatch("b-load")
	if err != nil {
		t.Fatalf("LoadBatch: %v", err)
	}
	if loaded.Type != models.TypeQuality {
		t.Fatalf("type = %s, want quality", loaded.Type)
	}
	if loaded.Aggregates["voltage"].Avg != 3.7 {
		t.Fatalf("avg = %v, want 3.7", loaded.Aggregates["voltage"].Avg)
	}
}

func TestStateSaveLoadDiscrepancies(t *testing.T) {
	dir := t.TempDir()
	store, _ := New(dir)
	disc := []models.Discrepancy{
		{BatchID: "b1", RecordID: "r1", Severity: "error", Code: "missing_field", Field: "voltage"},
	}
	if err := store.SaveDiscrepancies("b1", disc); err != nil {
		t.Fatalf("SaveDiscrepancies: %v", err)
	}
	loaded, err := store.LoadDiscrepancies("b1")
	if err != nil {
		t.Fatalf("LoadDiscrepancies: %v", err)
	}
	if len(loaded) != 1 || loaded[0].Field != "voltage" {
		t.Fatalf("loaded = %+v", loaded)
	}
}

func TestStateConcurrentMarkDone(t *testing.T) {
	dir := t.TempDir()
	store, _ := New(dir)
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			id := fmt.Sprintf("batch-%d", n)
			_ = store.MarkDone(id, StageMerged)
			_ = store.MarkDone(id, StageValidated)
			_ = store.MarkDone(id, StageReported)
			_ = store.IsDone(id, StageReported)
		}(i)
	}
	wg.Wait()
	snap := store.Snapshot()
	if len(snap) != 50 {
		t.Fatalf("batches = %d, want 50", len(snap))
	}
	for k, bs := range snap {
		if !bs.Stages[StageReported] {
			t.Fatalf("%s not reported", k)
		}
	}
}

func TestStateRemainsUsableAfterPersistFailure(t *testing.T) {
	dir := t.TempDir()
	store, err := New(dir)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	blockedTempPath := filepath.Join(dir, "pipeline_state.json.tmp")
	if err := os.Mkdir(blockedTempPath, 0o755); err != nil {
		t.Fatalf("create persistence obstruction: %v", err)
	}
	if err := store.MarkDone("batch-failed", StageMerged); err == nil {
		t.Fatal("MarkDone should fail while its temporary output path is unavailable")
	}
	if err := os.Remove(blockedTempPath); err != nil {
		t.Fatalf("remove persistence obstruction: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- store.MarkDone("batch-retry", StageMerged)
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("MarkDone after persistence recovery: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("state store remained unusable after the persistence failure")
	}
}
