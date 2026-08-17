// Package state provides a concurrency-safe, file-backed store that tracks the
// completion of pipeline stages per batch. It enables idempotent resume: a
// batch already marked as merged/validated/reported is not re-processed on the
// next run. Merged batches and validation results are persisted to disk so that
// a crash mid-run never loses completed work.
package state

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"batchctl/internal/models"
)

// Stage identifies a pipeline phase tracked in the state store.
type Stage string

const (
	// StageMerged marks a batch whose merge result has been persisted.
	StageMerged Stage = "merged"
	// StageValidated marks a batch whose validation result has been persisted.
	StageValidated Stage = "validated"
	// StageReported marks a batch whose report has been written.
	StageReported Stage = "reported"
)

// BatchState records the stages completed for a single batch.
type BatchState struct {
	BatchID   string         `json:"batch_id"`
	Stages    map[Stage]bool `json:"stages"`
	UpdatedAt time.Time      `json:"updated_at"`
}

// Store is a concurrency-safe, file-backed state store.
type Store struct {
	mu           sync.Mutex
	statePath    string
	mergedDir    string
	validatedDir string
	batches      map[string]*BatchState
}

// New creates a Store rooted at stateDir, creating directories as needed and
// loading any existing state file.
func New(stateDir string) (*Store, error) {
	s := &Store{
		statePath:    filepath.Join(stateDir, "pipeline_state.json"),
		mergedDir:    filepath.Join(stateDir, "merged"),
		validatedDir: filepath.Join(stateDir, "validated"),
		batches:      make(map[string]*BatchState),
	}
	for _, d := range []string{stateDir, s.mergedDir, s.validatedDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, fmt.Errorf("create state dir %s: %w", d, err)
		}
	}
	if err := s.load(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) load() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := os.ReadFile(s.statePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read state: %w", err)
	}
	var m map[string]*BatchState
	if err := json.Unmarshal(data, &m); err != nil {
		return fmt.Errorf("parse state: %w", err)
	}
	if m != nil {
		s.batches = m
	}
	return nil
}

func (s *Store) persistLocked() error {
	data, err := json.MarshalIndent(s.batches, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}
	tmp := s.statePath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("write state: %w", err)
	}
	if err := os.Rename(tmp, s.statePath); err != nil {
		return fmt.Errorf("rename state: %w", err)
	}
	return nil
}

// IsDone reports whether the batch has completed the given stage.
func (s *Store) IsDone(batchID string, stage Stage) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	bs, ok := s.batches[batchID]
	if !ok {
		return false
	}
	return bs.Stages[stage]
}

// MarkDone records stage completion for a batch and persists immediately.
func (s *Store) MarkDone(batchID string, stage Stage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	bs, ok := s.batches[batchID]
	if !ok {
		bs = &BatchState{BatchID: batchID, Stages: make(map[Stage]bool)}
		s.batches[batchID] = bs
	}
	bs.Stages[stage] = true
	bs.UpdatedAt = time.Now().UTC()
	return s.persistLocked()
}

// SaveBatch persists a merged batch to disk.
func (s *Store) SaveBatch(batch models.Batch) error {
	path := filepath.Join(s.mergedDir, batch.ID+".json")
	return writeJSONFile(path, batch)
}

// LoadBatch reads a previously persisted merged batch.
func (s *Store) LoadBatch(batchID string) (models.Batch, error) {
	path := filepath.Join(s.mergedDir, batchID+".json")
	var batch models.Batch
	if err := readJSONFile(path, &batch); err != nil {
		return models.Batch{}, err
	}
	return batch, nil
}

// SaveDiscrepancies persists validation results for a batch.
func (s *Store) SaveDiscrepancies(batchID string, discreps []models.Discrepancy) error {
	path := filepath.Join(s.validatedDir, batchID+".json")
	return writeJSONFile(path, discreps)
}

// LoadDiscrepancies reads previously persisted validation results for a batch.
func (s *Store) LoadDiscrepancies(batchID string) ([]models.Discrepancy, error) {
	path := filepath.Join(s.validatedDir, batchID+".json")
	var discreps []models.Discrepancy
	if err := readJSONFile(path, &discreps); err != nil {
		return nil, err
	}
	return discreps, nil
}

// Snapshot returns a defensive copy of the current per-batch state.
func (s *Store) Snapshot() map[string]BatchState {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]BatchState, len(s.batches))
	for k, v := range s.batches {
		out[k] = *v
	}
	return out
}

// ResetStages clears the given stages for the listed batches and persists.
func (s *Store) ResetStages(batchIDs []string, stages ...Stage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range batchIDs {
		bs, ok := s.batches[id]
		if !ok {
			continue
		}
		for _, st := range stages {
			delete(bs.Stages, st)
		}
		bs.UpdatedAt = time.Now().UTC()
	}
	return s.persistLocked()
}

func writeJSONFile(path string, v interface{}) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal %s: %w", path, err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", path, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("rename %s: %w", path, err)
	}
	return nil
}

func readJSONFile(path string, v interface{}) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}
