// Package report generates the traceable output artifacts of a batchctl run:
// per-batch reports (including consistency certificates for quality batches),
// the aggregated exception ledger and the overall summary. All writes are
// atomic (write-temp-then-rename) so a crash never leaves a half-written file.
package report

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"batchctl/internal/config"
	"batchctl/internal/models"
)

// BatchInput bundles the data needed to generate a single batch report.
type BatchInput struct {
	Batch         models.Batch
	Discrepancies []models.Discrepancy
}

// Generator writes report artifacts into the configured output directory.
type Generator struct {
	cfg   *config.Config
	runID string
}

// New creates a Generator, ensuring the output directory exists.
func New(cfg *config.Config, runID string) (*Generator, error) {
	if err := os.MkdirAll(cfg.OutputDir, 0o755); err != nil {
		return nil, fmt.Errorf("create output dir: %w", err)
	}
	return &Generator{cfg: cfg, runID: runID}, nil
}

// WriteBatchReport writes the per-batch report and, for quality batches, the
// consistency certificate. It returns the path of the report file.
func (g *Generator) WriteBatchReport(in BatchInput) (string, error) {
	br := g.buildReport(in)
	dir := filepath.Join(g.cfg.OutputDir, "batches", br.BatchID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("create batch dir: %w", err)
	}
	path := filepath.Join(dir, "report.json")
	if err := WriteJSON(path, br); err != nil {
		return "", err
	}
	if br.Consistency != nil {
		certPath := filepath.Join(dir, "certificate.json")
		if err := WriteJSON(certPath, br.Consistency); err != nil {
			return "", err
		}
	}
	return path, nil
}

func (g *Generator) buildReport(in BatchInput) models.BatchReport {
	br := models.BatchReport{
		BatchID:       in.Batch.ID,
		Key:           in.Batch.Key,
		Type:          in.Batch.Type,
		Line:          in.Batch.Line,
		EquipmentID:   in.Batch.EquipmentID,
		BucketStart:   in.Batch.BucketStart,
		BucketEnd:     in.Batch.BucketEnd,
		RecordCount:   len(in.Batch.Records),
		Aggregates:    in.Batch.Aggregates,
		Discrepancies: in.Discrepancies,
		GeneratedAt:   time.Now().UTC(),
	}
	if agg, ok := in.Batch.Aggregates[g.cfg.ReportMetrics.Energy]; ok {
		br.EnergyKWh = agg.Sum
	}
	if agg, ok := in.Batch.Aggregates[g.cfg.ReportMetrics.Labor]; ok {
		br.LaborMinutes = agg.Sum
	}
	if in.Batch.Type == models.TypeQuality {
		br.Consistency = g.computeConsistency(in.Batch)
	}
	return br
}

func (g *Generator) computeConsistency(batch models.Batch) *models.Consistency {
	c := &models.Consistency{}
	if agg, ok := batch.Aggregates["voltage"]; ok {
		c.VoltageSpread = agg.Max - agg.Min
		c.VoltageConsistent = c.VoltageSpread <= g.cfg.ConsistencyThresholds.VoltageSpread
	}
	if agg, ok := batch.Aggregates["capacity"]; ok {
		c.CapacitySpread = agg.Max - agg.Min
		c.CapacityConsistent = c.CapacitySpread <= g.cfg.ConsistencyThresholds.CapacitySpread
	}
	c.Pass = c.VoltageConsistent && c.CapacityConsistent
	return c
}

// WriteExceptionLedger writes the aggregated discrepancy ledger and returns
// its path.
func (g *Generator) WriteExceptionLedger(discrepancies []models.Discrepancy) (string, error) {
	ledger := models.ExceptionLedger{
		RunID:         g.runID,
		GeneratedAt:   time.Now().UTC(),
		Discrepancies: discrepancies,
	}
	for _, d := range discrepancies {
		switch d.Severity {
		case "error":
			ledger.ErrorCount++
		case "warning":
			ledger.WarningCount++
		}
	}
	sort.SliceStable(ledger.Discrepancies, func(i, j int) bool {
		if ledger.Discrepancies[i].BatchID != ledger.Discrepancies[j].BatchID {
			return ledger.Discrepancies[i].BatchID < ledger.Discrepancies[j].BatchID
		}
		return ledger.Discrepancies[i].RecordID < ledger.Discrepancies[j].RecordID
	})
	path := filepath.Join(g.cfg.OutputDir, "exception_ledger.json")
	if err := WriteJSON(path, ledger); err != nil {
		return "", err
	}
	return path, nil
}

// WriteSummary writes the overall run summary and returns its path.
func (g *Generator) WriteSummary(summary models.SummaryReport) (string, error) {
	path := filepath.Join(g.cfg.OutputDir, "summary.json")
	if err := WriteJSON(path, summary); err != nil {
		return "", err
	}
	return path, nil
}

// WriteJSON marshals v to JSON and writes it atomically to path.
func WriteJSON(path string, v interface{}) error {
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
