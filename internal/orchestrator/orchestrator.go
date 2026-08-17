// Package orchestrator coordinates the full batchctl pipeline: ingest records,
// merge them into time-bucketed batches, validate each batch against configured
// rules and emit traceable reports plus an exception ledger.
//
// The orchestrator is idempotent: it consults a persistent [state.Store] so that
// batches already processed to a given stage are skipped on resume. It supports
// a dry-run mode for pre-execution review, a force mode for intentional
// re-runs, concurrent batch processing bounded by a worker pool and graceful
// cancellation via context. Non-fatal per-batch failures are collected into the
// summary rather than aborting the whole run.
package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"sort"
	"sync"
	"time"

	"batchctl/internal/config"
	"batchctl/internal/ingest"
	"batchctl/internal/merge"
	"batchctl/internal/models"
	"batchctl/internal/report"
	"batchctl/internal/state"
	"batchctl/internal/validate"
)

// Options controls a single orchestrator run.
type Options struct {
	From    time.Time
	To      time.Time
	Line    string
	DryRun  bool
	Force   bool
	Workers int
}

// RunResult summarises a completed run.
type RunResult struct {
	RunID        string
	Summary      models.SummaryReport
	LedgerPath   string
	SummaryPath  string
	BatchReports []string
}

// Orchestrator coordinates the pipeline phases.
type Orchestrator struct {
	cfg *config.Config
	log *log.Logger
}

// New creates an Orchestrator. If logger is nil the standard logger is used.
func New(cfg *config.Config, logger *log.Logger) *Orchestrator {
	if logger == nil {
		logger = log.New(os.Stderr, "", log.LstdFlags)
	}
	return &Orchestrator{cfg: cfg, log: logger}
}

// Run executes the full pipeline. It is safe to call repeatedly: completed
// stages are skipped unless Force is set.
func (o *Orchestrator) Run(ctx context.Context, opts Options) (*RunResult, error) {
	runID := newRunID()

	store, err := state.New(o.cfg.StateDir)
	if err != nil {
		return nil, fmt.Errorf("init state: %w", err)
	}

	// Phase 1: ingest.
	ingester := ingest.New(o.cfg.InputDirs, ingest.Filter{From: opts.From, To: opts.To, Line: opts.Line})
	ingestRes, err := ingester.Ingest(ctx)
	if err != nil {
		return nil, fmt.Errorf("ingest: %w", err)
	}
	o.log.Printf("ingested %d records, %d file errors", len(ingestRes.Records), len(ingestRes.Errors))

	// Phase 2: merge (idempotent persistence).
	merger := merge.New(o.cfg.BucketDuration())
	batches, err := o.mergePhase(ctx, store, merger, ingestRes.Records, opts)
	if err != nil {
		return nil, fmt.Errorf("merge: %w", err)
	}
	o.log.Printf("merged into %d batches", len(batches))

	// Phase 3: validate + report (concurrent, idempotent).
	validator := validate.New(o.cfg.Rules)
	var gen *report.Generator
	if !opts.DryRun {
		gen, err = report.New(o.cfg, runID)
		if err != nil {
			return nil, fmt.Errorf("init report generator: %w", err)
		}
	}
	discreps, reportPaths, reported, skipped, batchErrs, perr := o.processPhase(ctx, store, validator, gen, batches, opts)
	if perr != nil {
		return nil, perr
	}
	o.log.Printf("reported %d batches, skipped %d, %d discrepancies", reported, skipped, len(discreps))

	// Phase 4: aggregate outputs (skipped entirely in dry-run).
	batchIDs := make([]string, 0, len(batches))
	for _, b := range batches {
		batchIDs = append(batchIDs, b.ID)
	}
	summary := buildSummary(runID, opts, ingestRes, batches, discreps, reportPaths, reported, skipped, batchErrs)

	var ledgerPath, summaryPath string
	if !opts.DryRun {
		ledgerPath, err = gen.WriteExceptionLedger(discreps)
		if err != nil {
			return nil, fmt.Errorf("write ledger: %w", err)
		}
		summaryPath, err = gen.WriteSummary(summary)
		if err != nil {
			return nil, fmt.Errorf("write summary: %w", err)
		}
	}

	return &RunResult{
		RunID:        runID,
		Summary:      summary,
		LedgerPath:   ledgerPath,
		SummaryPath:  summaryPath,
		BatchReports: reportPaths,
	}, nil
}

func (o *Orchestrator) mergePhase(ctx context.Context, store *state.Store, merger *merge.Merger, records []models.Record, opts Options) ([]models.Batch, error) {
	groups, err := merger.Group(ctx, records)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	batches := make([]models.Batch, 0, len(keys))
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		batch := merger.Build(key, groups[key])
		if !opts.DryRun && !opts.Force && store.IsDone(batch.ID, state.StageMerged) {
			if loaded, lerr := store.LoadBatch(batch.ID); lerr == nil {
				batch = loaded
			} else {
				o.log.Printf("load merged batch %s failed, using fresh merge: %v", batch.ID, lerr)
			}
		} else if !opts.DryRun {
			if err := store.SaveBatch(batch); err != nil {
				return nil, fmt.Errorf("save merged batch %s: %w", batch.ID, err)
			}
			if err := store.MarkDone(batch.ID, state.StageMerged); err != nil {
				return nil, fmt.Errorf("mark merged %s: %w", batch.ID, err)
			}
		}
		batches = append(batches, batch)
	}
	return batches, nil
}

func (o *Orchestrator) processPhase(ctx context.Context, store *state.Store, validator *validate.Validator, gen *report.Generator, batches []models.Batch, opts Options) (discreps []models.Discrepancy, reportPaths []string, reported, skipped int, batchErrs []models.BatchError, ferr error) {
	workers := opts.Workers
	if workers <= 0 {
		workers = o.cfg.Workers
	}
	if workers < 1 {
		workers = 1
	}

	var discMu, pathMu, errMu sync.Mutex
	var fatalErr error
	var fatalMu sync.Mutex
	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup

	setFatal := func(err error) {
		fatalMu.Lock()
		if fatalErr == nil {
			fatalErr = err
		}
		fatalMu.Unlock()
	}

loop:
	for i := range batches {
		batch := batches[i]
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			break loop
		}
		wg.Add(1)
		go func(b models.Batch) {
			defer wg.Done()
			defer func() { <-sem }()

			d, path, wasSkipped, perr := o.processBatch(ctx, store, validator, gen, b, opts)

			discMu.Lock()
			discreps = append(discreps, d...)
			discMu.Unlock()

			if path != "" {
				pathMu.Lock()
				reportPaths = append(reportPaths, path)
				pathMu.Unlock()
			}
			if wasSkipped {
				pathMu.Lock()
				skipped++
				pathMu.Unlock()
			} else if perr == nil && !opts.DryRun {
				pathMu.Lock()
				reported++
				pathMu.Unlock()
			}

			if perr != nil {
				if errors.Is(perr, context.Canceled) || errors.Is(perr, context.DeadlineExceeded) {
					setFatal(perr)
					return
				}
				errMu.Lock()
				batchErrs = append(batchErrs, models.BatchError{BatchID: b.ID, Stage: "process", Error: perr.Error()})
				errMu.Unlock()
			}
		}(batch)
	}
	wg.Wait()

	if fatalErr != nil {
		ferr = fatalErr
	}
	return
}

func (o *Orchestrator) processBatch(ctx context.Context, store *state.Store, validator *validate.Validator, gen *report.Generator, batch models.Batch, opts Options) (discreps []models.Discrepancy, reportPath string, skipped bool, err error) {
	if err := ctx.Err(); err != nil {
		return nil, "", false, err
	}

	// Validate (load cached result unless force/dry-run).
	useCache := !opts.DryRun && !opts.Force && store.IsDone(batch.ID, state.StageValidated)
	if useCache {
		loaded, lerr := store.LoadDiscrepancies(batch.ID)
		if lerr != nil {
			o.log.Printf("load discrepancies %s failed, re-validating: %v", batch.ID, lerr)
			useCache = false
		} else {
			discreps = loaded
		}
	}
	if !useCache {
		discreps = validator.ValidateBatch(batch).Discrepancies
		if !opts.DryRun {
			if err := store.SaveDiscrepancies(batch.ID, discreps); err != nil {
				return discreps, "", false, fmt.Errorf("save discrepancies %s: %w", batch.ID, err)
			}
			if err := store.MarkDone(batch.ID, state.StageValidated); err != nil {
				return discreps, "", false, fmt.Errorf("mark validated %s: %w", batch.ID, err)
			}
		}
	}

	// Report.
	if opts.DryRun {
		return discreps, "", false, nil
	}
	if !opts.Force && store.IsDone(batch.ID, state.StageReported) {
		return discreps, "", true, nil
	}
	p, err := gen.WriteBatchReport(report.BatchInput{Batch: batch, Discrepancies: discreps})
	if err != nil {
		return discreps, "", false, fmt.Errorf("write report %s: %w", batch.ID, err)
	}
	if err := store.MarkDone(batch.ID, state.StageReported); err != nil {
		return discreps, p, false, fmt.Errorf("mark reported %s: %w", batch.ID, err)
	}
	return discreps, p, false, nil
}

func buildSummary(runID string, opts Options, ingestRes ingest.Result, batches []models.Batch, discreps []models.Discrepancy, reportPaths []string, reported, skipped int, batchErrs []models.BatchError) models.SummaryReport {
	errCount, warnCount := 0, 0
	for _, d := range discreps {
		switch d.Severity {
		case "error":
			errCount++
		case "warning":
			warnCount++
		}
	}
	batchIDs := make([]string, 0, len(batches))
	for _, b := range batches {
		batchIDs = append(batchIDs, b.ID)
	}
	return models.SummaryReport{
		RunID:              runID,
		GeneratedAt:        time.Now().UTC(),
		From:               opts.From,
		To:                 opts.To,
		Line:               opts.Line,
		DryRun:             opts.DryRun,
		Force:              opts.Force,
		TotalRecords:       len(ingestRes.Records),
		TotalBatches:       len(batches),
		ReportedBatches:    reported,
		SkippedBatches:     skipped,
		TotalDiscrepancies: len(discreps),
		ErrorCount:         errCount,
		WarningCount:       warnCount,
		Batches:            batchIDs,
		IngestErrors:       ingestRes.Errors,
		BatchErrors:        batchErrs,
	}
}

func newRunID() string {
	return fmt.Sprintf("run-%s-%d", time.Now().UTC().Format("20060102T150405"), os.Getpid())
}
