// Command batchctl is a local command-line automation tool for daily batch
// processing of battery-factory maintenance, safety and quality records.
//
// It reads JSON records from configured input directories, merges them by
// production line, equipment and time bucket, validates required metrics and
// value ranges, then emits traceable batch reports, consistency certificates,
// energy/labour summaries and an exception ledger. The pipeline is idempotent
// (resumable), supports a dry-run preview mode and can be re-run by date range
// or production line.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"batchctl/internal/config"
	"batchctl/internal/orchestrator"
	"batchctl/internal/state"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "batchctl: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) < 2 {
		return usage()
	}
	cmd := os.Args[1]
	switch cmd {
	case "run":
		return cmdRun(os.Args[2:])
	case "state":
		return cmdState(os.Args[2:])
	case "help", "-h", "--help":
		return usage()
	default:
		return fmt.Errorf("unknown command %q; available: run, state", cmd)
	}
}

func commonFlags(fs *flag.FlagSet) (configPath *string, from *string, to *string, line *string, workers *int) {
	configPath = fs.String("config", "config.json", "path to the JSON config file")
	from = fs.String("from", "", "inclusive start date (RFC3339 or YYYY-MM-DD)")
	to = fs.String("to", "", "exclusive end date (RFC3339 or YYYY-MM-DD)")
	line = fs.String("line", "", "filter by production line")
	workers = fs.Int("workers", 0, "concurrent workers (0 = config default)")
	return
}

func cmdRun(args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	configPath, from, to, line, workers := commonFlags(fs)
	dryRun := fs.Bool("dry-run", false, "preview without writing outputs or updating state")
	force := fs.Bool("force", false, "re-validate and re-report matching batches")
	fs.Parse(args)

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}

	opts := orchestrator.Options{
		DryRun:  *dryRun,
		Force:   *force,
		Line:    *line,
		Workers: *workers,
	}
	if *from != "" {
		opts.From, err = parseDate(*from)
		if err != nil {
			return err
		}
	}
	if *to != "" {
		opts.To, err = parseDate(*to)
		if err != nil {
			return err
		}
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	orch := orchestrator.New(cfg, log.New(os.Stderr, "batchctl: ", log.LstdFlags))
	result, err := orch.Run(ctx, opts)
	if err != nil {
		return err
	}
	printResult(result, *dryRun)
	return nil
}

func cmdState(args []string) error {
	fs := flag.NewFlagSet("state", flag.ExitOnError)
	configPath, _, _, _, _ := commonFlags(fs)
	fs.Parse(args)

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}
	store, err := state.New(cfg.StateDir)
	if err != nil {
		return err
	}
	snap := store.Snapshot()
	ids := make([]string, 0, len(snap))
	for id := range snap {
		ids = append(ids, id)
	}
	fmt.Printf("%d batch(es) in state at %s\n", len(ids), cfg.StateDir)
	for _, id := range sortedStrings(ids) {
		bs := snap[id]
		stages := make([]string, 0, 3)
		if bs.Stages[state.StageMerged] {
			stages = append(stages, string(state.StageMerged))
		}
		if bs.Stages[state.StageValidated] {
			stages = append(stages, string(state.StageValidated))
		}
		if bs.Stages[state.StageReported] {
			stages = append(stages, string(state.StageReported))
		}
		fmt.Printf("  %s  [%s]\n", id, joinStrings(stages, ", "))
	}
	return nil
}

func printResult(r *orchestrator.RunResult, dryRun bool) {
	mode := "executed"
	if dryRun {
		mode = "dry-run preview"
	}
	fmt.Printf("run %s (%s)\n", r.RunID, mode)
	fmt.Printf("  batches:     %d (reported %d, skipped %d)\n", r.Summary.TotalBatches, r.Summary.ReportedBatches, r.Summary.SkippedBatches)
	fmt.Printf("  records:     %d\n", r.Summary.TotalRecords)
	fmt.Printf("  discrepancies: %d (errors %d, warnings %d)\n", r.Summary.TotalDiscrepancies, r.Summary.ErrorCount, r.Summary.WarningCount)
	if len(r.Summary.IngestErrors) > 0 {
		fmt.Printf("  ingest errors: %d\n", len(r.Summary.IngestErrors))
	}
	if len(r.Summary.BatchErrors) > 0 {
		fmt.Printf("  batch errors:  %d\n", len(r.Summary.BatchErrors))
	}
	if !dryRun {
		fmt.Printf("  summary:     %s\n", r.SummaryPath)
		fmt.Printf("  ledger:      %s\n", r.LedgerPath)
		fmt.Printf("  reports:     %d file(s) under batches/\n", len(r.BatchReports))
	}
}

func parseDate(s string) (time.Time, error) {
	formats := []string{time.RFC3339, "2006-01-02", "2006-01-02T15:04:05"}
	for _, f := range formats {
		if t, err := time.Parse(f, s); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("invalid date %q (use RFC3339 or YYYY-MM-DD)", s)
}

func usage() error {
	fmt.Fprint(os.Stderr, `batchctl — battery-factory batch processing tool

Usage:
  batchctl run  --config PATH [--from DATE] [--to DATE] [--line LINE]
                [--dry-run] [--force] [--workers N]
  batchctl state --config PATH

Commands:
  run    Execute the ingest → merge → validate → report pipeline.
         --dry-run  Preview without writing outputs or updating state.
         --force    Re-validate and re-report matching batches.
  state  Print the persisted per-batch stage state.

Filters:
  --from   Inclusive start timestamp (records at or after).
  --to     Exclusive end timestamp (records before).
  --line   Restrict to a single production line.
`)
	return fmt.Errorf("usage")
}

func sortedStrings(s []string) []string {
	out := make([]string, len(s))
	copy(out, s)
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j-1] > out[j]; j-- {
			out[j-1], out[j] = out[j], out[j-1]
		}
	}
	return out
}

func joinStrings(s []string, sep string) string {
	if len(s) == 0 {
		return ""
	}
	out := s[0]
	for _, v := range s[1:] {
		out += sep + v
	}
	return out
}
