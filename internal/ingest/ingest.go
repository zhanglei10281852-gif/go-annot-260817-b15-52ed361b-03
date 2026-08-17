// Package ingest reads JSON record files from the configured input directories
// (maintenance, safety, quality) and normalises them into a slice of
// [models.Record]. Files that cannot be parsed are collected as non-fatal
// ingest errors so that a single corrupt file never aborts the whole run.
package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"batchctl/internal/models"
)

// Filter narrows the records ingested by date range and/or production line.
// A zero From or To value disables the corresponding bound.
type Filter struct {
	From time.Time
	To   time.Time
	Line string
}

// Result holds ingested records together with per-file parse errors.
type Result struct {
	Records []models.Record
	Errors  []models.IngestError
}

// Ingester walks configured directories and parses JSON record files.
type Ingester struct {
	dirs   map[string]string
	filter Filter
}

// New creates an Ingester for the given type-to-directory mapping and filter.
func New(dirs map[string]string, filter Filter) *Ingester {
	return &Ingester{dirs: dirs, filter: filter}
}

// Ingest walks all configured directories and returns parsed, filtered records.
func (in *Ingester) Ingest(ctx context.Context) (Result, error) {
	var res Result
	if err := ctx.Err(); err != nil {
		return res, err
	}
	// Deterministic directory order keeps output stable across runs.
	types := orderedKeys(in.dirs)
	for _, typ := range types {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		if err := in.walkDir(ctx, models.RecordType(typ), in.dirs[typ], &res); err != nil {
			return res, err
		}
	}
	return res, nil
}

func (in *Ingester) walkDir(ctx context.Context, typ models.RecordType, dir string, res *Result) error {
	info, err := os.Stat(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("stat dir %s: %w", dir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("input path is not a directory: %s", dir)
	}
	return filepath.WalkDir(dir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			res.Errors = append(res.Errors, models.IngestError{Path: path, Error: walkErr.Error()})
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if filepath.Ext(path) != ".json" {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := in.parseFile(typ, path, res); err != nil {
			res.Errors = append(res.Errors, models.IngestError{Path: path, Error: err.Error()})
		}
		return nil
	})
}

func (in *Ingester) parseFile(typ models.RecordType, path string, res *Result) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read file: %w", err)
	}
	// Accept either a single JSON object or an array of objects.
	var records []models.Record
	if err := json.Unmarshal(data, &records); err != nil {
		var single models.Record
		if err2 := json.Unmarshal(data, &single); err2 != nil {
			return fmt.Errorf("parse json: %w", err2)
		}
		records = []models.Record{single}
	}
	for i := range records {
		rec := records[i]
		if rec.Type == "" {
			rec.Type = typ
		}
		if rec.SourceFile == "" {
			rec.SourceFile = path
		}
		if rec.ID == "" {
			rec.ID = fmt.Sprintf("%s#%d", filepath.Base(path), i)
		}
		if !in.matchesFilter(rec) {
			continue
		}
		res.Records = append(res.Records, rec)
	}
	return nil
}

func (in *Ingester) matchesFilter(rec models.Record) bool {
	if in.filter.Line != "" && rec.Line != in.filter.Line {
		return false
	}
	if !in.filter.From.IsZero() && rec.Timestamp.Before(in.filter.From) {
		return false
	}
	if !in.filter.To.IsZero() && !rec.Timestamp.Before(in.filter.To) {
		return false
	}
	return true
}

func orderedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sortStrings(keys)
	return keys
}

func sortStrings(s []string) {
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j-1] > s[j]; j-- {
			s[j-1], s[j] = s[j], s[j-1]
		}
	}
}
