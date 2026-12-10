package scan

import (
	"encoding/json"
	"fmt"
	"io"
	"strconv"

	"storage4/catalogue"
)

// The report file hands the findings of a Verify on one host to the repair
// planner (docs/tools.md §5). It carries no file names or metadata.

const (
	reportFormat  = "storage4-scan-report"
	reportVersion = 1
)

type fileReport struct {
	Format   string        `json:"format"`
	Version  int           `json:"version"`
	Volumes  int           `json:"volumes"`
	Findings []fileFinding `json:"findings"`
}

type fileFinding struct {
	Kind   Kind   `json:"kind"`
	Disk   string `json:"disk"`
	Bucket string `json:"bucket"`
	Volume string `json:"volume"`
	Detail string `json:"detail"`
}

// Encode writes the report as JSON.
func (r *Report) Encode(w io.Writer) error {
	out := fileReport{Format: reportFormat, Version: reportVersion, Volumes: r.Volumes, Findings: []fileFinding{}}
	for _, f := range r.Findings {
		out.Findings = append(out.Findings, fileFinding{f.Kind, f.Disk.String(), f.Bucket, fmt.Sprintf("%016x", f.Volume), f.Detail})
	}
	e := json.NewEncoder(w)
	e.SetIndent("", "  ")
	if err := e.Encode(out); err != nil {
		return fmt.Errorf("scan report: %w", err)
	}
	return nil
}

// DecodeReport reads what Encode wrote.
func DecodeReport(rd io.Reader) (*Report, error) {
	var in fileReport
	if err := json.NewDecoder(rd).Decode(&in); err != nil {
		return nil, fmt.Errorf("scan report: %w", err)
	}
	if in.Format != reportFormat || in.Version != reportVersion {
		return nil, fmt.Errorf("scan report: not a version %d report", reportVersion)
	}
	r := &Report{Volumes: in.Volumes}
	for _, f := range in.Findings {
		d, err := catalogue.ParseDiskID(f.Disk)
		if err != nil {
			return nil, fmt.Errorf("scan report: %w", err)
		}
		v, err := strconv.ParseUint(f.Volume, 16, 64)
		if err != nil {
			return nil, fmt.Errorf("scan report: %w", err)
		}
		r.Findings = append(r.Findings, Finding{f.Kind, d, f.Bucket, v, f.Detail})
	}
	return r, nil
}
