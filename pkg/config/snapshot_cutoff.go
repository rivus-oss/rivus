package config

import (
	"fmt"
	"math"
	"regexp"
	"strings"
)

var snapshotCutoffColumn = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// Older workers reject this write mode instead of ignoring snapshot_cutoff and
// starting an unfiltered snapshot. The factory translates it only after resolution.
const IcebergSnapshotAutoCutoffWriteMode = "auto-cutoff-v1"

// An older worker must reject this mode before it can ignore archive_tables.
const IcebergSnapshotArchiveCutoffWriteMode = "auto-cutoff-archive-v1"

func NormalizeMySQLSnapshotCutoff(c MySQLSnapshotCutoffConfig) MySQLSnapshotCutoffConfig {
	c.Column = strings.TrimSpace(c.Column)
	if len(c.ArchiveTables) > 0 {
		tables := make([]string, len(c.ArchiveTables))
		for i, name := range c.ArchiveTables {
			tables[i] = strings.TrimSpace(name)
		}
		c.ArchiveTables = tables
	}
	if c.MinMonthRows == 0 {
		c.MinMonthRows = 10000
	}
	if c.MinGrowthRatio == 0 {
		c.MinGrowthRatio = 10
	}
	if c.LookbackMonths == 0 {
		c.LookbackMonths = 24
	}
	if c.QueryTimeoutSeconds == 0 {
		c.QueryTimeoutSeconds = 30
	}
	return c
}

func ValidateMySQLSnapshotCutoff(c MySQLTableConfig) error {
	if c.SnapshotCutoff == nil {
		return nil
	}
	if strings.TrimSpace(c.Filter) != "" {
		return fmt.Errorf("snapshot_cutoff and filter cannot be configured together")
	}
	v := NormalizeMySQLSnapshotCutoff(*c.SnapshotCutoff)
	if !snapshotCutoffColumn.MatchString(v.Column) {
		return fmt.Errorf("snapshot_cutoff.column must be a single column name")
	}
	seen := make(map[string]bool)
	for _, table := range v.ArchiveTables {
		key := strings.ToLower(table)
		if !snapshotCutoffColumn.MatchString(table) || seen[key] {
			return fmt.Errorf("snapshot_cutoff.archive_tables must contain distinct table names in the source schema")
		}
		seen[key] = true
	}
	if v.QueryTimeoutSeconds < 1 || v.QueryTimeoutSeconds > 600 {
		return fmt.Errorf("snapshot_cutoff requires query_timeout_seconds in 1..600")
	}
	if len(v.ArchiveTables) == 0 {
		if v.MinMonthRows < 1 || v.MinGrowthRatio <= 1 || math.IsNaN(v.MinGrowthRatio) || math.IsInf(v.MinGrowthRatio, 0) {
			return fmt.Errorf("snapshot_cutoff requires min_month_rows > 0 and finite min_growth_ratio > 1")
		}
		if v.LookbackMonths < 1 || v.LookbackMonths > 120 {
			return fmt.Errorf("snapshot_cutoff requires lookback_months in 1..120")
		}
	}
	return nil
}
