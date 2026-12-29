package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/gerinsp/rivus/pkg/config"
	"github.com/gerinsp/rivus/pkg/connector"
)

const cutoffDateFormat = "2006-01-02"

func archiveCutoffDate(latest string, today time.Time) (string, error) {
	archived, err := time.Parse(cutoffDateFormat, latest)
	if err != nil || archived.Year() < 1 {
		return "", fmt.Errorf("archive has no usable dated row missing from the live table")
	}
	cutoff := archived.AddDate(0, 0, 1)
	if cutoff.After(today) {
		return "", fmt.Errorf("archive boundary %s is after the current MySQL date", cutoff.Format(cutoffDateFormat))
	}
	return cutoff.Format(cutoffDateFormat), nil
}

func (s *Source) inspectArchiveCutoff(ctx context.Context, table connector.TableRef, cfg config.MySQLSnapshotCutoffConfig, today time.Time) (snapshotCutoffResult, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Duration(cfg.QueryTimeoutSeconds)*time.Second)
	defer cancel()

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return snapshotCutoffResult{}, err
	}
	defer tx.Rollback()

	result := snapshotCutoffResult{Column: cfg.Column, FullSnapshot: true}
	archives := make([]string, 0, len(cfg.ArchiveTables))
	for _, name := range cfg.ArchiveTables {
		if strings.EqualFold(name, table.Table) {
			return result, fmt.Errorf("live table cannot also be an archive")
		}
		var populated bool
		query := "SELECT EXISTS(SELECT 1 FROM " + qualifiedCutoffTable(table.Schema, name) + ")"
		if err := tx.QueryRowContext(ctx, query).Scan(&populated); err != nil {
			return result, fmt.Errorf("inspect archive table %s: %w", name, err)
		}
		if populated {
			archives = append(archives, name)
		}
	}
	if len(archives) == 0 {
		return result, tx.Commit()
	}

	if err := validateArchiveDateColumn(ctx, tx, table.Schema, table.Table, cfg.Column); err != nil {
		return result, err
	}
	columns, err := archiveCutoffPrimaryKey(ctx, tx, table)
	if err != nil {
		return result, err
	}
	column := "`" + escapeMySQLIdentifier(cfg.Column) + "`"
	matches := make([]string, 0, len(columns)+1)
	for _, key := range columns {
		name := "`" + escapeMySQLIdentifier(key) + "`"
		matches = append(matches, "live."+name+" = archived."+name)
	}
	// A copy is safe to replace only when the same live key is included by the
	// same date predicate. A rescheduled booking may have a different date.
	matches = append(matches, "live."+column+" = archived."+column)

	live := qualifiedCutoffTable(table.Schema, table.Table)
	var latest string
	protectedDates := make(map[string]struct{})
	reference := today.Format(cutoffDateFormat)
	for _, name := range archives {
		if err := validateArchiveDateColumn(ctx, tx, table.Schema, name, cfg.Column); err != nil {
			return result, err
		}
		archive := qualifiedCutoffTable(table.Schema, name)
		archiveOnly := fmt.Sprintf("NOT EXISTS (SELECT 1 FROM %s live WHERE %s)", live, strings.Join(matches, " AND "))
		query := fmt.Sprintf("SELECT /*+ MAX_EXECUTION_TIME(%d) */ DATE_FORMAT(MAX(archived.%s), '%%Y-%%m-%%d') FROM %s archived WHERE archived.%s < ? AND %s",
			cfg.QueryTimeoutSeconds*1000, column, archive, column, archiveOnly)
		var day sql.NullString
		if err := tx.QueryRowContext(ctx, query, reference).Scan(&day); err != nil {
			return result, fmt.Errorf("read archive boundary from %s: %w", name, err)
		}
		if day.Valid && day.String > latest {
			latest = day.String
		}
		// Same-day and future rows cannot anchor a cutoff on or before today.
		// Keep their dates out of the bulk reset if an archive-only copy exists.
		query = fmt.Sprintf("SELECT /*+ MAX_EXECUTION_TIME(%d) */ DISTINCT DATE_FORMAT(archived.%s, '%%Y-%%m-%%d') FROM %s archived WHERE archived.%s >= ? AND %s",
			cfg.QueryTimeoutSeconds*1000, column, archive, column, archiveOnly)
		if err := collectArchiveProtectedDates(ctx, tx, protectedDates, query, reference); err != nil {
			return result, fmt.Errorf("read protected archive dates from %s: %w", name, err)
		}
	}
	value, err := archiveCutoffDate(latest, today)
	if err != nil {
		return result, err
	}
	count := fmt.Sprintf("SELECT /*+ MAX_EXECUTION_TIME(%d) */ COUNT(*) FROM %s WHERE %s < ? OR %s IS NULL",
		cfg.QueryTimeoutSeconds*1000, live, column, column)
	if err := tx.QueryRowContext(ctx, count, value).Scan(&result.ExcludedRows); err != nil {
		return result, err
	}
	result.FullSnapshot = false
	result.ArchiveLastDate = latest
	result.Value = value
	for date := range protectedDates {
		result.ArchiveProtectedDates = append(result.ArchiveProtectedDates, date)
	}
	sort.Strings(result.ArchiveProtectedDates)
	return result, tx.Commit()
}

func collectArchiveProtectedDates(ctx context.Context, tx *sql.Tx, dates map[string]struct{}, query, reference string) error {
	rows, err := tx.QueryContext(ctx, query, reference)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var date string
		if err := rows.Scan(&date); err != nil {
			return err
		}
		dates[date] = struct{}{}
	}
	return rows.Err()
}

func validArchiveProtectedDates(dates []string, reference time.Time) bool {
	var previous string
	for _, date := range dates {
		parsed, err := time.Parse(cutoffDateFormat, date)
		if err != nil || parsed.Before(reference) || date <= previous {
			return false
		}
		previous = date
	}
	return true
}

func qualifiedCutoffTable(schema, table string) string {
	return "`" + escapeMySQLIdentifier(schema) + "`.`" + escapeMySQLIdentifier(table) + "`"
}

func validateArchiveDateColumn(ctx context.Context, tx *sql.Tx, schema, table, column string) error {
	var dataType string
	if err := tx.QueryRowContext(ctx, `SELECT DATA_TYPE FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?`, schema, table, column).Scan(&dataType); err != nil {
		return fmt.Errorf("inspect archive cutoff column %s.%s: %w", table, column, err)
	}
	switch strings.ToLower(dataType) {
	case "date", "datetime", "timestamp":
		return nil
	default:
		return fmt.Errorf("archive cutoff column %s.%s must be DATE, DATETIME or TIMESTAMP", table, column)
	}
}

func archiveCutoffPrimaryKey(ctx context.Context, tx *sql.Tx, table connector.TableRef) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE
		WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND CONSTRAINT_NAME = 'PRIMARY' ORDER BY ORDINAL_POSITION`,
		table.Schema, table.Table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var columns []string
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			return nil, err
		}
		columns = append(columns, column)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(columns) == 0 {
		return nil, fmt.Errorf("archive cutoff requires a primary key on the live table")
	}
	return columns, nil
}
