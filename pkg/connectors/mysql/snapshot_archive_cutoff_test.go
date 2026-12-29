package mysql

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/gerinsp/rivus/pkg/config"
)

func TestArchiveCutoffAllowsCurrentMonthAndFullSnapshotInSameJob(t *testing.T) {
	source, jctx, _, state := cutoffFixture(t)
	state.reference = "2026-12-07"
	state.archives = map[string]archiveCutoffFixture{
		"orders_backup":   {populated: true, lastDate: "2026-11-30"},
		"orders_old":      {populated: true, lastDate: "2026-07-22"},
		"packages_backup": {},
	}
	source.cfg.TableConfigs = map[string]config.MySQLTableConfig{
		"app.orders":   {SnapshotCutoff: &config.MySQLSnapshotCutoffConfig{Column: "CreatedAt", ArchiveTables: []string{"orders_backup", "orders_old"}}},
		"app.packages": {SnapshotCutoff: &config.MySQLSnapshotCutoffConfig{Column: "CreatedAt", ArchiveTables: []string{"packages_backup"}}},
	}
	original := source.cfg
	sink := jctx.SinkConfig.(config.IcebergConfig)
	sink.SnapshotWriteMode = config.IcebergSnapshotArchiveCutoffWriteMode
	sink.SnapshotTruncateTables = []string{"app.orders", "app.packages"}
	jctx.SinkConfig = sink
	resolved, err := source.resolveSnapshotCutoffs(context.Background(), jctx)
	if err != nil {
		t.Fatal(err)
	}
	result := resolved.(config.IcebergConfig)
	if !result.SnapshotCutoffResolved || len(result.SnapshotReplaceFilters) != 1 {
		t.Fatalf("expected one scoped replacement: %+v", result.SnapshotReplaceFilters)
	}
	filter := result.SnapshotReplaceFilters["app.orders"]
	if filter.Value != "2026-12-01" || config.ValidateIcebergRebuildFilter(source.snapshotFilterForTable("app", "orders"), &filter) != nil {
		t.Fatalf("wrong shared archive boundary: %+v", filter)
	}
	packages, _ := source.tableConfigForTable("app", "packages")
	if packages.SnapshotCutoff != nil || packages.Filter != "" {
		t.Fatalf("empty backup must produce an unfiltered full snapshot: %+v", packages)
	}
	source.cfg = original
	before := state.queries
	again, err := source.resolveSnapshotCutoffs(context.Background(), jctx)
	if err != nil || state.queries != before || !reflect.DeepEqual(again, resolved) {
		t.Fatalf("expected saved archive scopes on restart, got %v", err)
	}
}

func TestArchiveCutoffProtectsFutureDatesWithoutFilteringLiveRows(t *testing.T) {
	source, jctx, store, state := cutoffFixture(t)
	state.reference = "2026-12-29"
	state.archives = map[string]archiveCutoffFixture{
		"orders_backup": {populated: true, lastDate: "2026-11-30", protectedDates: []string{"2049-12-03"}},
		"orders_old":    {populated: true, lastDate: "2026-12-15", protectedDates: []string{"2049-12-03", "2026-12-29"}},
	}
	source.cfg.Tables = []string{"app.orders"}
	source.cfg.TableConfigs = map[string]config.MySQLTableConfig{
		"app.orders": {SnapshotCutoff: &config.MySQLSnapshotCutoffConfig{Column: "CreatedAt", ArchiveTables: []string{"orders_backup", "orders_old"}}},
	}
	original := source.cfg
	sink := jctx.SinkConfig.(config.IcebergConfig)
	sink.SnapshotWriteMode = config.IcebergSnapshotArchiveCutoffWriteMode
	sink.SnapshotTruncateTables = []string{"app.orders"}
	jctx.SinkConfig = sink
	if _, err := source.resolveSnapshotCutoffs(context.Background(), jctx); err == nil || len(store.plans) != 0 {
		t.Fatal("an append-only snapshot must not retain rows that can collide with live keys")
	}
	jctx.Metadata = map[string]string{config.IcebergRebuildScopedKey: jctx.SubmissionID}
	resolved, err := source.resolveSnapshotCutoffs(context.Background(), jctx)
	if err != nil {
		t.Fatal(err)
	}
	result := resolved.(config.IcebergConfig)
	filter, protected := result.SnapshotReplaceFilters["app.orders"], result.SnapshotArchiveProtectedDates["app.orders"]
	if filter.Value != "2026-12-16" || !reflect.DeepEqual(protected, []string{"2026-12-29", "2049-12-03"}) {
		t.Fatalf("unexpected archive cutoff %s or protected dates %v", filter.Value, protected)
	}
	if got := source.snapshotFilterForTable("app", "orders"); got != "`CreatedAt` >= '2026-12-16'" {
		t.Fatalf("live rows dated on protected days must still be copied: %s", got)
	}
	source.cfg = original
	before := state.queries
	again, err := source.resolveSnapshotCutoffs(context.Background(), jctx)
	if err != nil || before != state.queries || !reflect.DeepEqual(again, resolved) {
		t.Fatalf("saved protected dates were not reused: %v", err)
	}
	for key, payload := range store.plans {
		var plan snapshotCutoffPlan
		if err := json.Unmarshal([]byte(payload), &plan); err != nil {
			t.Fatal(err)
		}
		if plan.Version != archiveProtectionPlanVersion {
			t.Fatalf("older workers could read protected plan version %d", plan.Version)
		}
		plan.Version = 2
		encoded, err := json.Marshal(plan)
		if err != nil {
			t.Fatal(err)
		}
		store.plans[key] = string(encoded)
	}
	source.cfg = original
	if _, err := source.resolveSnapshotCutoffs(context.Background(), jctx); err == nil {
		t.Fatal("archive protection dates must not be accepted in a legacy plan")
	}
}

func TestArchiveCutoffRejectsUnsafeRecoveryScopes(t *testing.T) {
	for _, test := range []struct {
		name       string
		mode       string
		truncate   bool
		archive    string
		archiveDay string
	}{
		{"legacy mode", config.IcebergSnapshotAutoCutoffWriteMode, true, "orders_backup", "2026-11-30"},
		{"no full reset coverage", config.IcebergSnapshotArchiveCutoffWriteMode, false, "orders_backup", "2026-11-30"},
		{"missing backup", config.IcebergSnapshotArchiveCutoffWriteMode, true, "unknown_backup", "2026-11-30"},
		{"no valid historical archive date", config.IcebergSnapshotArchiveCutoffWriteMode, true, "orders_backup", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			source, jctx, store, state := cutoffFixture(t)
			state.reference = "2026-12-07"
			archive := archiveCutoffFixture{populated: true, lastDate: test.archiveDay}
			if test.archiveDay == "" {
				archive.lastDate = nil
				archive.protectedDates = []string{"2030-01-01"}
			}
			state.archives = map[string]archiveCutoffFixture{"orders_backup": archive}
			source.cfg.Tables = []string{"app.orders"}
			source.cfg.TableConfigs = map[string]config.MySQLTableConfig{
				"app.orders": {SnapshotCutoff: &config.MySQLSnapshotCutoffConfig{Column: "CreatedAt", ArchiveTables: []string{test.archive}}},
			}
			sink := jctx.SinkConfig.(config.IcebergConfig)
			sink.SnapshotWriteMode = test.mode
			if test.truncate {
				sink.SnapshotTruncateTables = []string{"app.orders"}
			}
			jctx.SinkConfig = sink
			jctx.Metadata = map[string]string{config.IcebergRebuildScopedKey: jctx.SubmissionID}
			if _, err := source.resolveSnapshotCutoffs(context.Background(), jctx); err == nil || len(store.plans) != 0 {
				t.Fatalf("unsafe replacement was admitted: err=%v plans=%v", err, store.plans)
			}
		})
	}
}
