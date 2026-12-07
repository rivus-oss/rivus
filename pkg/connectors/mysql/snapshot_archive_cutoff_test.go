package mysql

import (
	"context"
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
		{"future archive dates", config.IcebergSnapshotArchiveCutoffWriteMode, true, "orders_backup", "2030-01-01"},
	} {
		t.Run(test.name, func(t *testing.T) {
			source, jctx, store, state := cutoffFixture(t)
			state.reference = "2026-12-07"
			state.archives = map[string]archiveCutoffFixture{"orders_backup": {populated: true, lastDate: test.archiveDay}}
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
			if _, err := source.resolveSnapshotCutoffs(context.Background(), jctx); err == nil || len(store.plans) != 0 {
				t.Fatalf("unsafe replacement was admitted: err=%v plans=%v", err, store.plans)
			}
		})
	}
}
