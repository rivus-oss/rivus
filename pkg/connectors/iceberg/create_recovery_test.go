package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	icetable "github.com/apache/iceberg-go/table"
	"github.com/gerinsp/rivus/pkg/config"
	"github.com/gerinsp/rivus/pkg/connector"
	"github.com/gerinsp/rivus/pkg/meta"
	"github.com/gerinsp/rivus/pkg/model"
)

type createRecoverySource struct {
	schema *model.TableSchema
}

func (s createRecoverySource) FetchSchema(context.Context, string, string) (*model.TableSchema, error) {
	return s.schema, nil
}

type createRecoveryStore struct {
	*automaticStore
	archived   *meta.IcebergCommitIntent
	target     meta.ExistingIcebergTarget
	archiveErr error
}

func (s *createRecoveryStore) ArchiveSupersededIcebergCreate(_ context.Context, intent meta.IcebergCommitIntent, _ meta.Offset, target meta.ExistingIcebergTarget) error {
	if s.archiveErr != nil {
		return s.archiveErr
	}
	s.archived = &intent
	s.target = target
	delete(s.intents, intent.OperationID)
	return nil
}

func TestInternalCreateRecoveryOnResume(t *testing.T) {
	for _, tc := range []struct {
		name, blocked string
		archive       bool
		marks         int
	}{
		{name: "compatible target", archive: true},
		{name: "exact marker", marks: 1},
		{name: "different marker", blocked: "metadata commit marker absent or mismatched"},
		{name: "incompatible schema", blocked: "incompatible with source column"},
		{name: "missing target", blocked: "load recovery target"},
		{name: "target changed", blocked: "target changed during create recovery"},
		{name: "binlog operation", blocked: "metadata commit marker absent or mismatched"},
		{name: "fresh snapshot", blocked: "metadata commit marker absent or mismatched"},
		{name: "snapshot in progress", blocked: "metadata commit marker absent or mismatched"},
		{name: "archive error", blocked: "archive superseded Iceberg create"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			tbl, err := recoveryCatalog(t).LoadTable(ctx, icetable.Identifier{"bronze", "orders"})
			if err != nil {
				t.Fatal(err)
			}
			intent := meta.IcebergCommitIntent{
				OperationID: "operation", JobID: "job", StateKey: "state", BatchID: "internal:create_table:operation",
				Kind: "internal", Operation: "create_table", TargetNamespace: "bronze", TargetTable: "orders",
				Status: meta.IcebergCommitPrepared,
			}
			if tc.name == "binlog operation" {
				intent.Kind, intent.SourceEndFile, intent.SourceEndPos = "cdc", "mysql-bin.000001", 42
			}
			if tc.name == "exact marker" || tc.name == "different marker" {
				marker := intent
				if tc.name == "different marker" {
					marker.BatchID = "different-batch"
				}
				txn := tbl.NewTransaction()
				if err := txn.SetProperties(icebergCommitProperties(context.WithValue(ctx, icebergIntentKey{}, marker), nil)); err != nil {
					t.Fatal(err)
				}
				tbl, err = txn.Commit(ctx)
				if err != nil {
					t.Fatal(err)
				}
			}
			offset := meta.Offset{BinlogFile: "mysql-bin.000001", BinlogPos: 40}
			store := &createRecoveryStore{automaticStore: &automaticStore{guardTestStore: newGuardTestStore()}}
			store.intents[intent.OperationID] = intent
			store.offset = &offset
			if tc.name == "snapshot in progress" {
				store.snapshotProgress = &meta.SnapshotProgress{JobID: intent.StateKey, TableName: "orders"}
			}
			if tc.name == "archive error" {
				store.archiveErr = errors.New("metadata archive unavailable")
			}

			loads := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method != http.MethodGet {
					t.Errorf("unexpected catalog mutation %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusMethodNotAllowed)
					return
				}
				switch {
				case r.URL.Path == "/v1/config":
					json.NewEncoder(w).Encode(map[string]any{"defaults": map[string]string{}, "overrides": map[string]string{}})
				case strings.HasSuffix(r.URL.Path, "/tables/orders") && tc.name != "missing target":
					loads++
					location := tbl.MetadataLocation()
					if loads > 1 && tc.name == "target changed" {
						location += ".changed"
					}
					json.NewEncoder(w).Encode(map[string]any{"metadata-location": location, "metadata": tbl.Metadata()})
				default:
					w.WriteHeader(http.StatusNotFound)
					json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"message": "table missing", "code": 404}})
				}
			}))
			defer server.Close()
			source := createRecoverySource{schema: &model.TableSchema{SchemaName: "app", TableName: "orders", Columns: []model.TableColumn{
				{Name: "id", DataType: "bigint", IsPK: true}, {Name: "status", DataType: "varchar", IsNullable: true},
			}}}
			if tc.name == "incompatible schema" {
				source.schema.Columns[0].DataType = "varchar"
			}
			mode := config.JobModeResume
			if tc.name == "fresh snapshot" {
				mode = config.JobModeInitial
			}
			rolling := false
			reg := connector.NewRegistry()
			Register(reg)
			_, err = reg.NewSink("iceberg_native", connector.JobContext{
				JobID: intent.JobID, MetaKey: intent.StateKey, MetaStore: store,
				Mode: mode, SourceType: "mysql", SourceSchema: source,
				SourceTables: []connector.TableRef{{Schema: "app", Table: "orders"}},
				Retry:        config.RetryPolicy{MaxAttempts: 1},
			}, config.IcebergConfig{RestURI: server.URL, Warehouse: "fixture", DefaultNamespace: "bronze", SnapshotRollingEnabled: &rolling})
			if tc.blocked != "" {
				if err == nil || !strings.Contains(err.Error(), tc.blocked) || store.intents[intent.OperationID] != intent {
					t.Fatalf("want block with original receipt, got %v, intents=%+v", err, store.intents)
				}
			} else if err != nil || len(store.intents) != 0 {
				t.Fatalf("want successful startup and cleared receipt, got %v, intents=%+v", err, store.intents)
			}
			if (store.archived != nil) != tc.archive || store.marks != tc.marks || store.saveCount != 0 || *store.offset != offset {
				t.Fatalf("archives=%+v marks=%d checkpoint=%+v saves=%d", store.archived, store.marks, store.offset, store.saveCount)
			}
			if tc.archive && (*store.archived != intent || store.target.TableUUID != tbl.Metadata().TableUUID().String() ||
				store.target.MetadataLocation != tbl.MetadataLocation()) {
				t.Fatalf("incorrect archived intent or target: %+v %+v", store.archived, store.target)
			}
		})
	}
}
