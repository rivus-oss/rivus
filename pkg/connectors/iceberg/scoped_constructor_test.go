package iceberg

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gerinsp/rivus/pkg/config"
	"github.com/gerinsp/rivus/pkg/connector"
	"github.com/gerinsp/rivus/pkg/meta"
)

func TestScopedRebuildFactoryBindsSubmissionBeforeReconciliation(t *testing.T) {
	store := &trinoGuardStore{automaticStore: &automaticStore{guardTestStore: newGuardTestStore()}}
	seed := automaticSink(t, recoveryCatalog(t), store.automaticStore)
	tbl := seed.states["app.orders"].table
	query := `DELETE FROM "fixture"."bronze"."orders"`
	intent := meta.IcebergCommitIntent{OperationID: "constructor-op", JobID: "constructor-job", StateKey: "constructor-key", BatchID: "rebuild:current:app.orders:reset", Kind: "rebuild", Status: meta.IcebergCommitPrepared, Operation: "trino-reset", SourceTable: "app.orders", TargetNamespace: "bronze", TargetTable: "orders", TargetUUID: tbl.Metadata().TableUUID().String(), TrinoQueryID: "accepted", ReplayKeys: trinoStatementDigest(query)}
	store.intents[intent.OperationID] = intent
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != "GET" {
			t.Errorf("unexpected mutation %s %s", r.Method, r.URL.Path)
			w.WriteHeader(405)
			return
		}
		switch {
		case r.URL.Path == "/v1/config":
			json.NewEncoder(w).Encode(map[string]any{"defaults": map[string]string{}, "overrides": map[string]string{}})
		case strings.HasSuffix(r.URL.Path, "/tables/orders"):
			json.NewEncoder(w).Encode(map[string]any{"metadata-location": tbl.MetadataLocation(), "metadata": tbl.Metadata()})
		case r.URL.Path == "/v1/query/accepted":
			json.NewEncoder(w).Encode(map[string]string{"queryId": "accepted", "state": "FINISHED", "query": trinoOperationComment(intent.OperationID) + query})
		default:
			t.Errorf("unexpected read %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	rolling := false
	for _, mode := range []string{config.IcebergRebuildScopedWriteMode, config.IcebergRebuildScopedNativeWriteMode} {
		store.intents[intent.OperationID] = intent
		cfg := config.IcebergConfig{RestURI: server.URL, Warehouse: "fixture", SnapshotWriteMode: mode, SnapshotRollingEnabled: &rolling, TrinoDelete: config.IcebergTrinoDeleteConfig{URI: server.URL, Catalog: "fixture", User: "fixture"}, Overrides: map[string]config.IcebergTarget{"app.orders": {Namespace: "bronze", Table: "orders"}}}
		reg := connector.NewRegistry()
		Register(reg)
		sink, err := reg.NewSink("iceberg_native", connector.JobContext{JobID: intent.JobID, MetaKey: intent.StateKey, SubmissionID: "current", Metadata: map[string]string{config.IcebergRebuildScopedKey: "current"}, MetaStore: store, Retry: config.RetryPolicy{MaxAttempts: 1}}, cfg)
		if err != nil {
			t.Fatalf("actual factory failed startup reconciliation: %v", err)
		}
		if sink.(*Sink).scopedRebuildToken != "current" || store.intents[intent.OperationID].Status != meta.IcebergCommitCommitted {
			t.Fatal("factory did not recover accepted query with bound submission")
		}
		if sink.(*Sink).scopedNativeWrites != (mode == config.IcebergRebuildScopedNativeWriteMode) {
			t.Fatal("factory did not bind native protocol")
		}
	}
}

func TestRebuildCommitVerifierRequiresExactCatalogEvidence(t *testing.T) {
	for _, matches := range []bool{true, false} {
		name := "mismatched marker"
		if matches {
			name = "confirmed write"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			tbl, _ := newEqualityDeltaTestTable(t)
			intent := meta.IcebergCommitIntent{
				JobID: "job", StateKey: "key", OperationID: "operation", Kind: "internal", Operation: "create_table",
				Status: meta.IcebergCommitPrepared, TargetNamespace: "bronze", TargetTable: "orders",
			}
			catalogIntent := intent
			if !matches {
				catalogIntent.BatchID = "another operation payload"
			}
			tx := tbl.NewTransaction()
			if err := tx.SetProperties(icebergCommitProperties(context.WithValue(ctx, icebergIntentKey{}, catalogIntent), nil)); err != nil {
				t.Fatal(err)
			}
			tbl, err := tx.Commit(ctx)
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method != http.MethodGet {
					t.Errorf("verification sent a mutation: %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusMethodNotAllowed)
					return
				}
				switch r.URL.Path {
				case "/v1/config":
					_, _ = w.Write([]byte(`{"defaults":{},"overrides":{}}`))
				case "/v1/namespaces/bronze/tables/orders":
					_ = json.NewEncoder(w).Encode(map[string]any{"metadata-location": tbl.MetadataLocation(), "metadata": tbl.Metadata()})
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			reg := connector.NewRegistry()
			Register(reg)
			cfg := &config.JobConfig{ID: intent.JobID, Sink: &config.ConnectorSpec{Type: "iceberg_native", Config: map[string]any{"rest_uri": server.URL, "warehouse": "fixture"}}}
			err = reg.RebuildCommitVerifier("iceberg_native")(ctx, cfg, "submission", intent.StateKey, []meta.IcebergCommitIntent{intent})
			if matches && err != nil {
				t.Fatalf("catalog commit was not confirmed: %v", err)
			}
			if !matches && (err == nil || !strings.Contains(err.Error(), "target=bronze.orders operation=operation") || !strings.Contains(err.Error(), "marker absent or mismatched")) {
				t.Fatalf("mismatched commit evidence: %v", err)
			}
		})
	}
}
