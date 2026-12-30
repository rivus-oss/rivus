//go:build integration

package meta

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestArchiveSupersededIcebergCreateRealMySQL(t *testing.T) {
	db, store, fenced, key := realFenceFixture(t)
	ctx := context.Background()
	op := uuid.NewString()
	intent := IcebergCommitIntent{
		OperationID: op, JobID: key, StateKey: key, BatchID: "internal:create_table:" + op,
		Kind: "internal", Operation: "create_table", TargetNamespace: "bronze", TargetTable: "orders",
		Status: IcebergCommitPrepared,
	}
	if err := fenced.BeginIcebergCommit(ctx, intent); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		store.DeleteIcebergCommit(ctx, key, op)
		db.ExecContext(ctx, "DELETE FROM job_recovery_archives WHERE job_id=?", key)
	})
	offset, err := store.GetOffset(ctx, key)
	if err != nil || offset == nil {
		t.Fatalf("read fixture offset: %v %v", offset, err)
	}
	target := ExistingIcebergTarget{TableUUID: uuid.NewString(), MetadataLocation: "s3://fixture/orders/metadata/v1.json"}
	trigger := key + "_archive"
	if _, err := db.ExecContext(ctx, "CREATE TRIGGER "+trigger+" BEFORE INSERT ON job_recovery_archives FOR EACH ROW BEGIN IF NEW.job_id='"+key+"' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='fixture archive failed'; END IF; END"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.ExecContext(ctx, "DROP TRIGGER IF EXISTS "+trigger) })
	if err := fenced.ArchiveSupersededIcebergCreate(ctx, intent, *offset, target); err == nil || !strings.Contains(err.Error(), "fixture archive failed") {
		t.Fatalf("want injected archive failure, got %v", err)
	}
	retained, err := store.GetIcebergCommit(ctx, key, op)
	if err != nil || retained == nil || *retained != intent {
		t.Fatalf("archive failure lost or changed receipt: %+v %v", retained, err)
	}
	if _, err := db.ExecContext(ctx, "DROP TRIGGER "+trigger); err != nil {
		t.Fatal(err)
	}

	if err := fenced.ArchiveSupersededIcebergCreate(ctx, intent, *offset, target); err != nil {
		t.Fatal(err)
	}
	var payload string
	if err := db.QueryRowContext(ctx, `SELECT payload_json FROM job_recovery_archives
		WHERE job_id=? AND submission_id=? AND state_key=? AND reason='existing_target_satisfied_create'`,
		key, fenced.ownership.SubmissionID, key).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{op, IcebergCommitPrepared, "SUPERSEDED_BY_COMPATIBLE_TARGET", target.TableUUID, target.MetadataLocation, offset.BinlogFile} {
		if !strings.Contains(payload, want) {
			t.Fatalf("archive missing %q: %s", want, payload)
		}
	}
	if retained, err := store.GetIcebergCommit(ctx, key, op); err != nil || retained != nil {
		t.Fatalf("successful archive left active receipt: %+v %v", retained, err)
	}
	current, err := store.GetOffset(ctx, key)
	if err != nil || current == nil || *current != *offset {
		t.Fatalf("archive changed checkpoint: before=%+v after=%+v err=%v", offset, current, err)
	}
}
