package meta

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
)

// ExistingIcebergTarget identifies the table generation that satisfies a
// create-only operation.
type ExistingIcebergTarget struct {
	TableUUID        string
	MetadataLocation string
}

type IcebergCreateRecoveryStore interface {
	ArchiveSupersededIcebergCreate(context.Context, IcebergCommitIntent, Offset, ExistingIcebergTarget) error
}

func (i IcebergCommitIntent) IsInternalCreate() bool {
	return i.Status == IcebergCommitPrepared && i.Kind == "internal" && i.Operation == "create_table" &&
		i.OperationID != "" && i.JobID != "" && i.StateKey != "" && i.TargetNamespace != "" && i.TargetTable != "" &&
		i.BatchID == "internal:create_table:"+i.OperationID &&
		i.SourceStartFile == "" && i.SourceStartPos == 0 && i.SourceEndFile == "" && i.SourceEndPos == 0 &&
		i.SnapshotTable == "" && i.SnapshotStartOffset == 0 && i.SnapshotEndOffset == 0 &&
		i.ReplayKeys == "" && i.TargetUUID == "" && i.TrinoQueryID == ""
}

func (s *FencedOffsetStore) ArchiveSupersededIcebergCreate(ctx context.Context, intent IcebergCommitIntent, offset Offset, target ExistingIcebergTarget) error {
	if intent.JobID != s.ownership.JobID || intent.StateKey != s.ownership.StateKey {
		return ErrWorkerOwnershipLost
	}
	if !intent.IsInternalCreate() || target.TableUUID == "" || target.MetadataLocation == "" ||
		offset.BinlogFile == "" || offset.BinlogPos == 0 {
		return fmt.Errorf("incomplete Iceberg create recovery proof")
	}

	return s.write(ctx, intent.StateKey, func(store *MySQLOffsetStore) error {
		intents, err := store.listIcebergCommits(ctx, true, "state_key = ? AND operation_id = ?", intent.StateKey, intent.OperationID)
		if err != nil {
			return err
		}
		if len(intents) != 1 || intents[0] != intent {
			return fmt.Errorf("Iceberg create receipt changed during recovery")
		}
		current, err := store.GetOffset(ctx, intent.StateKey)
		if err != nil {
			return err
		}
		if current == nil || current.BinlogFile != offset.BinlogFile || current.BinlogPos != offset.BinlogPos {
			return fmt.Errorf("checkpoint changed during Iceberg create recovery")
		}
		payload, err := json.Marshal(struct {
			Disposition string
			Intent      IcebergCommitIntent
			Checkpoint  Offset
			Target      ExistingIcebergTarget
		}{"SUPERSEDED_BY_COMPATIBLE_TARGET", intent, *current, target})
		if err != nil {
			return err
		}
		if _, err := store.sqlRunner().ExecContext(ctx, `INSERT INTO job_recovery_archives
			(archive_id, job_id, submission_id, state_key, reason, payload_json, created_at)
			VALUES (?, ?, ?, ?, 'existing_target_satisfied_create', ?, UTC_TIMESTAMP(6))`,
			uuid.NewString(), intent.JobID, s.ownership.SubmissionID, intent.StateKey, string(payload)); err != nil {
			return err
		}
		return store.DeleteIcebergCommit(ctx, intent.StateKey, intent.OperationID)
	})
}
