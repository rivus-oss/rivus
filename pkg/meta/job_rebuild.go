package meta

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/gerinsp/rivus/pkg/config"
	"github.com/google/uuid"
)

type JobRebuildResult struct{ ArchiveID, SubmissionID string }

// JobRebuildCommitVerifier confirms every supplied receipt using read-only sink
// evidence. The registry still checks the exact receipts under its rebuild lock.
type JobRebuildCommitVerifier func(ctx context.Context, cfg *config.JobConfig, submissionID, stateKey string, intents []IcebergCommitIntent) error

type JobRebuildStore interface {
	RequestJobRebuild(ctx context.Context, offsets OffsetStore, jobID, submissionID, stateKey string, verify ...JobRebuildCommitVerifier) (JobRebuildResult, error)
}

type rebuildCommitVerificationRequired struct {
	config    *config.JobConfig
	rawConfig string
	intents   []IcebergCommitIntent
}

func (e *rebuildCommitVerificationRequired) Error() string {
	first := e.intents[0]
	return fmt.Sprintf("snapshot rebuild BLOCKED target=%s.%s operation=%s: commit outcome %s must be resolved before target reset", first.TargetNamespace, first.TargetTable, first.OperationID, first.Status)
}

type verifiedRebuildCommits struct {
	rawConfig string
	intents   map[string]IcebergCommitIntent
}

const jobRecoveryArchiveDDL = `CREATE TABLE IF NOT EXISTS job_recovery_archives (
	archive_id CHAR(36) NOT NULL PRIMARY KEY,
	job_id VARCHAR(255) NOT NULL,
	submission_id VARCHAR(64) NOT NULL,
	state_key VARCHAR(255) NOT NULL,
	reason VARCHAR(64) NOT NULL,
	payload_json LONGTEXT NOT NULL,
	created_at DATETIME(6) NOT NULL,
	INDEX idx_job_recovery_archive_job (job_id, created_at)
)`

// Only an explicit resubmit after a confirmed binlog purge calls this method.
// Archive, checkpoint reset, new submission fence and snapshot queueing share
// one transaction. Catalog verification runs between transactions so a slow
// catalog does not hold registry locks.
func (s *MySQLJobStore) RequestJobRebuild(ctx context.Context, offsets OffsetStore, jobID, submissionID, stateKey string, verify ...JobRebuildCommitVerifier) (JobRebuildResult, error) {
	result, err := s.requestJobRebuild(ctx, offsets, jobID, submissionID, stateKey, nil)
	var pending *rebuildCommitVerificationRequired
	if len(verify) == 0 || verify[0] == nil || !errors.As(err, &pending) {
		return result, err
	}
	proof := &verifiedRebuildCommits{rawConfig: pending.rawConfig, intents: make(map[string]IcebergCommitIntent, len(pending.intents))}
	for _, intent := range pending.intents {
		proof.intents[intent.OperationID] = intent
	}
	if err := verify[0](ctx, pending.config, submissionID, stateKey, pending.intents); err != nil {
		return result, fmt.Errorf("snapshot rebuild BLOCKED: %w", err)
	}
	return s.requestJobRebuild(ctx, offsets, jobID, submissionID, stateKey, proof)
}

func (s *MySQLJobStore) requestJobRebuild(ctx context.Context, offsets OffsetStore, jobID, submissionID, stateKey string, proof *verifiedRebuildCommits) (JobRebuildResult, error) {
	var result JobRebuildResult
	base, ok := offsets.(*MySQLOffsetStore)
	if !ok || base.target == "" || base.target != s.target {
		return result, fmt.Errorf("snapshot rebuild requires registry and checkpoints in the same MySQL database")
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	var currentSubmission, currentKey, desired, status, owner, rawConfig, role string
	err = tx.QueryRowContext(ctx, `SELECT submission_id, COALESCE(meta_key,''), desired_state, last_status, COALESCE(lease_owner,''), config_json, execution_role FROM job_registry WHERE job_id=? FOR UPDATE`, jobID).Scan(&currentSubmission, &currentKey, &desired, &status, &owner, &rawConfig, &role)
	if err != nil {
		return result, err
	}
	if currentSubmission != submissionID || currentKey != stateKey || owner != "" || role == string(JobExecutionRoleAll) || desired != string(DesiredStateStopped) || (status != "FAILED" && status != "STOPPED" && status != "PAUSED" && status != "BLOCKED") {
		return result, fmt.Errorf("snapshot rebuild BLOCKED: job changed or previous worker has not released ownership: %w", ErrWorkerOwnershipLost)
	}
	var cfg config.JobConfig
	if err := json.Unmarshal([]byte(rawConfig), &cfg); err != nil {
		return result, err
	}
	if err := config.ValidateIcebergSnapshotRebuild(&cfg); err != nil {
		return result, err
	}
	if proof != nil && proof.rawConfig != rawConfig {
		return result, fmt.Errorf("snapshot rebuild BLOCKED: saved configuration changed during commit verification")
	}
	reader := &MySQLOffsetStore{db: s.db, runner: tx}
	intents, err := reader.listIcebergCommits(ctx, true, "state_key = ? OR job_id = ?", stateKey, jobID)
	if err != nil {
		return result, err
	}
	var unverified, verified []IcebergCommitIntent
	for _, intent := range intents {
		if intent.JobID != jobID || (intent.StateKey != stateKey && intent.StateKey != jobID) {
			return result, fmt.Errorf("snapshot rebuild BLOCKED operation=%s: receipt belongs to another state key", intent.OperationID)
		}
		switch intent.Status {
		case IcebergCommitCommitted:
		case IcebergCommitPrepared:
			if proof != nil && proof.intents[intent.OperationID] == intent {
				verified = append(verified, intent)
			} else {
				unverified = append(unverified, intent)
			}
		default:
			return result, fmt.Errorf("snapshot rebuild BLOCKED operation=%s: unexpected receipt status %s", intent.OperationID, intent.Status)
		}
	}
	if len(unverified) != 0 {
		return result, &rebuildCommitVerificationRequired{config: &cfg, rawConfig: rawConfig, intents: unverified}
	}
	var catalogVerified []string
	for _, intent := range verified {
		if err := reader.MarkIcebergCommitCommitted(ctx, intent.StateKey, intent.OperationID); err != nil {
			return result, err
		}
		catalogVerified = append(catalogVerified, intent.OperationID)
	}
	type archivedState struct {
		Key      string
		Offset   *Offset
		Snapshot *SnapshotState
		Progress *SnapshotProgress
		Intents  []IcebergCommitIntent
	}
	states := []archivedState{}
	keys := []string{stateKey}
	if jobID != stateKey {
		keys = append(keys, jobID)
	}
	for _, key := range keys {
		state := archivedState{Key: key}
		if state.Offset, err = reader.GetOffset(ctx, key); err != nil {
			return result, err
		}
		if state.Snapshot, err = reader.GetSnapshotState(ctx, key); err != nil {
			return result, err
		}
		if state.Progress, err = reader.GetSnapshotProgress(ctx, key); err != nil {
			return result, err
		}
		if state.Intents, err = reader.ListIcebergCommits(ctx, key); err != nil {
			return result, err
		}
		states = append(states, state)
	}
	payload, err := json.Marshal(struct {
		Config          json.RawMessage
		States          []archivedState
		CatalogVerified []string `json:",omitempty"`
	}{json.RawMessage(rawConfig), states, catalogVerified})
	if err != nil {
		return result, err
	}
	result = JobRebuildResult{ArchiveID: uuid.NewString(), SubmissionID: uuid.NewString()}
	if _, err = tx.ExecContext(ctx, `INSERT INTO job_recovery_archives (archive_id,job_id,submission_id,state_key,reason,payload_json,created_at) VALUES (?,?,?,?, 'purged_binlog_snapshot_rebuild',?,UTC_TIMESTAMP(6))`, result.ArchiveID, jobID, submissionID, stateKey, string(payload)); err != nil {
		return JobRebuildResult{}, err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM iceberg_commit_intents WHERE state_key=? OR job_id=?`, stateKey, jobID); err != nil {
		return JobRebuildResult{}, err
	}
	for _, key := range keys {
		if err := deleteJobState(ctx, tx, key); err != nil {
			return JobRebuildResult{}, err
		}
	}
	if cfg.Metadata == nil {
		cfg.Metadata = make(map[string]string)
	}
	if config.IcebergSnapshotRebuildUsesTrino(&cfg) {
		delete(cfg.Metadata, config.IcebergRebuildFullResetKey)
		cfg.Metadata[config.IcebergRebuildScopedKey] = result.SubmissionID
		if cfg.Sink.Config["snapshot_write_mode"] != config.IcebergSnapshotArchiveCutoffWriteMode {
			cfg.Sink.Config["snapshot_write_mode"] = config.IcebergRebuildScopedNativeWriteMode
		}
		cfg.Sink.Config["snapshot_rolling_enabled"] = false
	} else {
		delete(cfg.Metadata, config.IcebergRebuildScopedKey)
		cfg.Metadata[config.IcebergRebuildFullResetKey] = result.SubmissionID
		cfg.Sink.Config["snapshot_write_mode"] = config.IcebergRebuildSnapshotWriteMode
	}
	rebuildConfig, err := json.Marshal(cfg)
	if err != nil {
		return JobRebuildResult{}, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE job_registry SET submission_id=?, config_json=?, desired_state='RUNNING', execution_role='SNAPSHOT', resume_requested=FALSE, last_status='QUEUED', lease_owner=NULL, lease_until=NULL, progress_json=NULL, updated_at=NOW() WHERE job_id=?`, result.SubmissionID, string(rebuildConfig), jobID); err != nil {
		return JobRebuildResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return JobRebuildResult{}, err
	}
	return result, nil
}
