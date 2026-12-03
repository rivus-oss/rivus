package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/gerinsp/rivus/pkg/config"
	"github.com/gerinsp/rivus/pkg/connector"
	"github.com/gerinsp/rivus/pkg/meta"
	"github.com/gerinsp/rivus/pkg/util"
)

const (
	JobStatusRecovering JobStatus = "RECOVERING"
	JobStatusBlocked    JobStatus = "BLOCKED"
)

type pendingJobRecovery struct {
	job      *Job
	next     time.Time
	attempts int
}
type recoveryBlockedError struct{ reason string }

func (e *recoveryBlockedError) Error() string { return e.reason }

func connectionRecoveryError(err error) bool {
	return errors.Is(err, meta.ErrWorkerOwnershipLost) || (!util.IsPermanent(err) && meta.IsTransientMetadataError(err))
}

func (m *JobManager) connectionRecoveryEnabled(cfg *config.JobConfig) bool {
	_, capable := m.jobStore.(meta.JobRecoveryStore)
	return capable && m.workerRole == WorkerRoleStreaming && cfg != nil && cfg.Source != nil &&
		strings.EqualFold(cfg.Source.Type, "mysql") && cfg.Sink != nil && strings.EqualFold(cfg.Sink.Type, "iceberg_native")
}

// failRun records the typed failure before deciding whether the run can be
// recovered. Operator cancellation wins over a late source/sink failure.
func (j *Job) failRun(component string, err error) {
	j.addError(component, err)
	j.mu.Lock()
	enabled, stopped, paused, recoveringRun := j.connectionRecovery, j.stopRequested, j.pauseRequested, j.recoveryAttempts > 0
	if stopped || paused {
		j.mu.Unlock()
		return
	}
	status := JobStatusFailed
	if enabled && connectionRecoveryError(err) {
		status = JobStatusRecovering
	} else if enabled && recoveringRun {
		status = JobStatusBlocked
	}
	previous, listener, id, changed := j.setStatusLocked(status)
	j.mu.Unlock()
	if changed {
		j.notifyStatusTransition(id, previous, status, listener)
	}
}

func recoveryBackoff(attempt int) time.Duration {
	return min(30*time.Second, time.Second*time.Duration(1<<min(max(attempt, 0), 5)))
}

func (m *JobManager) queueConnectionRecovery(job *Job) {
	m.mu.Lock()
	if m.jobRecoveries == nil {
		m.jobRecoveries = make(map[string]*pendingJobRecovery)
	}
	if m.jobRecoveries[job.Config.ID] == nil {
		job.mu.RLock()
		attempts := job.recoveryAttempts
		job.mu.RUnlock()
		m.jobRecoveries[job.Config.ID] = &pendingJobRecovery{job: job, attempts: attempts}
	}
	m.mu.Unlock()
}

// Run on the worker's reconciliation loop, separately from lease renewal.
// Nothing is requeued before this process's old run (including connector Close)
// finishes. A failed metadata write is retried without changing RUNNING intent.
func (m *JobManager) reconcileConnectionRecoveries(ctx context.Context) {
	store, ok := m.jobStore.(meta.JobRecoveryStore)
	if !ok {
		return
	}
	m.mu.RLock()
	var pending []*pendingJobRecovery
	for _, p := range m.jobRecoveries {
		pending = append(pending, p)
	}
	shuttingDown := m.shuttingDown
	m.mu.RUnlock()
	if shuttingDown {
		return
	}
	for _, p := range pending {
		job := p.job
		if job.GetStatus() != JobStatusRecovering || job.isPersistenceDeleted() {
			m.forgetConnectionRecovery(job)
			continue
		}
		if job.runActive() || time.Now().Before(p.next) {
			continue
		}
		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		reason := "Waiting to resume CDC from the saved checkpoint"
		if last := job.GetLastError(); last != nil {
			reason = last.Message
		}
		progress, _ := json.Marshal(&JobProgress{Phase: "recovering", Summary: "Waiting to resume CDC", Detail: reason, RecoveryStatus: "RECOVERING", RecoveryAttempts: p.attempts + 1, RecoveryLastError: reason, RecoveryNextAttemptAt: time.Now().Add(recoveryBackoff(p.attempts)).UTC().Format(time.RFC3339)})
		record := meta.PersistedJob{ID: job.Config.ID, SubmissionID: job.SubmissionID(), MetaKey: job.MetaKey(), ProgressJSON: progress}
		for _, e := range job.GetErrors() {
			record.Errors = append(record.Errors, meta.PersistedJobError{Component: e.Component, Message: e.Message, Time: e.Time})
		}
		saved, err := store.ScheduleJobRecovery(attemptCtx, record, m.workerID, recoveryBackoff(p.attempts))
		cancel()
		if err != nil {
			p.attempts++
			p.next = time.Now().Add(recoveryBackoff(p.attempts))
			log.Printf("[job-manager] recovery scheduling deferred job=%s: %v", job.Config.ID, err)
			continue
		}
		// False means operator stop/pause/delete or another worker won the race.
		m.forgetConnectionRecovery(job)
		m.releaseWorkerLease(job.Config.ID, job.SubmissionID())
		if saved {
			log.Printf("[job-manager] automatic recovery scheduled job=%s", job.Config.ID)
		}
	}
}

func (m *JobManager) forgetConnectionRecovery(job *Job) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if p := m.jobRecoveries[job.Config.ID]; p != nil && p.job == job {
		delete(m.jobRecoveries, job.Config.ID)
	}
}

// Before connector construction, allow CDC-only resume from a confirmed durable
// snapshot. Retained intents require review; never erase them or start a rebuild.
func (m *JobManager) checkConnectionRecovery(ctx context.Context, job *Job) error {
	if m.recoveryCheck != nil {
		return m.recoveryCheck(ctx, job)
	}
	store, key, err := job.checkpointReader()
	if err != nil {
		return err
	}
	return validateConnectionRecoveryCheckpoint(ctx, store, job.Config.ID, key, job.durableCheckpointBinlogStatus)
}

func validateConnectionRecoveryCheckpoint(ctx context.Context, store meta.OffsetStore, jobID, key string, binlogStatus func(context.Context) (string, error)) error {
	if store == nil {
		return &recoveryBlockedError{"Recovery blocked: metadata checkpoint store is unavailable"}
	}
	st, err := store.GetSnapshotState(ctx, key)
	if err != nil {
		return err
	}
	if st == nil || !st.CompletionConfirmed() {
		return &recoveryBlockedError{"Recovery blocked: snapshot completion is not confirmed; no automatic snapshot will be started"}
	}
	off, err := store.GetOffset(ctx, key)
	if err != nil {
		return err
	}
	if off == nil || off.BinlogFile == "" || off.BinlogPos == 0 {
		return &recoveryBlockedError{"Recovery blocked: saved CDC checkpoint is missing"}
	}
	intents, ok := store.(meta.IcebergCommitIntentStore)
	if !ok {
		return &recoveryBlockedError{"Recovery blocked: commit intent inspection is unavailable"}
	}
	pending, err := intents.ListIcebergCommits(ctx, key)
	if err != nil {
		return err
	}
	if len(pending) > 0 {
		return &recoveryBlockedError{fmt.Sprintf("Recovery blocked: %d retained commit intent(s) require review", len(pending))}
	}
	// Check the public job ID too: a retained receipt may belong to a previous
	// state key for this job. This is a read-only admission check.
	checker, ok := store.(meta.JobStateCleanupChecker)
	if !ok {
		return &recoveryBlockedError{"Recovery blocked: cross-checkpoint commit inspection is unavailable"}
	}
	if err := checker.CheckJobStateCleanup(ctx, jobID); err != nil {
		if errors.Is(err, meta.ErrJobStateCleanupBlocked) {
			return &recoveryBlockedError{"Recovery blocked: retained commit intents require review"}
		}
		return err
	}
	status, err := binlogStatus(ctx)
	if err != nil {
		return err
	}
	if status != "available" {
		return &recoveryBlockedError{fmt.Sprintf("Recovery blocked: checkpoint binlog is %s; no automatic snapshot will be started", status)}
	}
	return nil
}

func (m *JobManager) prepareConnectionRecovery(job *Job) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := m.checkConnectionRecovery(ctx, job)
	if err == nil {
		return nil
	}
	var blocked *recoveryBlockedError
	if errors.As(err, &blocked) || !connectionRecoveryError(err) {
		job.addError("automatic recovery", err)
		job.updateProgress(connector.ProgressInfo{Phase: "blocked", Summary: "Automatic recovery blocked", Detail: err.Error()})
		job.setStatus(JobStatusBlocked)
	} else {
		job.failRun("automatic recovery", err)
		m.queueConnectionRecovery(job)
	}
	return err
}
