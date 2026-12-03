package meta

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// JobRecoveryStore schedules a drained run without changing its checkpoint,
// submission, configuration, or operator intent. Implementations must fence
// both stale workers and a concurrent operator stop/pause/delete.
type JobRecoveryStore interface {
	ScheduleJobRecovery(context.Context, PersistedJob, string, time.Duration) (bool, error)
}

// ExcludingJobWorkerStore prevents this process from reacquiring its own expired
// lease while the old pipeline is still draining. A different owner remains
// protected by the transactional checkpoint ownership fence.
type ExcludingJobWorkerStore interface {
	ClaimJobsExcluding(context.Context, JobExecutionRole, string, int, time.Duration, []string) ([]PersistedJob, error)
}

func (s *MySQLJobStore) ScheduleJobRecovery(ctx context.Context, job PersistedJob, owner string, delay time.Duration) (bool, error) {
	if job.ID == "" || job.SubmissionID == "" || owner == "" {
		return false, fmt.Errorf("incomplete job recovery identity")
	}
	errorsJSON, err := json.Marshal(job.Errors)
	if err != nil {
		return false, err
	}
	status, desired := "RECOVERING", DesiredStateRunning
	// No lease-expiry predicate: an outage can outlive the lease. The original
	// owner/submission and RUNNING intent must still match, even after expiry.
	result, err := s.db.ExecContext(ctx, `UPDATE job_registry
 SET last_status=?, desired_state=?, resume_requested=TRUE,
     recovery_attempts=recovery_attempts+1,
     recovery_next_at=TIMESTAMPADD(MICROSECOND, ?, UTC_TIMESTAMP(6)),
     progress_json=?, errors_json=?, lease_owner=NULL, lease_until=NULL, updated_at=NOW()
 WHERE job_id=? AND submission_id=? AND meta_key=? AND desired_state='RUNNING'
   AND execution_role='STREAMING'
   AND last_status IN ('CREATED','QUEUED','PENDING','RUNNING','RECOVERING')
   AND lease_owner=?`,
		status, string(desired), delay.Microseconds(), string(job.ProgressJSON), string(errorsJSON), job.ID, job.SubmissionID, job.MetaKey, owner)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	if err == nil && n == 0 {
		// A pause may arrive before the failing worker observes it. This
		// boundary is called only after drain, so finish that operator pause
		// instead of leaving a runnable PAUSING row behind.
		_, err = s.db.ExecContext(ctx, `UPDATE job_registry
 SET last_status='PAUSED',desired_state='STOPPED',lease_owner=NULL,lease_until=NULL,updated_at=NOW()
 WHERE job_id=? AND submission_id=? AND meta_key=? AND desired_state='RUNNING' AND last_status='PAUSING'
 AND lease_owner=?`, job.ID, job.SubmissionID, job.MetaKey, owner)
	}
	return n > 0, err
}
