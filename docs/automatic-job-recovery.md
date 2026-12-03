# Automatic recovery after connection failures

MySQL-to-native-Iceberg jobs running on a `streaming-worker` now keep their
RUNNING intent when a temporary connection failure stops the pipeline. The
worker retries recovery without requiring an open dashboard or a manual resume.
This applies automatically when the durable MySQL job store is used. Snapshot
workers, the combined `all` role, Doris, and other connectors retain their
existing behavior. Existing FAILED or manually stopped jobs are not adopted.

## Runtime flow

1. A typed network/DNS error, transient metadata error, or lost worker ownership
   ends the current run. The job enters `RECOVERING` instead of becoming FAILED.
   Explicitly permanent errors keep their existing failure behavior.
2. The source and sink are cancelled. Recovery waits until both goroutines and
   their connector cleanup have finished. This process excludes those jobs from
   lease acquisition while they are still draining.
3. When metadata is available, a conditional update schedules CDC recovery and
   releases the old lease. It preserves the submission, state key, configuration,
   checkpoint, and error history. Retry delays are 1, 2, 4, 8, 16, then 30 seconds.
   Metadata scheduling failures also back off instead of losing the recovery.
4. The retry count and next eligible time are durable. After a restart, workers
   claim due recoveries through the normal lease mechanism. Expired RUNNING or
   PENDING executions are also checked before restarting.
5. Before building connectors, recovery requires a snapshot with confirmed sink
   completion, a saved CDC offset, available source binlog history, and no retained
   commit intents. Intent inspection covers both the current state key and the
   public job ID, including receipts from older state keys.
6. If these checks pass, the streaming worker runs **resume mode** from the saved
   checkpoint. It does not call the resubmit/rebuild API. Ownership fencing stays
   enabled throughout the new run.

A temporary failure during admission returns to `RECOVERING`. Missing/purged
binlogs, missing checkpoints, incomplete/legacy snapshot completion, retained
commit receipts, and permanent admission errors enter `BLOCKED` with a reason.
A permanent error in a recovered run also blocks further automatic attempts.
Retained receipts are preserved for review; this feature does not reconcile or
remove them automatically.

Source history can disappear after admission. In that case, the source's resume
error stops the recovered run; it does not fall back to a fresh snapshot.

## Operator controls and ownership

Manual stop, pause, and delete take priority over recovery. Scheduling is guarded
by the same job submission, state key, prior owner, RUNNING intent, and eligible
lifecycle status. A concurrent replacement submission or another worker's lease
cannot be cleared by an old recovery callback.

Pausing a RECOVERING job records PAUSED with STOPPED intent. If a normal pause
request reaches the database just before a connection failure, the drained
recovery boundary finishes that pause instead of requeueing the job. PAUSING
rows are excluded from new claims. An orphaned PAUSING row after a worker crash
can therefore require operator attention; it will not silently restart.

Lease renewal cannot revive an already expired lease. A late worker keeps failing
its transactional write fence until it has drained and acquired a valid lease
through the scheduler. Different worker processes continue to be isolated by the
existing owner/submission fence.

The dashboard keeps RECOVERING jobs in the active list with their retry reason,
attempt, and next retry time. BLOCKED jobs appear in the archive with their reason.
Stale streaming progress cannot overwrite these lifecycle labels. Stop and pause
remain available during recovery; BLOCKED is excluded from bulk resume.

## Deployment and limits

`MySQLJobStore.Init` adds `recovery_attempts` and `recovery_next_at` to
`job_registry`. These fields store retry scheduling, not source/target data.
Deploy the updated master and workers together so API controls, UI labels, and
worker admission checks agree. This change alone does not repair Docker DNS,
remove database lock contention, or extend MySQL source binlog retention.

No job configuration migration or data snapshot is needed to enable this path.
It does not modify cutoff dates, replacement filters, Iceberg column types,
source tables, or target data as a recovery operation. Normal resumed CDC writes
continue under the submitted job configuration.

## Validation

Tests cover typed error classification, outage recovery without operator input,
pipeline drain, repeat admission failures, manual stop/pause/delete, stale
submissions and owners, checkpoint admission, and stale UI progress. The real
MySQL suite checks durable delays across store recreation, unchanged checkpoints
and configuration, expired lease rejection, pause races, and local drain
exclusions.

```sh
go test ./...
go test -race ./pkg/core ./pkg/meta ./pkg/api
node --test ui/*.test.mjs
RIVUS_RECOVERY_INTEGRATION=1 go test -tags integration ./pkg/meta \
  -run 'TestJobConnectionRecoveryRealMySQL|TestWorkerFenceRealMySQL' -count=1
```

Integration tests use the isolated fixture in `tests/recovery/compose.yml`.
`RIVUS_FENCE_TEST_DSN` can select a fresh test database instead of reusing the
fixture's default database. Never point these tests at production.

## Local verification on 3 December 2026

The full Go suite, race tests for core/meta/API, and all 19 UI tests passed.
The first dedicated real-MySQL recovery suite passed its eight scenarios.
A broader fence run against the old fixture failed with leftover runnable jobs
and timeouts. The attempted rerun in a fresh schema was interrupted when the
local VM became unresponsive under memory pressure. The final expanded SQL
suite, including the tightened scheduling-owner check and pause finalization,
still needs a clean run. CI includes that integration suite. Production has
not been changed by this implementation.
