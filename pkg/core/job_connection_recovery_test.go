package core

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gerinsp/rivus/pkg/config"
	"github.com/gerinsp/rivus/pkg/connector"
	"github.com/gerinsp/rivus/pkg/meta"
	"github.com/gerinsp/rivus/pkg/model"
	"github.com/gerinsp/rivus/pkg/util"
)

type connectionRecoveryTestStore struct {
	*memoryJobStore
	unavailable atomic.Bool
	scheduled   atomic.Int32
}

func (s *connectionRecoveryTestStore) ScheduleJobRecovery(_ context.Context, j meta.PersistedJob, owner string, delay time.Duration) (bool, error) {
	if s.unavailable.Load() {
		return false, &net.DNSError{Err: "timeout", IsTimeout: true}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.jobs[j.ID]
	if !ok || r.SubmissionID != j.SubmissionID || r.MetaKey != j.MetaKey || r.DesiredState != meta.DesiredStateRunning || (r.LeaseOwner != owner) || (r.LastStatus != "RUNNING" && r.LastStatus != "PENDING" && r.LastStatus != "RECOVERING") {
		return false, nil
	}
	r.LastStatus = "RECOVERING"
	r.LeaseOwner = ""
	r.LeaseUntil = time.Time{}
	r.RecoveryAttempts++
	r.RecoveryNextAt = time.Now().Add(delay)
	r.ResumeRequested = true
	r.ProgressJSON = j.ProgressJSON
	s.jobs[j.ID] = r
	s.scheduled.Add(1)
	return true, nil
}
func (s *connectionRecoveryTestStore) FenceWorkerOffsets(base meta.OffsetStore, _ meta.WorkerOwnership) (meta.OffsetStore, error) {
	return &coreOwnedOffsetStore{OffsetStore: base}, nil
}

func recoveryTestManager(t *testing.T) (*JobManager, *Job, *connectionRecoveryTestStore) {
	t.Helper()
	store := &connectionRecoveryTestStore{memoryJobStore: newMemoryJobStore()}
	cfg := newTestJobConfig(t.Name())
	cfg.Source.Type = "mysql"
	cfg.Sink.Type = "iceberg_native"
	cfg.Mode = config.JobModeInitial
	m := NewJobManager(connector.NewRegistry(), WithJobStore(store), WithWorkerRole(WorkerRoleStreaming), WithWorkerID("owner"))
	j := m.newManagedJob(cfg)
	j.metaKey = "saved-checkpoint"
	j.status = JobStatusRunning
	m.jobs[cfg.ID] = j
	m.workerLeases[cfg.ID] = j.SubmissionID()
	m.executionRoles[cfg.ID] = meta.JobExecutionRoleStreaming
	store.jobs[cfg.ID] = meta.PersistedJob{ID: cfg.ID, SubmissionID: j.SubmissionID(), MetaKey: j.MetaKey(), Config: cfg, DesiredState: meta.DesiredStateRunning, ExecutionRole: meta.JobExecutionRoleStreaming, LastStatus: "RUNNING", LeaseOwner: "owner", LeaseUntil: time.Now().Add(time.Minute)}
	return m, j, store
}

func TestConnectionRecoveryClassifiesTemporaryFailures(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"DNS", &net.DNSError{Err: "timeout", IsTimeout: true}, true}, {"deadline", context.DeadlineExceeded, true},
		{"ownership", meta.ErrWorkerOwnershipLost, true}, {"operator cancel", context.Canceled, false},
		{"schema", errors.New("cannot promote int to string"), false}, {"permanent", util.Permanent(context.DeadlineExceeded), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := connectionRecoveryError(tc.err); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestConnectionRecoveryWaitsForDrainAndMetadataThenKeepsIdentity(t *testing.T) {
	m, j, s := recoveryTestManager(t)
	done := make(chan struct{})
	j.setRunDone(done)
	j.failRun("sink", &net.DNSError{Err: "timeout", IsTimeout: true})
	if j.GetStatus() != JobStatusRecovering {
		t.Fatal(j.GetStatus())
	}
	r, _ := s.Get(j.Config.ID)
	if r.DesiredState != meta.DesiredStateRunning {
		t.Fatal("lost running intent")
	}
	m.reconcileConnectionRecoveries(context.Background())
	if s.scheduled.Load() != 0 {
		t.Fatal("requeued before drain")
	}
	close(done)
	s.unavailable.Store(true)
	m.reconcileConnectionRecoveries(context.Background())
	if s.scheduled.Load() != 0 {
		t.Fatal("scheduled during outage")
	}
	s.unavailable.Store(false)
	m.mu.Lock()
	m.jobRecoveries[j.Config.ID].next = time.Time{}
	m.mu.Unlock()
	m.reconcileConnectionRecoveries(context.Background())
	r, _ = s.Get(j.Config.ID)
	if s.scheduled.Load() != 1 || r.LastStatus != "RECOVERING" || !r.ResumeRequested || r.SubmissionID != j.SubmissionID() || r.MetaKey != "saved-checkpoint" || r.LeaseOwner != "" || !r.RecoveryNextAt.After(time.Now()) {
		t.Fatalf("bad recovery: %#v", r)
	}
}

func TestConnectionRecoveryOperatorStopAndDeleteWin(t *testing.T) {
	for _, action := range []string{"stop", "pause", "delete", "takeover", "submission"} {
		t.Run(action, func(t *testing.T) {
			m, j, s := recoveryTestManager(t)
			j.failRun("sink", context.DeadlineExceeded)
			s.mu.Lock()
			r := s.jobs[j.Config.ID]
			switch action {
			case "stop":
				r.DesiredState = meta.DesiredStateStopped
				r.LastStatus = "STOPPED"
			case "pause":
				r.LastStatus = "PAUSING"
			case "delete":
				delete(s.jobs, j.Config.ID)
			case "takeover":
				r.LeaseOwner = "other"
			case "submission":
				r.SubmissionID = "replacement"
			}
			if action != "delete" {
				s.jobs[j.Config.ID] = r
			}
			s.mu.Unlock()
			m.reconcileConnectionRecoveries(context.Background())
			if s.scheduled.Load() != 0 {
				t.Fatal("operator/stale ownership fence bypassed")
			}
		})
	}
}

func TestConnectionRecoveryOnlyResumesCDCAfterValidation(t *testing.T) {
	for _, blocked := range []bool{false, true} {
		t.Run(map[bool]string{false: "available", true: "purged"}[blocked], func(t *testing.T) {
			m, j, s := recoveryTestManager(t)
			var constructions atomic.Int32
			m.recoveryCheck = func(context.Context, *Job) error {
				if blocked {
					return &recoveryBlockedError{"checkpoint binlog is purged"}
				}
				return nil
			}
			modes := make(chan config.JobMode, 1)
			m.reg.RegisterSource("mysql", func(c connector.JobContext, _ any) (connector.Source, error) {
				constructions.Add(1)
				modes <- c.Mode
				return sourceFunc(func(ctx context.Context, _ chan<- model.Event) error { <-ctx.Done(); return ctx.Err() }), nil
			})
			m.reg.RegisterSink("iceberg_native", func(connector.JobContext, any) (connector.Sink, error) {
				constructions.Add(1)
				return sinkFunc(func(ctx context.Context, _ <-chan model.Event) error { <-ctx.Done(); return ctx.Err() }), nil
			})
			r, _ := s.Get(j.Config.ID)
			r.LastStatus = "RECOVERING"
			r.RecoveryAttempts = 1
			r.ResumeRequested = true
			s.jobs[r.ID] = r
			err := m.startClaimedWorkerJob(r)
			if blocked {
				if err == nil || constructions.Load() != 0 || j.GetStatus() != JobStatusBlocked {
					t.Fatalf("unsafe construction: %v, %d, %s", err, constructions.Load(), j.GetStatus())
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			select {
			case mode := <-modes:
				if mode != config.JobModeResume {
					t.Fatalf("started %s instead of CDC resume", mode)
				}
			case <-time.After(time.Second):
				t.Fatal("no resume")
			}
			j.Stop()
			if !j.waitRunDone(time.Second) {
				t.Fatal("pipeline did not drain")
			}
		})
	}
}

func TestConnectionRecoveryTransientValidationFailureIsScheduledAgain(t *testing.T) {
	m, j, s := recoveryTestManager(t)
	m.recoveryCheck = func(context.Context, *Job) error { return context.DeadlineExceeded }
	r, _ := s.Get(j.Config.ID)
	r.LastStatus = "RECOVERING"
	r.RecoveryAttempts = 1
	s.jobs[r.ID] = r
	if err := m.startClaimedWorkerJob(r); err == nil {
		t.Fatal("expected outage")
	}
	if j.GetStatus() != JobStatusRecovering {
		t.Fatal(j.GetStatus())
	}
	m.reconcileConnectionRecoveries(context.Background())
	if s.scheduled.Load() != 1 {
		t.Fatal("retry lost because status was already RECOVERING")
	}
}

func TestConnectionRecoveryLateFailureCannotOverrideManualStop(t *testing.T) {
	_, j, _ := recoveryTestManager(t)
	j.requestStop()
	j.failRun("sink", context.DeadlineExceeded)
	if j.GetStatus() != JobStatusStopped {
		t.Fatal(j.GetStatus())
	}
}

type recoveryValidationStore struct {
	meta.OffsetStore
	snapshot         *meta.SnapshotState
	offset           *meta.Offset
	intents          []meta.IcebergCommitIntent
	err              error
	crossStateIntent bool
}

func (s *recoveryValidationStore) GetSnapshotState(context.Context, string) (*meta.SnapshotState, error) {
	return s.snapshot, s.err
}
func (s *recoveryValidationStore) GetOffset(context.Context, string) (*meta.Offset, error) {
	return s.offset, s.err
}
func (s *recoveryValidationStore) ListIcebergCommits(context.Context, string) ([]meta.IcebergCommitIntent, error) {
	return s.intents, s.err
}
func (s *recoveryValidationStore) BeginIcebergCommit(context.Context, meta.IcebergCommitIntent) error {
	panic("unexpected write")
}
func (s *recoveryValidationStore) MarkIcebergCommitCommitted(context.Context, string, string) error {
	panic("unexpected write")
}
func (s *recoveryValidationStore) DeleteIcebergCommit(context.Context, string, string) error {
	panic("unexpected delete")
}
func (s *recoveryValidationStore) CheckJobStateCleanup(context.Context, string) error {
	if s.crossStateIntent {
		return meta.ErrJobStateCleanupBlocked
	}
	return nil
}

func TestConnectionRecoveryCheckpointAdmission(t *testing.T) {
	for _, name := range []string{"available", "incomplete snapshot", "legacy completion", "no offset", "prepared intent", "committed intent", "another state key", "purged", "missing", "no_binlogs", "unknown", "metadata timeout", "source timeout"} {
		t.Run(name, func(t *testing.T) {
			s := &recoveryValidationStore{snapshot: &meta.SnapshotState{Done: true, CompletionVersion: 1}, offset: &meta.Offset{BinlogFile: "mysql-bin.000042", BinlogPos: 100}}
			status := "available"
			var sourceErr error
			switch name {
			case "incomplete snapshot":
				s.snapshot.Done = false
			case "legacy completion":
				s.snapshot.CompletionVersion = 0
			case "no offset":
				s.offset = nil
			case "prepared intent":
				s.intents = []meta.IcebergCommitIntent{{Status: meta.IcebergCommitPrepared}}
			case "committed intent":
				s.intents = []meta.IcebergCommitIntent{{Status: meta.IcebergCommitCommitted}}
			case "another state key":
				s.crossStateIntent = true
			case "purged", "missing", "no_binlogs", "unknown":
				status = name
			case "metadata timeout":
				s.err = context.DeadlineExceeded
			case "source timeout":
				sourceErr = &net.DNSError{Err: "timeout", IsTimeout: true}
			}
			err := validateConnectionRecoveryCheckpoint(context.Background(), s, "job", "state", func(context.Context) (string, error) { return status, sourceErr })
			if name == "available" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil {
				t.Fatal("unsafe checkpoint admitted")
			}
			var blocked *recoveryBlockedError
			if name == "metadata timeout" || name == "source timeout" {
				if errors.As(err, &blocked) || !connectionRecoveryError(err) {
					t.Fatal("temporary outage should be retried")
				}
			} else if !errors.As(err, &blocked) {
				t.Fatalf("expected blocked, got %v", err)
			}
		})
	}
}

func (s *connectionRecoveryTestStore) ClaimJobsExcluding(_ context.Context, role meta.JobExecutionRole, owner string, limit int, lease time.Duration, excluded []string) ([]meta.PersistedJob, error) {
	if s.unavailable.Load() {
		return nil, &net.DNSError{Err: "timeout", IsTimeout: true}
	}
	skip := map[string]bool{}
	for _, id := range excluded {
		skip[id] = true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	var out []meta.PersistedJob
	for id, r := range s.jobs {
		if skip[id] || r.ExecutionRole != role || r.DesiredState != meta.DesiredStateRunning || r.LeaseUntil.After(now) || r.RecoveryNextAt.After(now) {
			continue
		}
		r.LeaseOwner = owner
		r.LeaseUntil = now.Add(lease)
		s.jobs[id] = r
		out = append(out, r)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}
func (s *connectionRecoveryTestStore) SaveClaimedJob(ctx context.Context, j meta.PersistedJob, owner string) (bool, error) {
	if s.unavailable.Load() {
		return false, &net.DNSError{Err: "timeout", IsTimeout: true}
	}
	old, _ := s.Get(j.ID)
	ok, err := s.memoryJobStore.SaveClaimedJob(ctx, j, owner)
	if ok {
		s.mu.Lock()
		r := s.jobs[j.ID]
		r.RecoveryAttempts = old.RecoveryAttempts
		r.RecoveryNextAt = old.RecoveryNextAt
		s.jobs[j.ID] = r
		s.mu.Unlock()
	}
	return ok, err
}

func TestConnectionRecoveryWorkerLoopResumesAfterOutageWithoutOperator(t *testing.T) {
	m, j, s := recoveryTestManager(t)
	m.workerPollInterval = 20 * time.Millisecond
	m.recoveryCheck = func(context.Context, *Job) error { return nil }
	fault := make(chan struct{})
	sourceStarted := make(chan struct{})
	drain := make(chan struct{})
	allowDrain := make(chan struct{})
	modes := make(chan config.JobMode, 4)
	var sources, sinks atomic.Int32
	m.reg.RegisterSource("mysql", func(c connector.JobContext, _ any) (connector.Source, error) {
		n := sources.Add(1)
		modes <- c.Mode
		return sourceFunc(func(ctx context.Context, _ chan<- model.Event) error {
			if n == 1 {
				close(sourceStarted)
			}
			<-ctx.Done()
			if n == 1 {
				close(drain)
				<-allowDrain
			}
			return ctx.Err()
		}), nil
	})
	m.reg.RegisterSink("iceberg_native", func(connector.JobContext, any) (connector.Sink, error) {
		n := sinks.Add(1)
		return sinkFunc(func(ctx context.Context, _ <-chan model.Event) error {
			if n == 1 {
				<-fault
				return &net.DNSError{Err: "timeout", IsTimeout: true}
			}
			<-ctx.Done()
			return ctx.Err()
		}), nil
	})
	r, _ := s.Get(j.Config.ID)
	if err := m.startClaimedWorkerJob(r); err != nil {
		t.Fatal(err)
	}
	<-modes
	select {
	case <-sourceStarted:
	case <-time.After(time.Second):
		close(allowDrain)
		t.Fatal("source did not start")
	}
	ctx, cancel := context.WithCancel(context.Background())
	workerDone := make(chan error, 1)
	go func() { workerDone <- m.RunWorker(ctx) }()
	t.Cleanup(func() {
		cancel()
		j.requestStop()
		select {
		case <-workerDone:
		case <-time.After(time.Second):
			t.Error("worker failed to exit")
		}
	})
	s.unavailable.Store(true)
	close(fault)
	select {
	case <-drain:
	case <-time.After(time.Second):
		close(allowDrain)
		t.Fatal("pipeline did not stop after failure")
	}
	if j.GetStatus() != JobStatusRecovering {
		close(allowDrain)
		t.Fatal(j.GetStatus())
	}
	time.Sleep(60 * time.Millisecond)
	if sources.Load() != 1 {
		close(allowDrain)
		t.Fatal("new pipeline overlapped old drain")
	}
	close(allowDrain)
	s.unavailable.Store(false)
	select {
	case mode := <-modes:
		if mode != config.JobModeResume {
			t.Fatalf("automatic recovery started %s", mode)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("connection recovered but job required manual resume")
	}
	waitForCondition(t, "automatic CDC restart", func() bool { return j.GetStatus() == JobStatusRunning })
	if sources.Load() != 2 || sinks.Load() != 2 {
		t.Fatal("unexpected extra pipeline")
	}
	after, _ := s.Get(j.Config.ID)
	if after.SubmissionID != r.SubmissionID || after.MetaKey != r.MetaKey || after.ExecutionRole != meta.JobExecutionRoleStreaming {
		t.Fatal("recovery changed identity or execution role")
	}
	if err := m.RequestCancel(j.Config.ID); err != nil {
		t.Fatal(err)
	}
	if !j.waitRunDone(time.Second) {
		t.Fatal("resumed pipeline did not stop")
	}
}

func TestConnectionRecoveryManualPauseAndStopRemainStoppedAfterOutage(t *testing.T) {
	for _, action := range []string{"pause", "cancel"} {
		t.Run(action, func(t *testing.T) {
			m, j, s := recoveryTestManager(t)
			j.failRun("sink", context.DeadlineExceeded)
			// Even if the lease has expired, an operator command must update durable
			// intent; an ordinary fenced worker status callback cannot do that.
			s.mu.Lock()
			r := s.jobs[j.Config.ID]
			r.LeaseUntil = time.Now().Add(-time.Second)
			s.jobs[j.Config.ID] = r
			s.mu.Unlock()
			var err error
			if action == "pause" {
				err = m.RequestPause(j.Config.ID)
			} else {
				err = m.RequestCancel(j.Config.ID)
			}
			if err != nil {
				t.Fatal(err)
			}
			m.reconcileConnectionRecoveries(context.Background())
			r, _ = s.Get(j.Config.ID)
			if r.DesiredState != meta.DesiredStateStopped || s.scheduled.Load() != 0 {
				t.Fatal("manual intent lost")
			}
			if action == "pause" && r.LastStatus != "PAUSED" {
				t.Fatal(r.LastStatus)
			}
			j.failRun("late sink failure", context.DeadlineExceeded)
			if j.GetStatus() == JobStatusRecovering {
				t.Fatal("late failure overrode operator intent")
			}
		})
	}
}

func TestConnectionRecoveryIgnoresLateStreamingProgress(t *testing.T) {
	_, j, _ := recoveryTestManager(t)
	j.failRun("sink", context.DeadlineExceeded)
	j.updateProgress(connector.ProgressInfo{Phase: "streaming", Summary: "CDC streaming", Detail: "old run"})
	p := j.Progress()
	if p.Phase != "recovering" || p.Detail != "context deadline exceeded" {
		t.Fatalf("stale progress: %#v", p)
	}
}
