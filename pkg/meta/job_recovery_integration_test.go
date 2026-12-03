//go:build integration

package meta

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func recoveryRegistryFixture(t *testing.T) (*MySQLJobStore, *FencedOffsetStore, string) {
	t.Helper()
	db, offsets, fenced, key := realFenceFixture(t)
	if err := offsets.SaveOffset(context.Background(), key, Offset{BinlogFile: "mysql-bin.000042", BinlogPos: 100}); err != nil {
		t.Fatal(err)
	}
	reg, err := NewMySQLJobStore(fenceIntegrationDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reg.Close() })
	if _, err := db.Exec("UPDATE job_registry SET lease_until=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE job_id=?", key); err != nil {
		t.Fatal(err)
	}
	return reg, fenced, key
}

func recoveryRecord(t *testing.T, reg *MySQLJobStore, id string) PersistedJob {
	t.Helper()
	records, err := reg.LoadJobs(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range records {
		if r.ID == id {
			return r
		}
	}
	t.Fatal("missing job")
	return PersistedJob{}
}

func TestJobConnectionRecoveryRealMySQLDurableDelayAndCheckpoint(t *testing.T) {
	reg, offsets, key := recoveryRegistryFixture(t)
	ctx := context.Background()
	before := recoveryRecord(t, reg, key)
	off, err := offsets.GetOffset(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	before.ProgressJSON = []byte(`{"phase":"recovering","summary":"Waiting to resume CDC"}`)
	ok, err := reg.ScheduleJobRecovery(ctx, before, "fence-owner", time.Hour)
	if err != nil || !ok {
		t.Fatalf("schedule %v %v", ok, err)
	}
	// Replaying the original scheduling callback cannot extend the delay.
	if again, e := reg.ScheduleJobRecovery(ctx, before, "fence-owner", time.Hour); e != nil || again {
		t.Fatalf("stale callback rescheduled: %v %v", again, e)
	}
	// A new store models a process restart; no in-memory timer is needed.
	replacement, err := NewMySQLJobStore(fenceIntegrationDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	after := recoveryRecord(t, replacement, key)
	if after.LastStatus != "RECOVERING" || after.DesiredState != DesiredStateRunning || after.RecoveryAttempts != 1 || !after.ResumeRequested || after.LeaseOwner != "" || !after.RecoveryNextAt.After(time.Now()) {
		t.Fatalf("bad durable recovery: %#v", after)
	}
	if after.SubmissionID != before.SubmissionID || after.MetaKey != before.MetaKey || !reflect.DeepEqual(after.Config, before.Config) {
		t.Fatal("changed identity/config")
	}
	nextOff, err := offsets.GetOffset(ctx, key)
	if err != nil || !reflect.DeepEqual(off, nextOff) {
		t.Fatal("changed checkpoint")
	}
	claimed, err := replacement.ClaimJobs(ctx, JobExecutionRoleStreaming, "next-worker", 100, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range claimed {
		if r.ID == key {
			t.Fatal("ignored durable retry delay")
		}
	}
	if _, err := replacement.db.Exec("UPDATE job_registry SET recovery_next_at=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE job_id=?", key); err != nil {
		t.Fatal(err)
	}
	claimed, err = replacement.ClaimJobs(ctx, JobExecutionRoleStreaming, "next-worker", 100, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, r := range claimed {
		if r.ID == key {
			found = true
			if !r.ResumeRequested || r.LastStatus != "RECOVERING" {
				t.Fatal("lost CDC resume marker")
			}
		}
	}
	if !found {
		t.Fatal("did not claim after retry delay")
	}
	// An old worker cannot schedule again after takeover.
	ok, err = reg.ScheduleJobRecovery(ctx, before, "fence-owner", time.Second)
	if err != nil || ok {
		t.Fatalf("stale owner scheduled: %v %v", ok, err)
	}
}

func TestJobConnectionRecoveryRealMySQLOperatorIntentWins(t *testing.T) {
	for _, action := range []string{"stop", "pause", "delete", "stale submission", "pausing write"} {
		t.Run(action, func(t *testing.T) {
			reg, _, key := recoveryRegistryFixture(t)
			ctx := context.Background()
			before := recoveryRecord(t, reg, key)
			before.ProgressJSON = []byte(`{"phase":"recovering"}`)
			if action == "pause" {
				if ok, err := reg.ScheduleJobRecovery(ctx, before, "fence-owner", time.Second); err != nil || !ok {
					t.Fatal(err)
				}
			}
			switch action {
			case "stop":
				if _, err := reg.RequestJobStop(ctx, key); err != nil {
					t.Fatal(err)
				}
			case "pause":
				if ok, err := reg.RequestJobPause(ctx, key); err != nil || !ok {
					t.Fatalf("pause %v %v", ok, err)
				}
			case "delete":
				if err := reg.DeleteJob(ctx, key); err != nil {
					t.Fatal(err)
				}
			case "stale submission":
				before.SubmissionID = "obsolete"
			case "pausing write":
				if _, err := reg.db.Exec("UPDATE job_registry SET last_status='PAUSING',lease_until=UTC_TIMESTAMP(6)+INTERVAL 30 SECOND WHERE job_id=?", key); err != nil {
					t.Fatal(err)
				}
				late := before
				late.LastStatus = "RECOVERING"
				if ok, err := reg.SaveClaimedJob(ctx, late, "fence-owner"); err != nil || ok {
					t.Fatalf("late recovery overwrote pause: %v %v", ok, err)
				}
			}
			ok, err := reg.ScheduleJobRecovery(ctx, before, "fence-owner", time.Second)
			if err != nil || ok {
				t.Fatalf("recovery beat %s: %v %v", action, ok, err)
			}
			if action == "pause" {
				r := recoveryRecord(t, reg, key)
				if r.LastStatus != "PAUSED" || r.DesiredState != DesiredStateStopped {
					t.Fatal("pause did not disable recovery")
				}
			}
		})
	}
}

func TestJobConnectionRecoveryRealMySQLExpiredLeaseAndLocalDrain(t *testing.T) {
	reg, _, key := recoveryRegistryFixture(t)
	ctx := context.Background()
	before := recoveryRecord(t, reg, key)
	renewed, err := reg.RenewJobLease(ctx, key, before.SubmissionID, "fence-owner", time.Minute)
	if err != nil || renewed {
		t.Fatalf("revived expired ownership: %v %v", renewed, err)
	}
	records, err := reg.ClaimJobsExcluding(ctx, JobExecutionRoleStreaming, "fence-owner", 100, time.Minute, []string{key})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range records {
		if r.ID == key {
			t.Fatal("reclaimed locally draining pipeline")
		}
	}
	records, err = reg.ClaimJobsExcluding(ctx, JobExecutionRoleStreaming, "fence-owner", 100, time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, r := range records {
		if r.ID == key {
			found = true
		}
	}
	if !found {
		t.Fatal("did not claim drained job")
	}
	records, err = reg.ClaimJobs(ctx, JobExecutionRoleStreaming, "fence-owner", 100, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range records {
		if r.ID == key {
			b, _ := json.Marshal(r.ID)
			t.Fatalf("returned an already-owned job: %s", b)
		}
	}
}
