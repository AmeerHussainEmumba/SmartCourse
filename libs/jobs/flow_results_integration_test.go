//go:build integration

package jobs_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/jobs"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

// PruneFlowResults deletes the stored results of activities older than the
// retention and keeps the recent ones: a result is only needed while Temporal can
// still retry the activity that wrote it.
func TestPruneFlowResults_DeletesOldRowsAndKeepsRecentOnes(t *testing.T) {
	env := testenv.Setup(t)
	db := env.ServiceDB(t, "course")

	old, recent := uuid.NewString(), uuid.NewString()
	if err := db.Exec(`INSERT INTO flow_results (key, result, created_at) VALUES (?, '{}', now() - interval '10 days'), (?, '{}', now() - interval '1 hour')`, old, recent).Error; err != nil {
		t.Fatal(err)
	}
	job, err := jobs.PruneFlowResults(db, 7*24*time.Hour, "* * * * *")
	if err != nil {
		t.Fatal(err)
	}
	if err := job.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := db.Raw(`SELECT count(*) FROM flow_results WHERE key = ?`, old).Row().Scan(&n); err != nil || n != 0 {
		t.Fatalf("old row still there: n=%d err=%v", n, err)
	}
	if err := db.Raw(`SELECT count(*) FROM flow_results WHERE key = ?`, recent).Row().Scan(&n); err != nil || n != 1 {
		t.Fatalf("recent row was pruned: n=%d err=%v", n, err)
	}
}
