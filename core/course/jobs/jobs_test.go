package jobs

import (
	"context"
	"errors"
	"testing"

	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
)

type fakeRepairer struct {
	res coursesvc.RepairResult
	err error
}

func (f fakeRepairer) RepairDerivedData(context.Context) (coursesvc.RepairResult, error) {
	return f.res, f.err
}

// The repair job passes the service's error through (so Asynq retries the tick)
// and treats a run skipped for the advisory lock as success.
func TestRepairDerivedData_JobResults(t *testing.T) {
	boom := errors.New("redis down")
	for name, tc := range map[string]struct {
		f       fakeRepairer
		wantErr error
	}{
		"nothing to repair": {fakeRepairer{}, nil},
		"repaired":          {fakeRepairer{res: coursesvc.RepairResult{IndexRewritten: 1, CacheEvicted: 2}}, nil},
		"skipped":           {fakeRepairer{res: coursesvc.RepairResult{Skipped: true}}, nil},
		"failed":            {fakeRepairer{res: coursesvc.RepairResult{Errors: 1}, err: boom}, boom},
	} {
		t.Run(name, func(t *testing.T) {
			j := repairDerivedData(tc.f, "*/15 * * * *")
			if j.Name != TypeRepairDerived {
				t.Fatalf("name = %q", j.Name)
			}
			if err := j.Run(context.Background()); !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

// fakeTemporal answers only CheckHealth; any other call panics on the nil
// embedded client, which would mean the check does more than it should.
