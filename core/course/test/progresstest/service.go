package progresstest

import (
	"sync"

	progressrepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/progress"
	progresssvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/progress"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/test/flowtest"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/eventflow/eventflowtest"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func Code(err error) string {
	if ae, ok := apperrors.As(err); ok {
		return ae.Code
	}
	return ""
}

// runners holds the in-process flow runner of each database connection, so a
// test can read back the events its flows produced.
var Runners sync.Map

// newSvc is a progress service whose workflow runs in process over env.DB.
func NewSvc(env *testenv.Env) *progresssvc.Service {
	r, _ := Runners.LoadOrStore(env.DB, flowtest.Runner(env.DB))
	return progresssvc.NewService(progressrepo.NewRepository(env.DB)).WithRunner(r.(*eventflowtest.Inline))
}
