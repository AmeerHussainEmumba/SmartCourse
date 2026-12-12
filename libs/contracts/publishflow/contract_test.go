package publishflow_test

import (
	"encoding/json"
	"reflect"
	"slices"
	"testing"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/contracts/publishflow"
)

// The names are wire format (workflow history, queue routing): pin them.
func TestContractValues(t *testing.T) {
	if publishflow.WorkflowName != "PublishCourseWorkflow" {
		t.Errorf("WorkflowName = %q", publishflow.WorkflowName)
	}
	if publishflow.TaskQueue != "publish-flows" {
		t.Errorf("TaskQueue = %q", publishflow.TaskQueue)
	}
	if publishflow.FailureType != "PublishFailure" {
		t.Errorf("FailureType = %q", publishflow.FailureType)
	}
	want := []string{"ValidateMetadata", "VerifyAssets", "ComputeMetadata", "BuildOutline", "IndexSearch", "WarmCache", "PromoteAndPublish", "MarkPublishFailed", "CleanupFailedPublish"}
	if got := publishflow.ActivityNames(); !slices.Equal(got, want) {
		t.Errorf("ActivityNames = %v, want %v", got, want)
	}
}

// An input written while the starter still sent an ActivityQueue field (a
// workflow already running) must still decode: the field is gone, and an
// unknown JSON field is ignored.
func TestWorkflowInputJSONCompatibility(t *testing.T) {
	id := uuid.New()
	old := `{"CourseID":"` + id.String() + `","VersionID":"` + id.String() + `","OldVersionID":null,"Title":"T","ActivityQueue":"course-activities"}`
	var in publishflow.PublishWorkflowInput
	if err := json.Unmarshal([]byte(old), &in); err != nil {
		t.Fatal(err)
	}
	if in.CourseID != id || in.Title != "T" {
		t.Fatalf("decoded %+v", in)
	}
}

func TestOutlineRoundTrip(t *testing.T) {
	cat := "dev"
	o := publishflow.PublishOutline{CourseID: uuid.New(), VersionID: uuid.New(), VersionNumber: 2, Slug: "s", Title: "T",
		Category: &cat, Tags: []string{"a"}, EnrollmentCount: 3, DetailJSON: []byte(`{"x":1}`)}
	b, err := json.Marshal(o)
	if err != nil {
		t.Fatal(err)
	}
	var got publishflow.PublishOutline
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(o, got) {
		t.Fatalf("round trip changed the outline:\n%+v\n%+v", o, got)
	}
}
