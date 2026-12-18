package main

import (
	"encoding/json"
	"testing"

	"go.temporal.io/sdk/converter"
)

// A replay hands the stored input to the workflow as json.RawMessage: the
// default converter must send those bytes as the JSON argument itself (not as
// a byte string), so the worker decodes it into the workflow's input type.
func TestStoredInputTravelsAsTheJSONArgument(t *testing.T) {
	in := json.RawMessage(`{"UserID":"u","Kind":"demoted","Seq":5}`)
	p, err := converter.GetDefaultDataConverter().ToPayload(in)
	if err != nil {
		t.Fatal(err)
	}
	if string(p.Metadata[converter.MetadataEncoding]) != converter.MetadataEncodingJSON || string(p.Data) != string(in) {
		t.Fatalf("payload = %s %q, want json %s", p.Metadata[converter.MetadataEncoding], p.Data, in)
	}
	var out struct {
		Kind string
		Seq  int64
	}
	if err := converter.GetDefaultDataConverter().FromPayload(p, &out); err != nil || out.Kind != "demoted" || out.Seq != 5 {
		t.Fatalf("decoded %+v, %v", out, err)
	}
}

// A replay never joins an open run (it may be the parked run still closing).
func TestStartOptions_FailWhenARunIsOpen(t *testing.T) {
	o := startOptions("role-change-courses-u", "identity-flows")
	if !o.WorkflowExecutionErrorWhenAlreadyStarted || o.ID != "role-change-courses-u" || o.TaskQueue != "identity-flows" {
		t.Fatalf("options = %+v", o)
	}
}
