package eventflow

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/mocks"
)

// What this file checks: the status read decodes the run's memo with the
// converter the client wrote it with. With a payload codec on (libs/temporal) the
// memo is ciphertext; a runner that decodes it with the default converter must say
// so, not report an empty memo (which the enrollment status read took for "another
// student's run" and answered 404).

// flipCodec is a stand-in for the real codec: it changes every payload's bytes and
// marks it, so a reader without it cannot decode.
type flipCodec struct{}

func (flipCodec) Encode(ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
	out := make([]*commonpb.Payload, len(ps))
	for i, p := range ps {
		d := append([]byte(nil), p.Data...)
		for j := range d {
			d[j] ^= 0x5a
		}
		md := map[string][]byte{"encoding": []byte("binary/test-flipped")}
		out[i] = &commonpb.Payload{Metadata: md, Data: d}
	}
	return out, nil
}

func (flipCodec) Decode(ps []*commonpb.Payload) ([]*commonpb.Payload, error) {
	out := make([]*commonpb.Payload, len(ps))
	for i, p := range ps {
		if string(p.Metadata["encoding"]) != "binary/test-flipped" {
			out[i] = p
			continue
		}
		d := append([]byte(nil), p.Data...)
		for j := range d {
			d[j] ^= 0x5a
		}
		out[i] = &commonpb.Payload{Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: d}
	}
	return out, nil
}

func describing(t *testing.T, conv converter.DataConverter, memo map[string]string) *mocks.Client {
	t.Helper()
	fields := map[string]*commonpb.Payload{}
	for k, v := range memo {
		p, err := conv.ToPayload(v)
		require.NoError(t, err)
		fields[k] = p
	}
	c := mocks.NewClient(t)
	c.On("DescribeWorkflowExecution", mock.Anything, "enroll-1", "").Return(&workflowservice.DescribeWorkflowExecutionResponse{
		WorkflowExecutionInfo: &workflowpb.WorkflowExecutionInfo{
			Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
			Memo:   &commonpb.Memo{Fields: fields},
		},
	}, nil)
	var _ client.Client = c
	return c
}

func TestLookup_ReadsAnEncryptedMemoWithTheClientsConverter(t *testing.T) {
	conv := converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), flipCodec{})
	r := TemporalRunner{Client: describing(t, conv, map[string]string{"student_id": "s-1"}), Converter: conv}

	st, err := r.Lookup(context.Background(), "enroll-1")

	require.NoError(t, err)
	require.Equal(t, FlowRunning, st.State)
	require.Equal(t, "s-1", st.Memo["student_id"])
}

func TestLookup_AnEncryptedMemoWithoutTheCodecsConverterIsAnErrorNotAnEmptyMemo(t *testing.T) {
	conv := converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), flipCodec{})
	r := TemporalRunner{Client: describing(t, conv, map[string]string{"student_id": "s-1"})} // Converter unset

	st, err := r.Lookup(context.Background(), "enroll-1")

	require.Error(t, err, "an unreadable memo must not look like a run owned by nobody")
	require.Contains(t, err.Error(), "Converter")
	require.Empty(t, st.Memo)
}

func TestLookup_APlainMemoStillReadsWithTheDefaultConverter(t *testing.T) {
	r := TemporalRunner{Client: describing(t, converter.GetDefaultDataConverter(), map[string]string{"student_id": "s-1"})}

	st, err := r.Lookup(context.Background(), "enroll-1")

	require.NoError(t, err)
	require.Equal(t, "s-1", st.Memo["student_id"])
}
