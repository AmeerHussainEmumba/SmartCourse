package temporal

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	sdktemporal "go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"

	temporalclient "go.temporal.io/sdk/client"
)

func key(t *testing.T) []byte {
	t.Helper()
	k := make([]byte, KeySize)
	_, err := rand.Read(k)
	require.NoError(t, err)
	return k
}

func codecWith(t *testing.T, id string, k []byte, prev map[string][]byte) *Codec {
	t.Helper()
	c, err := NewCodec(id, k, prev)
	require.NoError(t, err)
	return c
}

func plain(s string) *commonpb.Payload {
	return &commonpb.Payload{Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte(s)}
}

// Every payload, whatever it holds, comes back byte for byte (data and metadata).
func TestCodec_RoundTrip(t *testing.T) {
	c := codecWith(t, "k1", key(t), nil)
	in := []*commonpb.Payload{
		plain(`{"email":"a@example.test"}`),
		plain(""),
		{Metadata: map[string][]byte{"encoding": []byte("binary/null")}},
		{Metadata: map[string][]byte{"encoding": []byte("binary/plain"), "extra": []byte("x")}, Data: bytes.Repeat([]byte{0, 1, 2, 255}, 4096)},
	}
	enc, err := c.Encode(in)
	require.NoError(t, err)
	dec, err := c.Decode(enc)
	require.NoError(t, err)
	require.Len(t, dec, len(in))
	for i := range in {
		require.Equal(t, in[i].GetMetadata(), dec[i].GetMetadata(), "metadata %d", i)
		require.True(t, bytes.Equal(in[i].GetData(), dec[i].GetData()), "data %d", i) // nil and empty are the same payload
	}
}

// What is stored carries two metadata entries and nothing of the original.
func TestCodec_StoredPayloadHasOnlyTheMarkerAndTheKeyID(t *testing.T) {
	c := codecWith(t, "key-2026", key(t), nil)
	enc, err := c.Encode([]*commonpb.Payload{plain(`{"email":"secret-marker@example.test"}`)})
	require.NoError(t, err)
	md := enc[0].GetMetadata()
	require.Len(t, md, 2)
	require.Equal(t, EncodingEncrypted, string(md[MetadataEncoding]))
	require.Equal(t, "key-2026", string(md[MetadataKeyID]))
	require.NotContains(t, string(enc[0].GetData()), "secret-marker", "the data must not contain the plaintext")
	require.NotContains(t, string(enc[0].GetData()), "json/plain", "the original metadata is encrypted too")
}

// A fresh random nonce per payload: the same input never encrypts the same way twice.
func TestCodec_NonceIsUniquePerPayload(t *testing.T) {
	c := codecWith(t, "k1", key(t), nil)
	seen := map[string]bool{}
	for i := 0; i < 200; i++ {
		enc, err := c.Encode([]*commonpb.Payload{plain("same")})
		require.NoError(t, err)
		d := string(enc[0].GetData())
		require.False(t, seen[d], "two encryptions of the same payload were identical")
		seen[d] = true
	}
}

// Decoding with a different key fails, names the key id and never the key.
func TestCodec_WrongKeyFailsAndNeverPrintsAKey(t *testing.T) {
	good, other := key(t), key(t)
	enc, err := codecWith(t, "k1", good, nil).Encode([]*commonpb.Payload{plain("x")})
	require.NoError(t, err)
	_, err = codecWith(t, "k1", other, nil).Decode(enc)
	require.Error(t, err)
	require.Contains(t, err.Error(), `"k1"`)
	require.Contains(t, err.Error(), "failed authentication")
	require.NotContains(t, err.Error(), string(good))
	require.NotContains(t, err.Error(), string(other))
}

func TestCodec_UnknownKeyIDIsReported(t *testing.T) {
	enc, err := codecWith(t, "old", key(t), nil).Encode([]*commonpb.Payload{plain("x")})
	require.NoError(t, err)
	_, err = codecWith(t, "new", key(t), nil).Decode(enc)
	require.Error(t, err)
	require.Contains(t, err.Error(), `"old"`)
	require.Contains(t, err.Error(), "not configured")
}

// Rotation: payloads written under the old key still decode once it is moved to
// the previous keys; new payloads use the new key.
func TestCodec_Rotation_OldPayloadsDecodeAndNewOnesUseTheNewKey(t *testing.T) {
	oldKey, newKey := key(t), key(t)
	old := codecWith(t, "k1", oldKey, nil)
	written, err := old.Encode([]*commonpb.Payload{plain("written under k1")})
	require.NoError(t, err)

	rotated := codecWith(t, "k2", newKey, map[string][]byte{"k1": oldKey})
	dec, err := rotated.Decode(written)
	require.NoError(t, err)
	require.Equal(t, "written under k1", string(dec[0].GetData()))

	fresh, err := rotated.Encode([]*commonpb.Payload{plain("written under k2")})
	require.NoError(t, err)
	require.Equal(t, "k2", string(fresh[0].GetMetadata()[MetadataKeyID]))
	_, err = old.Decode(fresh)
	require.Error(t, err, "the retired configuration cannot read what the new key wrote")
}

// A payload the codec did not write (a history from before the codec) passes through.
func TestCodec_PlaintextPassesThroughUnchanged(t *testing.T) {
	c := codecWith(t, "k1", key(t), nil)
	in := plain(`{"legacy":true}`)
	dec, err := c.Decode([]*commonpb.Payload{in})
	require.NoError(t, err)
	require.Same(t, in, dec[0])
}

// Any change to the stored bytes (data, nonce, key id, tag) is refused.
func TestCodec_TamperingIsDetected(t *testing.T) {
	c := codecWith(t, "k1", key(t), map[string][]byte{"k0": key(t)})
	base, err := c.Encode([]*commonpb.Payload{plain("do not alter")})
	require.NoError(t, err)

	for name, mutate := range map[string]func(*commonpb.Payload){
		"flip a ciphertext bit": func(p *commonpb.Payload) { p.Data[len(p.Data)-20] ^= 1 },
		"flip a nonce bit":      func(p *commonpb.Payload) { p.Data[0] ^= 1 },
		"flip a tag bit":        func(p *commonpb.Payload) { p.Data[len(p.Data)-1] ^= 1 },
		"truncate":              func(p *commonpb.Payload) { p.Data = p.Data[:10] },
		"swap the key id for another configured one": func(p *commonpb.Payload) { p.Metadata[MetadataKeyID] = []byte("k0") },
	} {
		t.Run(name, func(t *testing.T) {
			cp := &commonpb.Payload{Metadata: map[string][]byte{}, Data: append([]byte(nil), base[0].Data...)}
			for k, v := range base[0].Metadata {
				cp.Metadata[k] = append([]byte(nil), v...)
			}
			mutate(cp)
			_, err := c.Decode([]*commonpb.Payload{cp})
			require.Error(t, err)
		})
	}
}

func TestNewCodec_RejectsBadKeys(t *testing.T) {
	_, err := NewCodec("k1", make([]byte, 16), nil)
	require.ErrorContains(t, err, "32 bytes")
	_, err = NewCodec("", key(t), nil)
	require.ErrorContains(t, err, "needs an id")
	k := key(t)
	_, err = NewCodec("k1", k, map[string][]byte{"k1": key(t)})
	require.ErrorContains(t, err, "twice")
	_, err = NewCodec("k1", k, map[string][]byte{"k0": make([]byte, 5)})
	require.ErrorContains(t, err, "32 bytes")
}

// The converters the clients use: the default converter under the codec. Nothing
// the payload says appears in what would be stored, and it decodes back.
func TestWithCodec_StoredHistoryIsNotReadableWithoutTheKey(t *testing.T) {
	c := codecWith(t, "k1", key(t), nil)
	opts := WithCodec(temporalclient.Options{}, c)
	type input struct{ Email, FullName string }
	payloads, err := opts.DataConverter.ToPayloads(input{Email: "marker-email@example.test", FullName: "Marker Name"})
	require.NoError(t, err)

	for _, p := range payloads.GetPayloads() {
		raw, err := p.Marshal()
		require.NoError(t, err)
		require.False(t, bytes.Contains(raw, []byte("marker-email")), "the stored bytes hold the email")
		require.False(t, bytes.Contains(raw, []byte("Marker Name")), "the stored bytes hold the name")
	}
	var back input
	require.NoError(t, opts.DataConverter.FromPayloads(payloads, &back))
	require.Equal(t, "marker-email@example.test", back.Email)

	// Without the key (the default converter alone) the payload is unreadable.
	var blind input
	require.Error(t, converter.GetDefaultDataConverter().FromPayloads(payloads, &blind))
}

// Error messages and stack traces are encrypted too: they can carry an address.
func TestWithCodec_FailureMessagesAreEncrypted(t *testing.T) {
	c := codecWith(t, "k1", key(t), nil)
	opts := WithCodec(temporalclient.Options{}, c)
	failure := opts.FailureConverter.ErrorToFailure(sdktemporal.NewApplicationError("no account for leaked-address@example.test", "Test"))
	raw, err := failure.Marshal()
	require.NoError(t, err)
	require.False(t, bytes.Contains(raw, []byte("leaked-address")), "the failure message is stored in clear")
	back := opts.FailureConverter.FailureToError(failure)
	var app *sdktemporal.ApplicationError
	require.True(t, errors.As(back, &app))
	require.Contains(t, app.Message(), "leaked-address@example.test")
	require.Equal(t, "Test", app.Type(), "the failure type stays readable (it is matched by name)")
}

func TestWithCodec_NilCodecChangesNothing(t *testing.T) {
	opts := temporalclient.Options{HostPort: "x:1"}
	got := WithCodec(opts, nil)
	require.Equal(t, opts.HostPort, got.HostPort)
	require.Nil(t, got.DataConverter)
	require.Nil(t, got.FailureConverter)
}

// A real workflow with an activity, run by Temporal's test environment with the
// codec as its data converter: input, result and a rejection all round-trip.
func TestWorkflowRunsUnderTheCodec(t *testing.T) {
	c := codecWith(t, "k1", key(t), nil)
	opts := WithCodec(temporalclient.Options{}, c)

	type in struct{ Email string }
	greet := func(ctx context.Context, i in) (string, error) {
		if i.Email == "reject@example.test" {
			return "", sdktemporal.NewNonRetryableApplicationError("refused "+i.Email, "Refusal", nil)
		}
		return "hello " + i.Email, nil
	}
	wf := func(ctx workflow.Context, i in) (string, error) {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
		var out string
		err := workflow.ExecuteActivity(ctx, "Greet", i).Get(ctx, &out)
		return out, err
	}

	run := func(email string) (*testsuite.TestWorkflowEnvironment, error) {
		var suite testsuite.WorkflowTestSuite
		env := suite.NewTestWorkflowEnvironment()
		env.SetDataConverter(opts.DataConverter)
		env.SetFailureConverter(opts.FailureConverter)
		env.RegisterActivityWithOptions(greet, activity.RegisterOptions{Name: "Greet"})
		env.ExecuteWorkflow(wf, in{Email: email})
		return env, env.GetWorkflowError()
	}

	env, err := run("ana@example.test")
	require.NoError(t, err)
	var out string
	require.NoError(t, env.GetWorkflowResult(&out))
	require.Equal(t, "hello ana@example.test", out)

	_, err = run("reject@example.test")
	require.Error(t, err)
	var act *sdktemporal.ActivityError
	require.True(t, errors.As(err, &act))
	var app *sdktemporal.ApplicationError
	require.True(t, errors.As(err, &app))
	require.Equal(t, "Refusal", app.Type())
	require.True(t, strings.Contains(app.Message(), "refused reject@example.test"))
}
