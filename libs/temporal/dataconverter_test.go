package temporal

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

// DataConverter is what code that decodes payloads outside the client (the memo of
// a status read) must use: with a key it encrypts and decrypts like the client's
// converter, without one it is the plain default.
func TestDataConverter_WithAKeyEncryptsAndDecrypts(t *testing.T) {
	cfg := &config.Config{Temporal: config.TemporalConfig{PayloadKeyID: "k1", PayloadKey: bytes.Repeat([]byte{7}, 32)}}
	conv, err := DataConverter(cfg)
	require.NoError(t, err)

	p, err := conv.ToPayload("student-42")
	require.NoError(t, err)
	require.NotContains(t, string(p.Data), "student-42", "the stored bytes must not hold the plaintext")

	var got string
	require.NoError(t, conv.FromPayload(p, &got))
	require.Equal(t, "student-42", got)
}

func TestDataConverter_WithoutAKeyIsThePlainDefault(t *testing.T) {
	conv, err := DataConverter(&config.Config{})
	require.NoError(t, err)

	p, err := conv.ToPayload("student-42")
	require.NoError(t, err)
	require.Contains(t, string(p.Data), "student-42")
}
