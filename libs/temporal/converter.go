package temporal

import (
	"fmt"

	temporalclient "go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	sdktemporal "go.temporal.io/sdk/temporal"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

// CodecFromConfig builds the payload codec from cfg (TEMPORAL_PAYLOAD_KEY,
// TEMPORAL_PAYLOAD_KEY_ID, TEMPORAL_PAYLOAD_PREVIOUS_KEYS). It returns nil, nil
// when no key is configured: only a binary that does not ask for the codec
// (config.Requirements.TemporalCodec) gets that, and its payloads stay plain.
func CodecFromConfig(t config.TemporalConfig) (*Codec, error) {
	if len(t.PayloadKey) == 0 {
		return nil, nil
	}
	return NewCodec(t.PayloadKeyID, t.PayloadKey, t.PreviousPayloadKeys)
}

// WithCodec returns opts with the codec on both the data converter (every
// workflow and activity input and result) and the failure converter (error
// messages and stack traces, which can carry personal data too). Anything that
// builds a client or a worker's client must go through it: Connect does, and so
// must a test harness that reads payloads. A nil codec returns opts unchanged.
func WithCodec(opts temporalclient.Options, c *Codec) temporalclient.Options {
	if c == nil {
		return opts
	}
	dc := converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), c)
	opts.DataConverter = dc
	opts.FailureConverter = sdktemporal.NewDefaultFailureConverter(sdktemporal.DefaultFailureConverterOptions{
		DataConverter:          dc,
		EncodeCommonAttributes: true,
	})
	return opts
}

// DataConverter is the converter Connect gives its client: the default one, or
// the default wrapped by the payload codec when the configuration carries a key.
// Code that decodes payloads read outside the client (the memo a status read
// gets from DescribeWorkflowExecution, eventflow.TemporalRunner.Converter) must
// use it, or it cannot read what the client wrote.
func DataConverter(cfg *config.Config) (converter.DataConverter, error) {
	codec, err := CodecFromConfig(cfg.Temporal)
	if err != nil {
		return nil, fmt.Errorf("build temporal payload codec: %w", err)
	}
	if codec == nil {
		return converter.GetDefaultDataConverter(), nil
	}
	return converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), codec), nil
}
