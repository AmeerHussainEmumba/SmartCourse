package temporal

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"sort"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"
)

// The payload codec (ADR-0038 (c)): every payload Temporal stores (workflow and
// activity inputs and results, failure messages) is encrypted with AES-256-GCM
// before it leaves the process, so anyone with access to the Temporal database
// or UI sees ciphertext, not an email address or a name.
//
// The whole original payload (its data AND its metadata) is encrypted as one
// unit; the stored payload keeps only two metadata entries: the encoding marker
// and the id of the key that encrypted it. A payload without that marker is
// returned unchanged on decode, so histories written before the codec existed
// stay readable.
//
// What it does not protect: workflow ids, search attributes, memos, workflow and
// activity type names, and the headers of a call (the actor id the
// ActorPropagator carries).
const (
	// MetadataEncoding is the metadata key the SDK uses for a payload's encoding.
	MetadataEncoding = "encoding"
	// EncodingEncrypted marks a payload this codec encrypted.
	EncodingEncrypted = "binary/encrypted"
	// MetadataKeyID names the key that encrypted the payload.
	MetadataKeyID = "encryption-key-id"

	// KeySize is the AES-256 key length in bytes.
	KeySize = 32
)

// Codec encrypts and decrypts payloads. Create it with NewCodec.
type Codec struct {
	currentID string
	aeads     map[string]cipher.AEAD
}

var _ converter.PayloadCodec = (*Codec)(nil)

// NewCodec returns a codec that encrypts with the key currentID and decrypts with
// it and with every key in previous (key id to key). Every key must be KeySize
// bytes. Errors never contain key bytes.
func NewCodec(currentID string, current []byte, previous map[string][]byte) (*Codec, error) {
	if currentID == "" {
		return nil, errors.New("temporal codec: the current key needs an id")
	}
	c := &Codec{currentID: currentID, aeads: map[string]cipher.AEAD{}}
	add := func(id string, key []byte) error {
		if len(key) != KeySize {
			return fmt.Errorf("temporal codec: key %q must be %d bytes, got %d", id, KeySize, len(key))
		}
		if _, dup := c.aeads[id]; dup {
			return fmt.Errorf("temporal codec: key id %q is configured twice", id)
		}
		block, err := aes.NewCipher(key)
		if err != nil {
			return fmt.Errorf("temporal codec: key %q: %w", id, err)
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return fmt.Errorf("temporal codec: key %q: %w", id, err)
		}
		c.aeads[id] = aead
		return nil
	}
	if err := add(currentID, current); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(previous))
	for id := range previous {
		ids = append(ids, id)
	}
	sort.Strings(ids) // the same error for the same input, whatever the map order
	for _, id := range ids {
		if err := add(id, previous[id]); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// Encode encrypts every payload with the current key.
func (c *Codec) Encode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	aead := c.aeads[c.currentID]
	out := make([]*commonpb.Payload, len(payloads))
	for i, p := range payloads {
		plain, err := proto.Marshal(p)
		if err != nil {
			return nil, fmt.Errorf("temporal codec: marshal payload: %w", err)
		}
		nonce := make([]byte, aead.NonceSize())
		if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
			return nil, fmt.Errorf("temporal codec: nonce: %w", err)
		}
		out[i] = &commonpb.Payload{
			Metadata: map[string][]byte{
				MetadataEncoding: []byte(EncodingEncrypted),
				MetadataKeyID:    []byte(c.currentID),
			},
			// nonce || ciphertext || tag
			Data: aead.Seal(nonce, nonce, plain, []byte(c.currentID)),
		}
	}
	return out, nil
}

// Decode decrypts the payloads this codec encrypted and returns every other
// payload unchanged.
func (c *Codec) Decode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	out := make([]*commonpb.Payload, len(payloads))
	for i, p := range payloads {
		if string(p.GetMetadata()[MetadataEncoding]) != EncodingEncrypted {
			out[i] = p // written before the codec: plaintext passes through
			continue
		}
		id := string(p.GetMetadata()[MetadataKeyID])
		aead, ok := c.aeads[id]
		if !ok {
			return nil, fmt.Errorf("temporal codec: the payload was encrypted with key id %q, which is not configured (TEMPORAL_PAYLOAD_KEY_ID / TEMPORAL_PAYLOAD_PREVIOUS_KEYS)", id)
		}
		data := p.GetData()
		if len(data) < aead.NonceSize()+aead.Overhead() {
			return nil, fmt.Errorf("temporal codec: payload encrypted with key id %q is truncated", id)
		}
		nonce, sealed := data[:aead.NonceSize()], data[aead.NonceSize():]
		plain, err := aead.Open(nil, nonce, sealed, []byte(id))
		if err != nil {
			return nil, fmt.Errorf("temporal codec: payload encrypted with key id %q failed authentication (wrong key or altered data)", id)
		}
		var orig commonpb.Payload
		if err := proto.Unmarshal(plain, &orig); err != nil {
			return nil, fmt.Errorf("temporal codec: payload encrypted with key id %q is not a payload: %w", id, err)
		}
		out[i] = &orig
	}
	return out, nil
}
