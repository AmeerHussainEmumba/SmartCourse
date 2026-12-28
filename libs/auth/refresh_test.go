package auth

import (
	"bytes"
	"strings"
	"testing"

	"github.com/google/uuid"
)

var refreshKey = []byte("0123456789abcdef0123456789abcdef")

func TestRefreshToken_RoundTrip(t *testing.T) {
	sid := uuid.New()
	tok, hash, err := NewRefreshToken(refreshKey, sid)
	if err != nil {
		t.Fatal(err)
	}
	got, gotHash, ok := ParseRefreshToken(refreshKey, tok)
	if !ok || got != sid || !bytes.Equal(gotHash, hash) {
		t.Fatalf("parse = %v %x %v", got, gotHash, ok)
	}
	tok2, hash2, _ := NewRefreshToken(refreshKey, sid)
	if tok2 == tok || bytes.Equal(hash, hash2) {
		t.Fatal("two tokens of one session must differ")
	}
}

// A forged token (wrong key, edited payload, junk) is not genuine: the caller
// ignores it and leaves the session alone.
func TestRefreshToken_ForgedIsNotGenuine(t *testing.T) {
	tok, _, _ := NewRefreshToken(refreshKey, uuid.New())
	other, _, _ := NewRefreshToken([]byte("ffffffffffffffffffffffffffffffff"), uuid.New())
	payload, mac, _ := strings.Cut(tok, ".")
	otherPayload, _, _ := strings.Cut(other, ".")
	for name, bad := range map[string]string{
		"other key": other, "swapped payload": otherPayload + "." + mac, "no mac": payload,
		"empty": "", "junk": "x.y", "short payload": "YQ." + mac,
	} {
		if _, _, ok := ParseRefreshToken(refreshKey, bad); ok {
			t.Errorf("%s: accepted", name)
		}
	}
}
