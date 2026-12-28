package main

import (
	"errors"
	"strings"
	"testing"
)

// A park without an error still records why ("unknown error"), and a long or
// invalid message is cut to maxErrorLen of valid UTF-8.
func TestErrMessage_NilLongAndInvalid(t *testing.T) {
	if got := errMessage(nil); got != "unknown error" {
		t.Fatalf("errMessage(nil) = %q", got)
	}
	long := errMessage(errors.New(strings.Repeat("x", maxErrorLen+50)))
	if len(long) != maxErrorLen {
		t.Fatalf("len = %d, want %d", len(long), maxErrorLen)
	}
	if got := errMessage(errors.New("bad \xff byte")); got != "bad  byte" {
		t.Fatalf("invalid UTF-8 kept: %q", got)
	}
}
