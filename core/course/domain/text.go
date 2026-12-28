package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// MaxContentDepth bounds the nesting of a lesson's content. Deep JSON passes
// the size check yet costs Postgres a lot to parse (and can exceed its stack);
// real lesson content is nowhere near this deep.
const MaxContentDepth = 32

// ErrInvalidText is user text Postgres cannot store: a NUL character or bytes
// that are not UTF-8 (SQLSTATE 22021 / 22P05 otherwise, which would be a 503).
var ErrInvalidText = apperrors.ErrValidation.Wrap(errors.New("text must be UTF-8 without NUL characters"))

// ValidText reports whether every value is UTF-8 without a NUL character.
func ValidText(vals ...string) bool {
	for _, v := range vals {
		if !utf8.ValidString(v) || strings.IndexByte(v, 0) >= 0 {
			return false
		}
	}
	return true
}

// CheckText is ValidText as a 400.
func CheckText(vals ...string) error {
	if !ValidText(vals...) {
		return ErrInvalidText
	}
	return nil
}

// CheckContent checks a lesson's raw JSON content: UTF-8, no NUL in any key or
// string (a "\u0000" escape included, which jsonb refuses), and nesting at
// most MaxContentDepth. Whether it is an object is checked by the caller.
func CheckContent(raw json.RawMessage) error {
	if len(raw) == 0 {
		return nil
	}
	if !utf8.Valid(raw) {
		return ErrInvalidText
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil // not JSON: the caller's object check answers
	}
	return walkContent(v, 1)
}

func walkContent(v any, depth int) error {
	if depth > MaxContentDepth {
		return apperrors.ErrValidation.Wrap(fmt.Errorf("content is nested too deeply (at most %d levels)", MaxContentDepth))
	}
	switch t := v.(type) {
	case string:
		return CheckText(t)
	case map[string]any:
		for k, e := range t {
			if err := CheckText(k); err != nil {
				return err
			}
			if err := walkContent(e, depth+1); err != nil {
				return err
			}
		}
	case []any:
		for _, e := range t {
			if err := walkContent(e, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}
