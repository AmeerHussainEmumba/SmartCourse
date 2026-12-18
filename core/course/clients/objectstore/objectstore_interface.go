// Package objectstore is course's client for S3-compatible object storage
// (MinIO locally, ADR-0019). objectstore_interface.go is the seam the course
// service codes against; objectstore_client.go implements it with the AWS SDK
// for Go v2.
package objectstore

import (
	"context"
	"errors"
	"time"
)

// ErrNotFound is what Store.Stat returns when the object does not exist.
var ErrNotFound = errors.New("asset not found")

// AssetInfo is what VerifyAssets needs to know about a stored object.
type AssetInfo struct {
	Size        int64
	ContentType string
}

// PresignedUpload is a pre-signed PUT request. The client must send Headers
// verbatim (they are part of the signature) and a body of exactly the size it
// declared.
type PresignedUpload struct {
	URL       string
	Headers   map[string]string
	ExpiresAt time.Time
}

// Store is the object-storage seam. Implementations must sign the content type
// and content length into the URL so storage itself rejects an upload that
// differs from what was authorised.
type Store interface {
	PresignUpload(ctx context.Context, key, contentType string, size int64, expires time.Duration) (PresignedUpload, error)
	// Stat returns ErrNotFound (possibly wrapped) when the key does not exist.
	Stat(ctx context.Context, key string) (AssetInfo, error)
	// List calls fn with every object under prefix, page by page (at most
	// 1000 objects a call), until fn returns false or an error.
	List(ctx context.Context, prefix string, fn func([]Object) (more bool, err error)) error
	// Delete removes the keys (at most 1000); a missing key is not an error.
	Delete(ctx context.Context, keys []string) error
}

// Object is a listed object.
type Object struct {
	Key          string
	LastModified time.Time
}
