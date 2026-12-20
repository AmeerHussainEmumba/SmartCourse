package course

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/objectstore"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
	courserepo "github.com/AmeerHussainEmumba/SmartCourse/core/course/repository/course"
	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
)

// Asset uploads (system design, "Files"): the client never names the object.
// The server makes the key from the course and a fresh UUID and hands out a
// short-lived pre-signed PUT URL; the bucket is private. The publish workflow
// verifies every key a draft uses before it goes live.

const uploadURLExpiry = 15 * time.Minute

type assetType struct {
	ext     string
	maxSize int64
}

const (
	mib = int64(1) << 20
	gib = int64(1) << 30
)

// assetTypes is the allowlist: nothing else can be uploaded or published.
var assetTypes = map[string]assetType{
	"video/mp4":       {ext: "mp4", maxSize: 2 * gib},
	"video/webm":      {ext: "webm", maxSize: 2 * gib},
	"application/pdf": {ext: "pdf", maxSize: 100 * mib},
	"image/png":       {ext: "png", maxSize: 10 * mib},
	"image/jpeg":      {ext: "jpg", maxSize: 10 * mib},
}

// AssetTypeByExt is the content type and limits of an extension a key carries.
func AssetTypeByExt(ext string) (contentType string, maxSize int64, ok bool) {
	for ct, t := range assetTypes {
		if t.ext == ext {
			return ct, t.maxSize, true
		}
	}
	return "", 0, false
}

// assetKeyPattern is the only key shape the server makes:
// courses/{course_id}/assets/{asset_id}.{ext}, lower-case hex UUIDs only, so a
// key never contains a path traversal, another course's prefix or a surprise.
var assetKeyPattern = regexp.MustCompile(`^courses/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})/assets/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.([a-z0-9]+)$`)

// ParseAssetKey validates the key's shape and returns its course and extension.
func ParseAssetKey(key string) (courseID uuid.UUID, ext string, ok bool) {
	m := assetKeyPattern.FindStringSubmatch(key)
	if m == nil {
		return uuid.Nil, "", false
	}
	id, err := uuid.Parse(m[1])
	if err != nil {
		return uuid.Nil, "", false
	}
	return id, m[2], true
}

var (
	errUnsupportedAssetType = apperrors.New(http.StatusBadRequest, "unsupported_content_type", "This content type is not allowed for asset uploads.")
	errAssetTooLarge        = apperrors.New(http.StatusRequestEntityTooLarge, "asset_too_large", "The asset exceeds the maximum size allowed for its type.")
	errAssetStoreOff        = apperrors.New(http.StatusServiceUnavailable, "assets_unavailable", "Asset storage is not available right now.")
	errAssetKeyInvalid      = apperrors.New(http.StatusBadRequest, "invalid_asset_key", "asset_key must be a key issued by POST /assets/upload-url for this course.")
)

// ValidateAssetKey is the write-time check of a lesson's asset_key: a key this
// service could have issued, for this course, of an allowed type.
func ValidateAssetKey(key string, courseID uuid.UUID) error {
	keyCourse, ext, ok := ParseAssetKey(key)
	if !ok || keyCourse != courseID {
		return errAssetKeyInvalid
	}
	if _, _, known := AssetTypeByExt(ext); !known {
		return errAssetKeyInvalid
	}
	return nil
}

// UploadRequest is POST /assets/upload-url.
type UploadRequest struct {
	CourseID    uuid.UUID
	FileName    string
	ContentType string
	SizeBytes   int64
}

// Upload is the answer: where to PUT the file, and the key to put on a lesson.
type Upload struct {
	URL          string
	Method       string
	Headers      map[string]string
	AssetKey     string
	ExpiresAt    time.Time
	MaxSizeBytes int64
}

// CreateUploadURL makes a short-lived upload URL for the caller's course,
// which must have a draft and not be archived.
func (s *Service) CreateUploadURL(ctx context.Context, store objectstore.Store, caller Caller, in UploadRequest) (Upload, error) {
	if err := domain.CheckText(in.ContentType, in.FileName); err != nil {
		return Upload{}, err
	}
	c, err := s.owned(ctx, s.repo, caller, in.CourseID, false)
	if err != nil {
		return Upload{}, mapErr(err)
	}
	if c.Archived() {
		return Upload{}, domain.ErrCourseArchived
	}
	if _, err := s.repo.Version(ctx, c.ID, domain.SlotDraft); errors.Is(err, courserepo.ErrNotFound) {
		return Upload{}, domain.ErrNoDraft
	} else if err != nil {
		return Upload{}, unavailable(err)
	}
	contentType := strings.ToLower(strings.TrimSpace(in.ContentType))
	at, ok := assetTypes[contentType]
	if !ok {
		return Upload{}, errUnsupportedAssetType
	}
	if in.SizeBytes < 1 {
		return Upload{}, apperrors.ErrValidation.Wrap(fmt.Errorf("size must be positive"))
	}
	if in.SizeBytes > at.maxSize {
		return Upload{}, errAssetTooLarge
	}
	if store == nil {
		return Upload{}, errAssetStoreOff
	}
	key := fmt.Sprintf("courses/%s/assets/%s.%s", c.ID, uuid.New(), at.ext)
	up, err := store.PresignUpload(ctx, key, contentType, in.SizeBytes, uploadURLExpiry)
	if err != nil {
		return Upload{}, apperrors.ErrUnavailable.Wrap(fmt.Errorf("presign upload: %w", err))
	}
	return Upload{URL: up.URL, Method: http.MethodPut, Headers: up.Headers, AssetKey: key, ExpiresAt: up.ExpiresAt, MaxSizeBytes: at.maxSize}, nil
}
