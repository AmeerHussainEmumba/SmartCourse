//go:build integration

package securitytest_test

import (
	"context"
	"time"

	coursesvc "github.com/AmeerHussainEmumba/SmartCourse/core/course/services/course"
)

// stubAssetStore stands in for object storage where a test is about routing
// and authorisation, not storage behaviour (assets_integration_test.go uses a
// real MinIO for that).
type stubAssetStore struct{}

func (stubAssetStore) PresignUpload(_ context.Context, key, contentType string, _ int64, expires time.Duration) (coursesvc.PresignedUpload, error) {
	return coursesvc.PresignedUpload{
		URL:       "http://storage.invalid/" + key,
		Headers:   map[string]string{"Content-Type": contentType},
		ExpiresAt: time.Now().Add(expires),
	}, nil
}

func (stubAssetStore) Stat(context.Context, string) (coursesvc.AssetInfo, error) {
	return coursesvc.AssetInfo{}, coursesvc.ErrAssetNotFound
}
