package objectstore_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/objectstore"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

// What this file checks, without MinIO: the configuration the client refuses,
// how the endpoint becomes a URL (scheme from UseSSL, the public endpoint in
// pre-signed URLs), and how storage failures surface: a refused HEAD is not
// "not found", a refused list or delete is an error, and a delete that
// storage partly rejects reports the first failed key. Storage is an
// httptest server answering like S3.

type fakeS3 struct {
	mu       sync.Mutex
	requests []string // "METHOD path?query"
	answer   func(w http.ResponseWriter, r *http.Request)
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.requests = append(f.requests, r.Method+" "+r.URL.Path)
	f.mu.Unlock()
	_, _ = io.Copy(io.Discard, r.Body)
	f.answer(w, r)
}

func denied(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusForbidden)
	_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>Access Denied.</Message></Error>`))
}

func newClient(t *testing.T, answer func(http.ResponseWriter, *http.Request)) (*objectstore.Client, *fakeS3) {
	t.Helper()
	f := &fakeS3{answer: answer}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	c, err := objectstore.New(config.MinIOConfig{Endpoint: srv.URL, AccessKeyID: "k", SecretAccessKey: "s", BucketAssets: "assets"})
	require.NoError(t, err)
	return c, f
}

func TestNew_RefusesAMissingBucketOrEndpoint(t *testing.T) {
	_, err := objectstore.New(config.MinIOConfig{Endpoint: "minio:9000"})
	require.ErrorContains(t, err, "bucket name is empty")
	_, err = objectstore.New(config.MinIOConfig{Endpoint: "  / ", BucketAssets: "b"})
	require.ErrorContains(t, err, "endpoint is empty")
	_, err = objectstore.New(config.MinIOConfig{Endpoint: "minio:9000", PublicEndpoint: "/", BucketAssets: "b"})
	require.ErrorContains(t, err, "endpoint is empty", "a public endpoint that is only a slash is refused too")
}

// The pre-signed URL names the public endpoint (what a browser reaches), with
// https when UseSSL is set and the endpoint has no scheme, and signs the
// content type and length.
func TestPresignUpload_UsesThePublicEndpointAndSignsTypeAndLength(t *testing.T) {
	c, err := objectstore.New(config.MinIOConfig{
		Endpoint: "minio:9000", PublicEndpoint: "assets.example.com/", UseSSL: true,
		AccessKeyID: "k", SecretAccessKey: "s", BucketAssets: "bkt",
	})
	require.NoError(t, err)
	before := time.Now()
	up, err := c.PresignUpload(context.Background(), "courses/x/a.png", "image/png", 1234, 10*time.Minute)
	require.NoError(t, err)
	u, err := url.Parse(up.URL)
	require.NoError(t, err)
	require.Equal(t, "https", u.Scheme)
	require.Equal(t, "assets.example.com", u.Host)
	require.Equal(t, "/bkt/courses/x/a.png", u.Path, "path-style bucket")
	signed := u.Query().Get("X-Amz-SignedHeaders")
	require.Contains(t, signed, "content-type")
	require.Contains(t, signed, "content-length")
	require.Equal(t, map[string]string{"Content-Type": "image/png"}, up.Headers)
	require.WithinDuration(t, before.Add(10*time.Minute), up.ExpiresAt, 5*time.Second)
	require.Equal(t, time.UTC, up.ExpiresAt.Location())
}

func TestPresignUpload_PlainHTTPWithoutSSL(t *testing.T) {
	c, err := objectstore.New(config.MinIOConfig{Endpoint: " localhost:9000 ", AccessKeyID: "k", SecretAccessKey: "s", BucketAssets: "b"})
	require.NoError(t, err)
	up, err := c.PresignUpload(context.Background(), "k", "application/pdf", 1, time.Minute)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(up.URL, "http://localhost:9000/b/k?"), up.URL)
}

func TestStat_ARefusalIsAnErrorButNotNotFound(t *testing.T) {
	c, _ := newClient(t, denied)
	_, err := c.Stat(context.Background(), "courses/x/a.png")
	require.Error(t, err)
	require.NotErrorIs(t, err, objectstore.ErrNotFound, "only a missing object is ErrNotFound")
	require.ErrorContains(t, err, "head object")
}

func TestStat_MissingObjectIsNotFound(t *testing.T) {
	c, _ := newClient(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) })
	_, err := c.Stat(context.Background(), "nope")
	require.ErrorIs(t, err, objectstore.ErrNotFound)
}

func TestList_ARefusalIsAnErrorAndFnIsNotCalled(t *testing.T) {
	c, _ := newClient(t, denied)
	called := false
	err := c.List(context.Background(), "courses/", func([]objectstore.Object) (bool, error) { called = true; return true, nil })
	require.ErrorContains(t, err, "list objects")
	require.False(t, called)
}

func TestDelete_NothingToDeleteMakesNoCall(t *testing.T) {
	c, f := newClient(t, denied)
	require.NoError(t, c.Delete(context.Background(), nil))
	require.Empty(t, f.requests)
}

func TestDelete_MoreThanAThousandKeysIsRefusedBeforeTheCall(t *testing.T) {
	c, f := newClient(t, denied)
	keys := make([]string, 1001)
	for i := range keys {
		keys[i] = "k"
	}
	require.ErrorContains(t, c.Delete(context.Background(), keys), "at most 1000 keys")
	require.Empty(t, f.requests)
}

func TestDelete_ARefusedCallIsAnError(t *testing.T) {
	c, f := newClient(t, denied)
	require.ErrorContains(t, c.Delete(context.Background(), []string{"a"}), "delete objects")
	require.Len(t, f.requests, 1)
}

func TestDelete_APartialFailureNamesTheFirstFailedKey(t *testing.T) {
	c, _ := newClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
			`<Error><Key>courses/x/b.png</Key><Code>AccessDenied</Code><Message>locked</Message></Error>` +
			`<Error><Key>courses/x/c.png</Key><Code>AccessDenied</Code><Message>locked</Message></Error></DeleteResult>`))
	})
	err := c.Delete(context.Background(), []string{"courses/x/a.png", "courses/x/b.png", "courses/x/c.png"})
	require.EqualError(t, err, "delete objects: 2 failed, first courses/x/b.png: locked")
}
