//go:build integration

package auth

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/testenv"
)

func TestEntries_WriteReadDelete(t *testing.T) {
	rdb := testenv.SetupRedis(t)
	e := NewEntries(rdb, config.AuthRedisConfig{})
	ctx := context.Background()
	uid, sid := uuid.New(), uuid.New()
	if err := e.Write(ctx, uid, UserEntry{Role: "student", Status: "active"}, sid, time.Minute); err != nil {
		t.Fatal(err)
	}
	got, err := e.Read(ctx, uid, sid)
	if err != nil || !got.Found || got.User.Role != "student" {
		t.Fatalf("read = %+v %v", got, err)
	}
	if ttl := rdb.TTL(ctx, UserKey(uid)).Val(); ttl <= 0 || ttl > time.Minute {
		t.Errorf("entry ttl %v", ttl)
	}
	// Another user's session is not this user's.
	if got, _ := e.Read(ctx, uuid.New(), sid); got.Found {
		t.Error("a session matched another user")
	}
	if err := e.DeleteSessions(ctx, sid); err != nil {
		t.Fatal(err)
	}
	if got, _ := e.Read(ctx, uid, sid); got.Found {
		t.Error("deleted session still found")
	}
	_ = e.Write(ctx, uid, UserEntry{Role: "student", Status: "active"}, sid, time.Minute)
	if err := e.DeleteUser(ctx, uid); err != nil {
		t.Fatal(err)
	}
	if got, _ := e.Read(ctx, uid, sid); got.Found {
		t.Error("deleted user entry still found")
	}
	if err := e.Write(ctx, uid, UserEntry{}, sid, 0); err == nil {
		t.Error("an entry without a lifetime was written")
	}
}

// With a standby attached a delete is confirmed (WAIT 1 = 1); with the standby
// gone it is not, and the caller gets ErrNotConfirmed (the delete itself still
// happened on the primary).
func TestEntries_DeleteWaitsForTheStandby(t *testing.T) {
	rdb, stopStandby := testenv.SetupRedisWithStandby(t)
	e := NewEntries(rdb, config.AuthRedisConfig{WaitReplicas: 1, WaitTimeout: 300 * time.Millisecond})
	ctx := context.Background()
	uid, sid := uuid.New(), uuid.New()
	_ = e.Write(ctx, uid, UserEntry{Role: "admin", Status: "active"}, sid, time.Minute)
	if err := e.DeleteUser(ctx, uid); err != nil {
		t.Fatalf("confirmed delete: %v", err)
	}
	stopStandby()
	_ = e.Write(ctx, uid, UserEntry{Role: "admin", Status: "active"}, sid, time.Minute)
	if err := e.DeleteUser(ctx, uid); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("delete with no standby = %v, want ErrNotConfirmed", err)
	}
}

// A delete retried after an unconfirmed one must not be confirmed while the
// standby still lacks the first delete. The retry's DEL finds no key, so it
// writes nothing and is not replicated; a WAIT covering only this
// connection's own writes would then be satisfied at once on a connection
// whose last write the standby acknowledged long ago (another pooled
// connection, or another identity instance retrying the step), and the role
// change would commit with the entry still on the standby: a failover would
// bring it back (E2E R06).
func TestEntries_RetriedDeleteWaitsForTheEarlierDelete(t *testing.T) {
	rdb, pauseStandby := testenv.SetupRedisWithPausableStandby(t)
	cfg := config.AuthRedisConfig{WaitReplicas: 1, WaitTimeout: 300 * time.Millisecond}
	e := NewEntries(rdb, cfg)
	ctx := context.Background()
	uid, sid := uuid.New(), uuid.New()
	require.NoError(t, e.Write(ctx, uid, UserEntry{Role: "student", Status: "active"}, sid, time.Minute))
	unpause := pauseStandby()
	if err := e.DeleteUser(ctx, uid); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("delete with the standby paused = %v, want ErrNotConfirmed", err)
	}
	// The retry on a fresh connection (its own last write offset is 0).
	other := redis.NewClient(rdb.Options())
	t.Cleanup(func() { _ = other.Close() })
	retry := NewEntries(other, cfg)
	if err := retry.DeleteUser(ctx, uid); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("retried delete with the standby still paused = %v, want ErrNotConfirmed", err)
	}
	unpause()
	require.Eventually(t, func() bool { return retry.DeleteUser(ctx, uid) == nil }, 30*time.Second, 200*time.Millisecond,
		"the retried delete is confirmed once the standby is back")
}

// The auth Redis runs with noeviction (docker-compose.yml): when full it
// refuses writes that can grow memory (SET) but still runs DEL. A revocation
// (suspend, demote, logout, password reset) must still be confirmed then, so
// the barrier in del must not be a command Redis refuses when out of memory.
// Both a first delete and a retry whose DEL finds no key are covered.
func TestEntries_DeleteIsConfirmedWhenTheStoreIsFull(t *testing.T) {
	rdb, _ := testenv.SetupRedisWithStandby(t)
	e := NewEntries(rdb, config.AuthRedisConfig{WaitReplicas: 1, WaitTimeout: 2 * time.Second})
	ctx := context.Background()
	uid, sid := uuid.New(), uuid.New()
	require.NoError(t, e.Write(ctx, uid, UserEntry{Role: "student", Status: "active"}, sid, time.Hour))

	// Fill the store with data, then cap memory below what is used, so Redis
	// is over maxmemory for the rest of the test and refuses every write that
	// can grow memory. (Capping just above usage and filling to the limit is
	// flaky: memory hovers at the boundary, so a later small SET can pass.)
	filler := strings.Repeat("x", 1<<10)
	_, err := rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i := 0; i < 2000; i++ {
			p.Set(ctx, "fill:"+strconv.Itoa(i), filler, 0)
		}
		return nil
	})
	require.NoError(t, err)
	info, err := rdb.Info(ctx, "memory").Result()
	require.NoError(t, err)
	var usedBytes int64
	for _, line := range strings.Split(info, "\r\n") {
		if v, ok := strings.CutPrefix(line, "used_memory:"); ok {
			usedBytes, _ = strconv.ParseInt(v, 10, 64)
		}
	}
	require.Positive(t, usedBytes)
	require.NoError(t, rdb.ConfigSet(ctx, "maxmemory-policy", "noeviction").Err())
	require.NoError(t, rdb.ConfigSet(ctx, "maxmemory", strconv.FormatInt(usedBytes/2, 10)).Err())
	t.Cleanup(func() { _ = rdb.ConfigSet(context.Background(), "maxmemory", "0").Err() })
	require.ErrorContains(t, rdb.Set(ctx, "probe", "1", 0).Err(), "OOM", "a SET is refused while full")

	// The entry is tiny, so deleting it leaves the store full; then a retry
	// whose DEL finds nothing.
	require.NoError(t, e.DeleteUser(ctx, uid), "delete while the store is full")
	require.NoError(t, e.DeleteUser(ctx, uid), "retried delete while the store is full")
	require.NoError(t, e.DeleteSessions(ctx, sid), "session delete while the store is full")
	require.ErrorContains(t, rdb.Set(ctx, "probe", "1", 0).Err(), "OOM", "the store was still full during the deletes")
}

func authRouter(t *testing.T, a *Authenticator, roles ...string) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	h := []gin.HandlerFunc{a.Require()}
	if len(roles) > 0 {
		h = append(h, RequireRole(roles...))
	}
	h = append(h, func(c *gin.Context) {
		id, _ := FromContext(c.Request.Context())
		c.String(200, id.Role+" "+id.SessionID.String())
	})
	r.GET("/x", h...)
	return r
}

func call(r *gin.Engine, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func TestRequire_EveryOutcome(t *testing.T) {
	rdb := testenv.SetupRedis(t)
	cfg := testJWT(t)
	e := NewEntries(rdb, config.AuthRedisConfig{})
	r := authRouter(t, NewAuthenticator(cfg, e), "instructor")
	ctx := context.Background()
	uid, sid := uuid.New(), uuid.New()
	tok, _, _ := IssueAccessToken(cfg, uid, sid, time.Now())

	if w := call(r, ""); w.Code != 401 {
		t.Errorf("no token: %d", w.Code)
	}
	if w := call(r, "junk"); w.Code != 401 {
		t.Errorf("bad token: %d", w.Code)
	}
	w := call(r, tok)
	if w.Code != 401 || w.Header().Get("Retry-After") == "" || !contains(w.Body.String(), "auth_entry_missing") {
		t.Errorf("missing entries: %d %q %s", w.Code, w.Header().Get("Retry-After"), w.Body.String())
	}
	_ = e.Write(ctx, uid, UserEntry{Role: "instructor", Status: "active"}, sid, time.Minute)
	if w := call(r, tok); w.Code != 200 || w.Body.String() != "instructor "+sid.String() {
		t.Errorf("valid: %d %s", w.Code, w.Body.String())
	}
	_ = e.Write(ctx, uid, UserEntry{Role: "student", Status: "active"}, sid, time.Minute)
	if w := call(r, tok); w.Code != 403 {
		t.Errorf("role changed to student, the next call: %d", w.Code)
	}
	_ = e.Write(ctx, uid, UserEntry{Role: "instructor", Status: "suspended"}, sid, time.Minute)
	if w := call(r, tok); w.Code != 401 {
		t.Errorf("suspended: %d", w.Code)
	}
	_ = rdb.Close()
	if w := call(r, tok); w.Code != 503 {
		t.Errorf("redis down: %d, want 503 (nothing runs)", w.Code)
	}
}

func TestRequire_FallbackReadsPostgresForAMissingEntry(t *testing.T) {
	rdb := testenv.SetupRedis(t)
	cfg := testJWT(t)
	uid, sid := uuid.New(), uuid.New()
	tok, _, _ := IssueAccessToken(cfg, uid, sid, time.Now())
	var answer struct {
		u     UserEntry
		found bool
		err   error
	}
	a := NewAuthenticator(cfg, NewEntries(rdb, config.AuthRedisConfig{})).WithFallback(func(context.Context, uuid.UUID, uuid.UUID) (UserEntry, bool, error) {
		return answer.u, answer.found, answer.err
	})
	r := authRouter(t, a)
	answer.u, answer.found = UserEntry{Role: "student", Status: "active"}, true
	if w := call(r, tok); w.Code != 200 {
		t.Errorf("fallback found: %d", w.Code)
	}
	answer.found = false
	if w := call(r, tok); w.Code != 401 || w.Header().Get("Retry-After") != "" {
		t.Errorf("fallback not found: %d", w.Code)
	}
	answer.err = errors.New("db down")
	if w := call(r, tok); w.Code != 503 {
		t.Errorf("fallback error: %d", w.Code)
	}
}

func contains(s, sub string) bool { return strings.Contains(s, sub) }

// The user entry is shared by the user's sessions: a session near its end never
// shortens it for the others.
func TestEntries_UserEntryExpiryOnlyGrows(t *testing.T) {
	rdb := testenv.SetupRedis(t)
	e := NewEntries(rdb, config.AuthRedisConfig{})
	ctx := context.Background()
	uid := uuid.New()
	require.NoError(t, e.Write(ctx, uid, UserEntry{Role: "student", Status: "active"}, uuid.New(), time.Hour))
	require.NoError(t, e.Write(ctx, uid, UserEntry{Role: "instructor", Status: "active"}, uuid.New(), time.Minute))
	if ttl := rdb.TTL(ctx, UserKey(uid)).Val(); ttl < 50*time.Minute {
		t.Fatalf("user entry TTL shrank to %v", ttl)
	}
	if v := rdb.Get(ctx, UserKey(uid)).Val(); v != "instructor|active" {
		t.Fatalf("user entry = %q, want the latest value", v)
	}
}
