package course

import (
	"testing"

	"github.com/redis/go-redis/v9"
)

// The fresh-privilege check reads the auth Redis the constructor was given and
// never falls back to the cache client, which holds no token versions (a
// fallback would wave a demoted instructor through).
func TestRDB_IsTheAuthClientWithNoFallbackToTheCache(t *testing.T) {
	cache := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	auth := redis.NewClient(&redis.Options{Addr: "127.0.0.1:2"})
	t.Cleanup(func() { _ = cache.Close(); _ = auth.Close() })
	if got := NewService(nil, cache, auth, nil, "").RDB(); got != auth {
		t.Fatalf("RDB() = %p, want the auth client %p", got, auth)
	}
	if got := NewService(nil, cache, nil, nil, "").RDB(); got != nil {
		t.Fatal("RDB() fell back to the cache client")
	}
}
