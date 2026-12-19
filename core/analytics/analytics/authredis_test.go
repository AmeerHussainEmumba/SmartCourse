package analytics

import (
	"testing"

	"github.com/redis/go-redis/v9"
)

// The admin routes' fresh-privilege check reads the auth Redis the constructor
// was given and never falls back to the popular-courses cache client, which
// holds no token versions. With no auth client the routes answer 503
// (requireFreshAdmin).
func TestAuthRedis_IsTheAuthClientWithNoFallbackToTheCache(t *testing.T) {
	cache := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	auth := redis.NewClient(&redis.Options{Addr: "127.0.0.1:2"})
	t.Cleanup(func() { _ = cache.Close(); _ = auth.Close() })
	if got := NewService(nil, auth).WithPopularCache(cache).authRedis(); got != auth {
		t.Fatalf("authRedis() = %p, want the auth client %p", got, auth)
	}
	if got := NewService(nil, nil).WithPopularCache(cache).authRedis(); got != nil {
		t.Fatal("authRedis() fell back to the cache client")
	}
}
