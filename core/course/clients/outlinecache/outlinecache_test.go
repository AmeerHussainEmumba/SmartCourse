package outlinecache_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/clients/outlinecache"
	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
)

// What this file checks without Redis: a nil client (no cache configured) is
// a no-op that reads as a miss, and an unreachable cache is an error the
// caller can fall back on, never a hit.

func TestNilClientIsANoOpAndAMiss(t *testing.T) {
	ctx := context.Background()
	id := uuid.New()
	require.NoError(t, outlinecache.Put(ctx, nil, id, []domain.OutlineModule{{Module: domain.Module{Title: "M"}}}))
	mods, ok, err := outlinecache.Get(ctx, nil, id)
	require.NoError(t, err)
	require.False(t, ok)
	require.Nil(t, mods)
	require.NoError(t, outlinecache.Drop(ctx, nil, id))
}

func TestKeyIsPerVersion(t *testing.T) {
	id := uuid.MustParse("01937000-0000-7000-8000-000000000009")
	require.Equal(t, "course:outline:01937000-0000-7000-8000-000000000009", outlinecache.Key(id))
	require.NotEqual(t, outlinecache.Key(id), outlinecache.Key(uuid.New()))
}

func TestUnreachableCacheIsAnErrorNotAHit(t *testing.T) {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", DialTimeout: 100 * time.Millisecond, MaxRetries: -1})
	t.Cleanup(func() { _ = rdb.Close() })
	ctx := context.Background()
	id := uuid.New()
	require.Error(t, outlinecache.Put(ctx, rdb, id, nil))
	mods, ok, err := outlinecache.Get(ctx, rdb, id)
	require.Error(t, err)
	require.False(t, ok)
	require.Nil(t, mods)
	require.Error(t, outlinecache.Drop(ctx, rdb, id))
}
