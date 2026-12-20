// Package outlinecache keeps a version's outline (modules and lessons, with
// content) in the cache Redis under the version's own key. A version is never
// edited once live, and a draft cannot be edited while its publish runs, so
// the publish warms the draft's key, Promote makes that version live under the
// same id, and the old live version's key is dropped. The catalogue reads
// through it; a miss or a cache outage falls back to Postgres.
package outlinecache

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/AmeerHussainEmumba/SmartCourse/core/course/domain"
)

// TTL bounds an entry nobody drops (a failed publish's draft).
const TTL = 24 * time.Hour

// Key is the cache key of a version's outline.
func Key(versionID uuid.UUID) string { return "course:outline:" + versionID.String() }

// Put stores modules for versionID. A nil client is a no-op.
func Put(ctx context.Context, rdb *redis.Client, versionID uuid.UUID, modules []domain.OutlineModule) error {
	if rdb == nil {
		return nil
	}
	b, err := json.Marshal(modules)
	if err != nil {
		return err
	}
	return rdb.Set(ctx, Key(versionID), b, TTL).Err()
}

// Get reads versionID's outline; ok is false on a miss (or a nil client).
func Get(ctx context.Context, rdb *redis.Client, versionID uuid.UUID) (modules []domain.OutlineModule, ok bool, err error) {
	if rdb == nil {
		return nil, false, nil
	}
	b, err := rdb.Get(ctx, Key(versionID)).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if err := json.Unmarshal(b, &modules); err != nil {
		return nil, false, err
	}
	return modules, true, nil
}

// Drop deletes versionID's outline.
func Drop(ctx context.Context, rdb *redis.Client, versionID uuid.UUID) error {
	if rdb == nil {
		return nil
	}
	return rdb.Del(ctx, Key(versionID)).Err()
}
