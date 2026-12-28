// Package outlinecache keeps a version's outline (modules and lessons, with
// content) in the cache Redis under the version's own key. Only live versions
// are written; draft keys are never written. A version is never edited once
// live, so after Promote the publish's RefreshCache step writes the new live
// version's key and drops the key of the version it replaced. The catalogue
// reads through it; a miss or a cache outage falls back to Postgres.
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

// TTL bounds a key nobody drops: a replaced or superseded version's key whose
// Drop did not happen (RefreshCache ran out of tries, a late run's Put landed
// after a newer run's Drop, or a catalogue read-through re-put a row that was
// replaced meanwhile). Such a key is never served: reads use the live
// version's key.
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
