package auth

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/AmeerHussainEmumba/SmartCourse/libs/config"
)

// The authorization entries live in the auth Redis and are written only by
// identity (system design): one per user (role and status) and one per session
// (the user it belongs to). Every API reads both in one call on every request.
// A missing entry never grants access.
//
// Identity writes an entry only while it holds the user row lock (login and
// refresh share-lock it, a role change takes it exclusively), so an old role can
// never be written back. It deletes an entry before the database change it
// reflects and waits for the standby to confirm (WAIT), so a failure in between
// leaves a missing entry (401, refresh) and never a stale one, and a failover
// cannot bring a deleted entry back.

// UserEntry is the user's authorization entry.
type UserEntry struct {
	Role   string
	Status string
}

func (e UserEntry) encode() string { return e.Role + "|" + e.Status }

func decodeUserEntry(s string) (UserEntry, bool) {
	role, status, ok := strings.Cut(s, "|")
	return UserEntry{Role: role, Status: status}, ok && role != "" && status != ""
}

// UserKey and SessionKey are the Redis keys of the entries.
func UserKey(userID uuid.UUID) string       { return "auth:user:" + userID.String() }
func SessionKey(sessionID uuid.UUID) string { return "auth:session:" + sessionID.String() }

// ErrNotConfirmed is a delete the standby did not confirm in time: the caller
// refuses its change (503) and an alert is raised, because a failover now could
// bring the entry back.
var ErrNotConfirmed = errors.New("auth: the standby did not confirm the delete")

// Entries reads and writes the authorization entries.
type Entries struct {
	rdb  *redis.Client
	wait config.AuthRedisConfig
}

// NewEntries returns Entries over the auth Redis. wait says how many standbys
// must confirm a delete (0 in a test or a single development Redis).
func NewEntries(rdb *redis.Client, wait config.AuthRedisConfig) *Entries {
	return &Entries{rdb: rdb, wait: wait}
}

// Write sets the user entry and the session entry, both expiring after ttl (the
// session's remaining life). The user entry is shared by the user's sessions,
// so its expiry is only ever extended: a session near its end never shortens
// it for the user's other devices. Call it only while holding the user row
// lock.
func (e *Entries) Write(ctx context.Context, userID uuid.UUID, u UserEntry, sessionID uuid.UUID, ttl time.Duration) error {
	if ttl <= 0 {
		return errors.New("auth: an entry needs a positive lifetime")
	}
	_, err := e.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.SetArgs(ctx, UserKey(userID), u.encode(), redis.SetArgs{KeepTTL: true})
		p.ExpireNX(ctx, UserKey(userID), ttl) // a new key gets the TTL
		p.ExpireGT(ctx, UserKey(userID), ttl) // an existing one only grows
		p.Set(ctx, SessionKey(sessionID), userID.String(), ttl)
		return nil
	})
	if err != nil {
		return fmt.Errorf("write auth entries: %w", err)
	}
	return nil
}

// Lookup is what one request's read found.
type Lookup struct {
	User UserEntry
	// Found is true when both entries exist and the session belongs to the user.
	Found bool
}

// Read fetches the user entry and the session entry in one call.
func (e *Entries) Read(ctx context.Context, userID, sessionID uuid.UUID) (Lookup, error) {
	vals, err := e.rdb.MGet(ctx, UserKey(userID), SessionKey(sessionID)).Result()
	if err != nil {
		return Lookup{}, fmt.Errorf("read auth entries: %w", err)
	}
	us, _ := vals[0].(string)
	ss, _ := vals[1].(string)
	u, ok := decodeUserEntry(us)
	if !ok || ss != userID.String() {
		return Lookup{}, nil
	}
	return Lookup{User: u, Found: true}, nil
}

// ReadUser reads the user's entry alone, for a workflow's deciding step that
// re-checks the user who started it. found is false when there is no entry
// (signed out everywhere, or revoked).
func (e *Entries) ReadUser(ctx context.Context, userID uuid.UUID) (u UserEntry, found bool, err error) {
	s, err := e.rdb.Get(ctx, UserKey(userID)).Result()
	if errors.Is(err, redis.Nil) {
		return UserEntry{}, false, nil
	}
	if err != nil {
		return UserEntry{}, false, fmt.Errorf("read auth entry: %w", err)
	}
	u, ok := decodeUserEntry(s)
	return u, ok, nil
}

// DeleteUser deletes the user's entry and waits for the standby.
func (e *Entries) DeleteUser(ctx context.Context, userID uuid.UUID) error {
	return e.del(ctx, UserKey(userID))
}

// DeleteSessions deletes session entries and waits for the standby.
func (e *Entries) DeleteSessions(ctx context.Context, sessionIDs ...uuid.UUID) error {
	if len(sessionIDs) == 0 {
		return nil
	}
	keys := make([]string, len(sessionIDs))
	for i, id := range sessionIDs {
		keys[i] = SessionKey(id)
	}
	return e.del(ctx, keys...)
}

// waitBarrierChannel is the channel del publishes to right before every WAIT.
// Nobody subscribes; the message only exists to be replicated (see del).
const waitBarrierChannel = "auth:wait-barrier"

// del deletes keys and, with standbys configured, runs WAIT on the same
// connection (a pipeline), so the wait covers this delete.
//
// WAIT waits only for this connection's last replicated write. A DEL that finds
// no key writes nothing and is not replicated, which is exactly the case of a
// retry after an unconfirmed delete (the first attempt already removed the key
// on the primary): its WAIT would then cover an older write of whichever
// pooled connection it ran on, often one the standby acknowledged long ago, and
// answer at once while the standby still holds the entry. So a barrier goes
// between the DEL and the WAIT: a PUBLISH, which Redis always replicates and
// which moves this connection's replication offset to the primary's current
// one. The WAIT then needs WaitReplicas replicas to have acknowledged
// everything the primary replicated so far, the earlier delete included. With
// the single standby (WaitReplicas 1) that is the standby holding no entry a
// failover could bring back; with more replicas the guarantee holds only for
// the ones that acknowledged.
//
// The barrier is PUBLISH, not a key write such as SET: the auth Redis runs
// with noeviction, and when it is full Redis refuses SET (OOM) but still runs
// DEL, PUBLISH and WAIT, so a revocation is still confirmed exactly when the
// store is full. PUBLISH also leaves no key behind.
func (e *Entries) del(ctx context.Context, keys ...string) error {
	if e.wait.WaitReplicas == 0 {
		if err := e.rdb.Del(ctx, keys...).Err(); err != nil {
			return fmt.Errorf("delete auth entries: %w", err)
		}
		return nil
	}
	// WAIT is not in the Pipeliner interface; Process sends it raw on the
	// pipeline's connection, after the DEL and the barrier it must cover.
	acked := redis.NewIntCmd(ctx, "wait", e.wait.WaitReplicas, e.wait.WaitTimeout.Milliseconds())
	_, err := e.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		p.Del(ctx, keys...)
		p.Publish(ctx, waitBarrierChannel, "1")
		return p.Process(ctx, acked)
	})
	if err != nil {
		return fmt.Errorf("delete auth entries: %w", err)
	}
	if acked.Val() < int64(e.wait.WaitReplicas) {
		return ErrNotConfirmed
	}
	return nil
}
