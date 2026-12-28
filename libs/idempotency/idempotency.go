// Package idempotency implements RFC §15.1 / §8.1 step 2: a request carrying
// an Idempotency-Key header executes at most once per (key, user, endpoint);
// a retry gets the stored response back instead of a second execution.
//
// State lives in the calling service's own idempotency_keys table (today
// course.idempotency_keys, migrations/course/000008); the table name is
// unqualified, so the connection's search_path selects the service's table.
// Ownership of a key is decided by one atomic INSERT ... ON CONFLICT, so ten
// concurrent requests with the same key run the handler once: one request
// owns the key, the rest see it in progress (409) or, once it finishes,
// completed (replay).
//
// Only 2xx responses are stored, byte for byte (an empty or non-JSON body
// included) with their Content-Type and Location headers; a replay is the
// response the first call returned. A rejected request (4xx) made no change, and
// a 5xx may have made a partial one; in both cases the key is released so the
// client's retry runs the handler again, exactly as it would without a key.
package idempotency

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"gorm.io/gorm"

	apperrors "github.com/AmeerHussainEmumba/SmartCourse/libs/errors"
	"github.com/AmeerHussainEmumba/SmartCourse/libs/httpx"
)

const (
	// Header is the request header carrying the client's key.
	Header = "Idempotency-Key"
	// ReplayedHeader is set to "true" on a response served from storage.
	ReplayedHeader = "Idempotent-Replayed"

	// TTL is how long a stored response stays replayable (RFC §15.2: 24 h).
	TTL = 24 * time.Hour
	// DefaultLease is how long an in_progress row blocks other requests
	// before it is treated as abandoned (the owner crashed). It is longer than
	// the longest request timeout (DR-022: 120 s).
	DefaultLease = 3 * time.Minute

	maxKeyLen = 255
	// maxStoredBody bounds the response kept for replay. A larger response is
	// not stored and its key is released.
	maxStoredBody = 1 << 20
)

var (
	ErrKeyInvalid = apperrors.New(http.StatusBadRequest, "idempotency_key_invalid",
		"Idempotency-Key must be 1 to 255 printable ASCII characters.")
	ErrKeyReused = apperrors.New(http.StatusUnprocessableEntity, "idempotency_key_reused",
		"This Idempotency-Key was already used with a different request.")
	ErrInProgress = apperrors.New(http.StatusConflict, "idempotency_request_in_progress",
		"A request with this Idempotency-Key is still being processed.")
)

// Options configure Middleware. The zero value is usable except for UserID.
type Options struct {
	// UserID returns the authenticated caller. Keys are scoped per user, so a
	// request without a user is not subject to idempotency handling.
	UserID func(c *gin.Context) (uuid.UUID, bool)
	// Lease overrides DefaultLease.
	Lease time.Duration
}

// Middleware returns gin middleware to install after authentication on the
// write routes that should honour Idempotency-Key. A request without the
// header passes straight through.
func Middleware(db *gorm.DB, opts Options) gin.HandlerFunc {
	lease := opts.Lease
	if lease <= 0 {
		lease = DefaultLease
	}
	s := &store{db: db, lease: lease}
	return func(c *gin.Context) {
		vals := c.Request.Header.Values(Header)
		if len(vals) == 0 {
			c.Next()
			return
		}
		if len(vals) != 1 || !validKey(vals[0]) {
			httpx.Fail(c, ErrKeyInvalid)
			return
		}
		userID, ok := opts.UserID(c)
		if !ok {
			c.Next()
			return
		}
		key := vals[0]
		endpoint := c.Request.Method + " " + c.FullPath()

		body, err := io.ReadAll(c.Request.Body)
		if err != nil {
			var tooBig *http.MaxBytesError
			if errors.As(err, &tooBig) {
				c.AbortWithStatusJSON(http.StatusRequestEntityTooLarge, gin.H{"code": "PAYLOAD_TOO_LARGE", "message": "request body too large"})
				return
			}
			httpx.Fail(c, apperrors.ErrValidation.Wrap(err))
			return
		}
		c.Request.Body = io.NopCloser(bytes.NewReader(body))
		hash := requestHash(c.Request.Method, c.Request.URL.Path, c.Request.URL.RawQuery, body)

		// A row can vanish between the claim attempt and the read (a failed
		// owner releases it), so a few rounds are allowed before giving up.
		for attempt := 0; attempt < 3; attempt++ {
			claim, err := s.claim(c.Request.Context(), key, userID, endpoint, hash)
			if err != nil {
				httpx.Fail(c, err)
				return
			}
			if claim.owned {
				s.run(c, key, userID, endpoint, claim.createdAt)
				return
			}
			rec, found, err := s.load(c.Request.Context(), key, userID, endpoint)
			if err != nil {
				httpx.Fail(c, err)
				return
			}
			if !found {
				continue
			}
			switch {
			case !bytes.Equal(rec.RequestHash, hash):
				httpx.Fail(c, ErrKeyReused)
			case rec.State == "completed" && rec.ResponseStatus != nil:
				replay(c, rec)
			default:
				c.Header("Retry-After", "1")
				httpx.Fail(c, ErrInProgress)
			}
			return
		}
		c.Header("Retry-After", "1")
		httpx.Fail(c, ErrInProgress)
	}
}

// PruneExpired deletes, up to limit, keys older than TTL (a key lives 24 hours
// from created_at; the worker's scheduled job). Batched so one tick never holds
// a long lock. It returns the rows removed.
func PruneExpired(ctx context.Context, db *gorm.DB, limit int) (int64, error) {
	res := db.WithContext(ctx).Exec(`DELETE FROM idempotency_keys WHERE ctid IN (
		SELECT ctid FROM idempotency_keys WHERE created_at < now() - make_interval(secs => ?) LIMIT ?)`, TTL.Seconds(), limit)
	return res.RowsAffected, res.Error
}

// replayedHeaders are the response headers stored and replayed with the body.
var replayedHeaders = []string{"Content-Type", "Location"}

// replay writes the stored response.
func replay(c *gin.Context, rec record) {
	body := rec.ResponseRaw
	var hdr map[string]string
	if len(rec.ResponseHeaders) > 0 {
		_ = json.Unmarshal(rec.ResponseHeaders, &hdr)
	}
	if hdr["Content-Type"] == "" && len(body) > 0 {
		if hdr == nil {
			hdr = map[string]string{}
		}
		hdr["Content-Type"] = "application/json; charset=utf-8"
	}
	for k, v := range hdr {
		c.Header(k, v)
	}
	c.Header(ReplayedHeader, "true")
	c.Status(*rec.ResponseStatus)
	if len(body) > 0 {
		_, _ = c.Writer.Write(body)
	} else {
		c.Writer.WriteHeaderNow()
	}
	c.Abort()
}

func validKey(k string) bool {
	if k == "" || len(k) > maxKeyLen {
		return false
	}
	for i := 0; i < len(k); i++ {
		if k[i] < 0x21 || k[i] > 0x7e {
			return false
		}
	}
	return true
}

func requestHash(method, path, query string, body []byte) []byte {
	h := sha256.New()
	for _, p := range []string{method, path, query} {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	h.Write(body)
	return h.Sum(nil)
}

type store struct {
	db    *gorm.DB
	lease time.Duration
}

type claim struct {
	owned     bool
	createdAt time.Time
}

// claim tries to become the owner of the key. It succeeds when no row exists,
// the row has expired, or its in_progress owner is older than the lease.
func (s *store) claim(ctx context.Context, key string, userID uuid.UUID, endpoint string, hash []byte) (claim, error) {
	var created []time.Time
	err := s.db.WithContext(ctx).Raw(`
		INSERT INTO idempotency_keys (key, user_id, endpoint, request_hash, state, created_at)
		VALUES (?, ?, ?, ?, 'in_progress', now())
		ON CONFLICT (key, user_id, endpoint) DO UPDATE
		   SET request_hash = EXCLUDED.request_hash, state = 'in_progress',
		       response_status = NULL, response_raw = NULL, response_headers = NULL,
		       created_at = now()
		 WHERE idempotency_keys.created_at < now() - make_interval(secs => ?)
		    OR (idempotency_keys.state = 'in_progress'
		        AND idempotency_keys.created_at < now() - make_interval(secs => ?))
		RETURNING created_at`,
		key, userID, endpoint, hash, TTL.Seconds(), s.lease.Seconds()).Scan(&created).Error
	if err != nil {
		return claim{}, apperrors.ErrInternal.Wrap(err)
	}
	if len(created) == 0 {
		return claim{}, nil
	}
	return claim{owned: true, createdAt: created[0]}, nil
}

type record struct {
	RequestHash     []byte
	State           string
	ResponseStatus  *int
	ResponseRaw     []byte
	ResponseHeaders []byte
}

func (s *store) load(ctx context.Context, key string, userID uuid.UUID, endpoint string) (record, bool, error) {
	var recs []record
	err := s.db.WithContext(ctx).Raw(`
		SELECT request_hash, state, response_status, response_raw, response_headers
		  FROM idempotency_keys WHERE key = ? AND user_id = ? AND endpoint = ?`,
		key, userID, endpoint).Scan(&recs).Error
	if err != nil {
		return record{}, false, apperrors.ErrInternal.Wrap(err)
	}
	if len(recs) == 0 {
		return record{}, false, nil
	}
	return recs[0], true, nil
}

// run executes the handler as the key's owner and records or releases the key.
func (s *store) run(c *gin.Context, key string, userID uuid.UUID, endpoint string, createdAt time.Time) {
	rec := &recorder{ResponseWriter: c.Writer}
	c.Writer = rec

	finished := false
	defer func() {
		// Bookkeeping must survive a client that hung up and a handler that
		// panicked; the original request context may already be cancelled.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(c.Request.Context()), 5*time.Second)
		defer cancel()
		if finished && s.storable(rec) {
			err := s.completeWithRetry(ctx, key, userID, endpoint, createdAt, rec)
			if err == nil {
				return
			}
			if errors.Is(err, errLostOwnership) {
				// No row matched: the lease ran out and another request
				// claimed the key (or it was pruned). That request owns it
				// now, so there is nothing to retry or release.
				slog.ErrorContext(ctx, "idempotency: lost ownership of the key; the response was not stored",
					slog.String("endpoint", endpoint), slog.Duration("lease", s.lease))
				return
			}
			// The handler succeeded, so its change is committed. Releasing
			// the key would let a retry run it again (a second course). The
			// key stays in_progress instead: a retry gets 409 until the
			// lease ends, then may claim the key and run the handler.
			slog.ErrorContext(ctx, "idempotency: could not store the response; the key stays in progress until its lease ends",
				slog.String("endpoint", endpoint), slog.Duration("lease", s.lease), slog.Any("error", err))
			return
		}
		_ = s.release(ctx, key, userID, endpoint, createdAt)
	}()
	c.Next()
	finished = true
}

func (s *store) storable(r *recorder) bool {
	return r.Status() >= 200 && r.Status() < 300 && !r.overflow
}

// completeAttempts and completeBackoff bound how complete is retried: three
// tries, 100 ms then 200 ms apart, well inside the 5 s bookkeeping context.
const (
	completeAttempts = 3
	completeBackoff  = 100 * time.Millisecond
)

// errLostOwnership is complete's error when no row matched: the key is no
// longer this request's in_progress row (another request claimed it after
// the lease, or it was pruned). It is not retried.
var errLostOwnership = errors.New("idempotency: lost ownership of the key")

// completeWithRetry calls complete up to completeAttempts times, doubling the
// wait between tries, and stops early when ctx ends or the key was lost.
func (s *store) completeWithRetry(ctx context.Context, key string, userID uuid.UUID, endpoint string, createdAt time.Time, r *recorder) error {
	wait := completeBackoff
	var err error
	for attempt := 1; ; attempt++ {
		err = s.complete(ctx, key, userID, endpoint, createdAt, r)
		if err == nil || errors.Is(err, errLostOwnership) || attempt == completeAttempts {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(err, ctx.Err())
		case <-time.After(wait):
		}
		wait *= 2
	}
}

func (s *store) complete(ctx context.Context, key string, userID uuid.UUID, endpoint string, createdAt time.Time, r *recorder) error {
	hdr := map[string]string{}
	for _, k := range replayedHeaders {
		if v := r.Header().Get(k); v != "" {
			hdr[k] = v
		}
	}
	hdrJSON, err := json.Marshal(hdr)
	if err != nil {
		return err
	}
	// A non-nil slice, so an empty body is stored as '' and not NULL.
	res := s.db.WithContext(ctx).Exec(`
		UPDATE idempotency_keys
		   SET state = 'completed', response_status = ?, response_raw = ?, response_headers = ?::jsonb
		 WHERE key = ? AND user_id = ? AND endpoint = ? AND state = 'in_progress' AND created_at = ?`,
		r.Status(), append([]byte{}, r.buf.Bytes()...), string(hdrJSON), key, userID, endpoint, createdAt)
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return errLostOwnership
	}
	return nil
}

// release deletes the key only if this request still owns it.
func (s *store) release(ctx context.Context, key string, userID uuid.UUID, endpoint string, createdAt time.Time) error {
	return s.db.WithContext(ctx).Exec(`
		DELETE FROM idempotency_keys
		 WHERE key = ? AND user_id = ? AND endpoint = ? AND state = 'in_progress' AND created_at = ?`,
		key, userID, endpoint, createdAt).Error
}

// recorder tees the response body so it can be stored after the handler runs.
type recorder struct {
	gin.ResponseWriter
	buf      bytes.Buffer
	overflow bool
}

func (r *recorder) Write(b []byte) (int, error) {
	if !r.overflow {
		if r.buf.Len()+len(b) > maxStoredBody {
			r.overflow = true
		} else {
			r.buf.Write(b)
		}
	}
	return r.ResponseWriter.Write(b)
}

func (r *recorder) WriteString(s string) (int, error) { return r.Write([]byte(s)) }
