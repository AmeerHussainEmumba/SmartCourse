package testenv

import (
	"context"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/network"
)

// SetupRedis starts a fresh Redis alone, for a test that needs no Postgres.
func SetupRedis(t *testing.T) *redis.Client {
	t.Helper()
	ctx := context.Background()
	c, err := tcredis.Run(ctx, "redis:7-alpine", tcredis.WithSnapshotting(0, 0))
	if err != nil {
		t.Fatalf("start redis container: %v", err)
	}
	t.Cleanup(func() { _ = c.Terminate(context.Background()) })
	return connectRedis(t, ctx, c)
}

// SetupRedisWithStandby starts a Redis and a standby replicating it, as the auth
// Redis runs (WAIT 1 needs a replica). It returns a client of the primary and a
// function that stops the standby, so a test can see an unconfirmed delete.
func SetupRedisWithStandby(t *testing.T) (primary *redis.Client, stopStandby func()) {
	t.Helper()
	client, s := startRedisPair(t)
	return client, func() {
		stop := 5 * time.Second
		_ = s.Stop(context.Background(), &stop)
	}
}

// SetupRedisWithPausableStandby is SetupRedisWithStandby with a standby that is
// frozen (docker pause) instead of stopped: the primary still counts it as an
// attached replica, with the last offset it acknowledged before the pause, as
// a standby that hangs or loses its network does. pauseStandby returns the
// function that unpauses it (also run at cleanup).
func SetupRedisWithPausableStandby(t *testing.T) (primary *redis.Client, pauseStandby func() (unpause func())) {
	t.Helper()
	client, s := startRedisPair(t)
	return client, func() func() {
		id := s.GetContainerID()
		if out, err := exec.Command("docker", "pause", id).CombinedOutput(); err != nil {
			t.Fatalf("docker pause the standby: %v: %s", err, out)
		}
		var once sync.Once
		unpause := func() {
			once.Do(func() {
				if out, err := exec.Command("docker", "unpause", id).CombinedOutput(); err != nil {
					t.Errorf("docker unpause the standby: %v: %s", err, out)
				}
			})
		}
		t.Cleanup(unpause)
		return unpause
	}
}

// startRedisPair starts a primary and a standby replicating it and waits until
// the standby acknowledges writes.
func startRedisPair(t *testing.T) (*redis.Client, *tcredis.RedisContainer) {
	t.Helper()
	ctx := context.Background()
	nw, err := network.New(ctx)
	if err != nil {
		t.Fatalf("create network: %v", err)
	}
	t.Cleanup(func() { _ = nw.Remove(context.Background()) })
	p, err := tcredis.Run(ctx, "redis:7-alpine", network.WithNetwork([]string{"primary"}, nw))
	if err != nil {
		t.Fatalf("start redis primary: %v", err)
	}
	t.Cleanup(func() { _ = p.Terminate(context.Background()) })
	s, err := tcredis.Run(ctx, "redis:7-alpine", network.WithNetwork([]string{"standby"}, nw),
		testcontainers.WithCmd("redis-server", "--replicaof", "primary", "6379"))
	if err != nil {
		t.Fatalf("start redis standby: %v", err)
	}
	t.Cleanup(func() { _ = s.Terminate(context.Background()) })
	client := connectRedis(t, ctx, p)
	// Wait until the standby is online and acknowledging, or WAIT would count 0.
	deadline := time.Now().Add(30 * time.Second)
	for {
		_ = client.Set(ctx, "testenv:standby-probe", "1", time.Minute).Err()
		if n, _ := client.Do(ctx, "wait", 1, 200).Int(); n == 1 {
			break
		}
		if time.Now().After(deadline) {
			info, _ := client.Info(ctx, "replication").Result()
			t.Fatalf("the standby did not attach: %s", info)
		}
		time.Sleep(200 * time.Millisecond)
	}
	return client, s
}

func connectRedis(t *testing.T, ctx context.Context, c *tcredis.RedisContainer) *redis.Client {
	t.Helper()
	addr, err := c.ConnectionString(ctx)
	if err != nil {
		t.Fatalf("redis connection string: %v", err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: trimRedisScheme(addr)})
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping redis: %v", err)
	}
	return rdb
}
