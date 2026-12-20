package harness

import (
	"context"
	"io"
	"net"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// AuthRedisPair is an auth Redis as production runs it: a primary and a
// standby replicating it, so AUTH_REDIS_WAIT_REPLICAS=1 has a replica to wait
// for. The services reach it through a TCP proxy (Addr), the stand-in for the
// address a failover moves (a Sentinel-managed name or a virtual IP): Failover
// kills the primary, promotes the standby and points the proxy at it, so the
// binaries keep their configuration and reconnect as they would in production.
//
// Use it with Options.AuthRedisAddr = pair.Addr.
type AuthRedisPair struct {
	Addr    string        // the proxy: what REDIS_AUTH_ADDR names
	Primary *redis.Client // direct clients, for the scenario's own reads
	Standby *redis.Client

	primary, standby testcontainers.Container
	standbyAddr      string
	proxy            *tcpProxy
}

// StartAuthRedisPair starts the pair and the proxy; t.Cleanup removes them.
func StartAuthRedisPair(t testing.TB) *AuthRedisPair {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	nw, err := network.New(ctx)
	if err != nil {
		t.Fatalf("auth redis network: %v", err)
	}
	t.Cleanup(func() { _ = nw.Remove(context.Background()) })
	start := func(alias string, cmd ...string) (testcontainers.Container, string) {
		req := testcontainers.ContainerRequest{
			Image: "redis:7-alpine", ExposedPorts: []string{"6379/tcp"},
			Networks: []string{nw.Name}, NetworkAliases: map[string][]string{nw.Name: {alias}},
			WaitingFor: wait.ForLog("Ready to accept connections").WithStartupTimeout(time.Minute),
		}
		if len(cmd) > 0 {
			req.Cmd = cmd
		}
		c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{ContainerRequest: req, Started: true})
		if c != nil {
			t.Cleanup(func() { _ = c.Terminate(context.Background()) })
		}
		if err != nil {
			t.Fatalf("start auth redis %s: %v", alias, err)
		}
		ep, err := c.PortEndpoint(ctx, "6379/tcp", "")
		if err != nil {
			t.Fatalf("auth redis %s endpoint: %v", alias, err)
		}
		return c, ep
	}
	p := &AuthRedisPair{}
	var primaryAddr string
	p.primary, primaryAddr = start("auth-primary", "redis-server", "--save", "", "--appendonly", "no")
	p.standby, p.standbyAddr = start("auth-standby", "redis-server", "--save", "", "--appendonly", "no", "--replicaof", "auth-primary", "6379")
	p.Primary = redis.NewClient(&redis.Options{Addr: primaryAddr})
	p.Standby = redis.NewClient(&redis.Options{Addr: p.standbyAddr})
	t.Cleanup(func() { _ = p.Primary.Close(); _ = p.Standby.Close() })
	// WAIT counts only a standby that is attached and acknowledging.
	Eventually(t, time.Minute, "the auth redis standby to attach", func() error {
		_ = p.Primary.Set(ctx, "e2e:standby-probe", "1", time.Minute).Err()
		if n, _ := p.Primary.Do(ctx, "wait", 1, 200).Int(); n != 1 {
			return Errf("WAIT 1 acknowledged by %d replicas", n)
		}
		return nil
	})
	p.proxy, err = newTCPProxy(primaryAddr)
	if err != nil {
		t.Fatalf("auth redis proxy: %v", err)
	}
	t.Cleanup(p.proxy.Close)
	p.Addr = p.proxy.Addr()
	return p
}

// Failover is the loss of the primary: it is killed (no shutdown, nothing more
// replicated), the standby is promoted (REPLICAOF NO ONE) and the proxy sends
// every new connection to it, closing the ones still open to the primary.
func (p *AuthRedisPair) Failover(t testing.TB) {
	t.Helper()
	ctx := context.Background()
	zero := time.Duration(0)
	if err := p.primary.Stop(ctx, &zero); err != nil {
		t.Fatalf("kill the auth redis primary: %v", err)
	}
	if err := p.Standby.Do(ctx, "replicaof", "no", "one").Err(); err != nil {
		t.Fatalf("promote the auth redis standby: %v", err)
	}
	p.proxy.Switch(p.standbyAddr)
}

// PauseStandby freezes the standby (docker pause): it stays attached but
// acknowledges nothing, so every WAIT 1 on the primary times out. The returned
// function unpauses it (also run by t.Cleanup, so a failed test does not leave
// it frozen); calling it twice is harmless.
func (p *AuthRedisPair) PauseStandby(t testing.TB) (unpause func()) {
	t.Helper()
	id := p.standby.GetContainerID()
	if out, err := exec.Command("docker", "pause", id).CombinedOutput(); err != nil {
		t.Fatalf("docker pause the auth redis standby: %v: %s", err, out)
	}
	var once sync.Once
	unpause = func() {
		once.Do(func() {
			if out, err := exec.Command("docker", "unpause", id).CombinedOutput(); err != nil {
				t.Errorf("docker unpause the auth redis standby: %v: %s", err, out)
			}
		})
	}
	t.Cleanup(unpause)
	return unpause
}

// tcpProxy forwards every accepted connection to the current target. Switch
// changes the target and closes the connections to the old one.
type tcpProxy struct {
	ln net.Listener

	mu     sync.Mutex
	target string
	conns  map[net.Conn]struct{}
}

func newTCPProxy(target string) (*tcpProxy, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &tcpProxy{ln: ln, target: target, conns: map[net.Conn]struct{}{}}
	go p.serve()
	return p, nil
}

func (p *tcpProxy) Addr() string { return p.ln.Addr().String() }

func (p *tcpProxy) serve() {
	for {
		in, err := p.ln.Accept()
		if err != nil {
			return
		}
		go p.handle(in)
	}
}

func (p *tcpProxy) handle(in net.Conn) {
	p.mu.Lock()
	target := p.target
	p.mu.Unlock()
	out, err := net.DialTimeout("tcp", target, 5*time.Second)
	if err != nil {
		_ = in.Close()
		return
	}
	p.mu.Lock()
	p.conns[in], p.conns[out] = struct{}{}, struct{}{}
	p.mu.Unlock()
	done := make(chan struct{}, 2)
	pipe := func(dst, src net.Conn) {
		_, _ = io.Copy(dst, src) // ends when either side closes (or Switch closes both)
		done <- struct{}{}
	}
	go pipe(out, in)
	go pipe(in, out)
	<-done
	_ = in.Close()
	_ = out.Close()
	p.mu.Lock()
	delete(p.conns, in)
	delete(p.conns, out)
	p.mu.Unlock()
}

// Switch points new connections at target and drops the open ones.
func (p *tcpProxy) Switch(target string) {
	p.mu.Lock()
	p.target = target
	conns := p.conns
	p.conns = map[net.Conn]struct{}{}
	p.mu.Unlock()
	for c := range conns {
		_ = c.Close()
	}
}

// Close stops the proxy and drops every connection.
func (p *tcpProxy) Close() {
	_ = p.ln.Close()
	p.Switch("")
}
