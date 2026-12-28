// Command loadtest measures the main positive flows of a running SmartCourse
// stack through its public HTTP API: signup (with activation), login, course
// publishing, enrollment, completing a lesson and completing a course.
//
// Each flow runs through ramp-up stages of target operations per minute (an
// open model: arrivals do not wait for earlier operations). For every stage it
// records the API latency, the end-to-end time of the asynchronous flows (until
// the public API shows the work done), errors, and the served rate, then prints
// a summary table and writes the raw results as JSON. See README.md.
//
// It creates accounts with a random per-run password and refuses to run
// against anything but loopback unless LOADTEST_ALLOW=1, and outside
// APP_ENV=development.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"time"
)

type config struct {
	IdentityURL, CourseURL, MailpitURL string
	AdminEmail, AdminPassword          string
	Flows                              []string
	Stages                             map[string][]int
	StageDur, Drain, OpTimeout         time.Duration
	AsyncWait, Poll                    time.Duration
	MaxInflight                        int
	StopErrPct                         float64
	Students, Courses, Lessons         int
	Instructors, LoginUsers            int
	SetupConcurrency                   int
	MailSample                         float64
	Out                                string
	Allow                              bool
}

var defaultStages = map[string]string{
	"signup":   "30,60,120,240,480,960",
	"login":    "60,120,240,480,960,1920",
	"publish":  "6,12,24,48,96,192",
	"enroll":   "60,120,240,480,960,1920,3840",
	"lesson":   "120,240,480,960,1920,3840,7680",
	"complete": "60,120,240,480,960,1920",
}

var allFlows = []string{"signup", "login", "publish", "enroll", "lesson", "complete"}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func parseRates(s string) ([]int, error) {
	var out []int
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		n, err := strconv.Atoi(p)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("bad rate %q", p)
		}
		out = append(out, n)
	}
	return out, nil
}

func loadConfig() (config, error) {
	var c config
	fs := flag.NewFlagSet("loadtest", flag.ContinueOnError)
	fs.StringVar(&c.IdentityURL, "identity", env("IDENTITY_URL", "http://localhost:8090"), "identity-api base URL")
	fs.StringVar(&c.CourseURL, "course", env("COURSE_URL", "http://localhost:8091"), "course-api base URL")
	fs.StringVar(&c.MailpitURL, "mailpit", env("MAILPIT_URL", "http://localhost:8025"), "Mailpit base URL")
	fs.StringVar(&c.AdminEmail, "admin-email", env("LOADTEST_ADMIN_EMAIL", "admin@smartcourse.local"), "existing admin (identity-admin creates it)")
	flows := fs.String("flows", strings.Join(allFlows, ","), "flows to run, in this order: "+strings.Join(allFlows, ","))
	stageStr := map[string]*string{}
	for _, f := range allFlows {
		stageStr[f] = fs.String("stages-"+f, defaultStages[f], "target ops/min of each "+f+" stage")
	}
	fs.DurationVar(&c.StageDur, "stage", 30*time.Second, "duration of each stage")
	fs.DurationVar(&c.Drain, "drain", 95*time.Second, "how long a stage's operations may finish after it ends")
	fs.DurationVar(&c.OpTimeout, "op-timeout", 90*time.Second, "bound on one operation")
	fs.DurationVar(&c.AsyncWait, "async-wait", 60*time.Second, "bound on waiting for one asynchronous step")
	fs.DurationVar(&c.Poll, "poll", 100*time.Millisecond, "poll interval of status reads (sets the end-to-end resolution)")
	fs.IntVar(&c.MaxInflight, "max-inflight", 400, "operations in flight at once; arrivals beyond it are dropped and counted")
	fs.Float64Var(&c.StopErrPct, "stop-err-pct", 10, "stop a flow after a stage with more errors or drops than this percent")
	fs.IntVar(&c.Students, "students", 150, "students prepared in setup")
	fs.IntVar(&c.Courses, "courses", 20, "published courses prepared in setup")
	fs.IntVar(&c.Lessons, "lessons", 6, "lessons per course")
	fs.IntVar(&c.Instructors, "instructors", 4, "instructors prepared in setup")
	fs.IntVar(&c.LoginUsers, "login-users", 40, "accounts used only by the login flow")
	fs.IntVar(&c.SetupConcurrency, "setup-concurrency", 8, "parallelism of the untimed setup")
	fs.Float64Var(&c.MailSample, "mail-sample", 0.2, "share of operations whose notification mail is waited for (0 disables)")
	fs.StringVar(&c.Out, "out", "loadtest-results.json", "where the JSON results go")
	if err := fs.Parse(os.Args[1:]); err != nil {
		return c, err
	}
	c.AdminPassword = os.Getenv("LOADTEST_ADMIN_PASSWORD")
	if c.AdminPassword == "" {
		return c, fmt.Errorf("LOADTEST_ADMIN_PASSWORD is not set (the password of -admin-email; `make loadtest` passes SEED_ADMIN_PASSWORD's default)")
	}
	c.Allow = os.Getenv("LOADTEST_ALLOW") == "1"
	c.Stages = map[string][]int{}
	for _, f := range allFlows {
		r, err := parseRates(*stageStr[f])
		if err != nil {
			return c, fmt.Errorf("-stages-%s: %w", f, err)
		}
		c.Stages[f] = r
	}
	for _, f := range strings.Split(*flows, ",") {
		f = strings.TrimSpace(f)
		if _, ok := defaultStages[f]; !ok {
			return c, fmt.Errorf("unknown flow %q", f)
		}
		c.Flows = append(c.Flows, f)
	}
	if c.Lessons < 2 {
		return c, fmt.Errorf("-lessons must be at least 2")
	}
	return c, nil
}

func isLoopback(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	h := u.Hostname()
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

type flowReport struct {
	Flow        string        `json:"flow"`
	Primary     string        `json:"primary_metric"`
	API         string        `json:"api_metric"`
	E2E         string        `json:"e2e_metric"`
	Stages      []stageResult `json:"stages"`
	Sustainable int           `json:"sustainable_target_ops_per_min"`
	SustainedAt float64       `json:"sustainable_served_ops_per_min"`
	Knee        string        `json:"knee,omitempty"`
}

type report struct {
	Started  time.Time    `json:"started"`
	Host     hostInfo     `json:"host"`
	Settings config       `json:"settings"`
	SetupS   float64      `json:"setup_s"`
	Flows    []flowReport `json:"flows"`
}

type hostInfo struct {
	OS, Arch string
	CPUs     int
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		fmt.Fprintln(os.Stderr, "loadtest:", err)
		os.Exit(2)
	}
	if e := os.Getenv("APP_ENV"); e != "" && e != "development" {
		fmt.Fprintln(os.Stderr, "loadtest: refusing to run: APP_ENV is", e, "(it creates throwaway accounts; development only)")
		os.Exit(1)
	}
	if !cfg.Allow {
		for _, u := range []string{cfg.IdentityURL, cfg.CourseURL, cfg.MailpitURL} {
			if !isLoopback(u) {
				fmt.Fprintln(os.Stderr, "loadtest: refusing a non-loopback target", u, "(set LOADTEST_ALLOW=1 only for a disposable environment)")
				os.Exit(1)
			}
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	w := &world{
		cfg:      cfg,
		identity: newClient(cfg.IdentityURL, 30*time.Second),
		course:   newClient(cfg.CourseURL, 30*time.Second),
		mail:     newMailpit(cfg.MailpitURL, cfg.Poll),
		probes:   newProbes(cfg.MailSample, 64),
		log:      os.Stderr,
		secret:   "Lt!" + randomHex(12),
		runID:    strconv.FormatInt(time.Now().Unix()%1_000_000, 36) + randomHex(2),
	}
	rep := report{Started: time.Now(), Host: hostInfo{OS: runtime.GOOS, Arch: runtime.GOARCH, CPUs: runtime.NumCPU()}, Settings: cfg}
	rep.Settings.AdminPassword = ""

	for _, base := range []string{cfg.IdentityURL, cfg.CourseURL} {
		if err := waitReady(ctx, base); err != nil {
			fmt.Fprintln(os.Stderr, "loadtest:", err)
			os.Exit(1)
		}
	}
	fmt.Fprintf(os.Stderr, "run %s: setup (%d instructors, %d students, %d login users, %d courses x %d lessons)\n",
		w.runID, cfg.Instructors, cfg.Students, cfg.LoginUsers, cfg.Courses, cfg.Lessons)
	t0 := time.Now()
	if err := w.setupPools(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "loadtest: setup:", err)
		os.Exit(1)
	}
	rep.SetupS = time.Since(t0).Seconds()
	go w.keepTokensFresh(ctx, 9*time.Minute)

	opts := runOpts{stageDur: cfg.StageDur, drain: cfg.Drain, maxInflight: cfg.MaxInflight, opTimeout: cfg.OpTimeout, stopErrPct: cfg.StopErrPct}
	byName := map[string]*flow{}
	for _, f := range w.flows() {
		byName[f.name] = f
	}
	for _, name := range cfg.Flows {
		f := byName[name]
		if ctx.Err() != nil {
			break
		}
		fmt.Fprintf(os.Stderr, "flow %s: stages %v ops/min, %s each\n", f.name, f.stages, cfg.StageDur)
		if f.setup != nil {
			if err := f.setup(ctx, f.total(cfg.StageDur)); err != nil {
				fmt.Fprintf(os.Stderr, "  [%s] setup failed: %v\n", f.name, err)
				continue
			}
		}
		stages := f.run(ctx, opts, os.Stderr)
		// The sampled mail probes of this flow finish before the next flow loads
		// the stack; they belong to their stage's numbers.
		waitTimeout(&w.probes.wg, cfg.AsyncWait+5*time.Second)
		f.refreshProbes(stages)
		fr := flowReport{Flow: f.name, Primary: f.primary, API: f.api, E2E: f.e2e, Stages: stages}
		s, k := verdict(fr.Stages, f.primary)
		if s != nil {
			fr.Sustainable, fr.SustainedAt = s.TargetPerMin, s.AchievedPerMin
		}
		if k != nil {
			fr.Knee = fmt.Sprintf("stage %d (%d/min): %s", k.Stage, k.TargetPerMin, k.Why)
		}
		rep.Flows = append(rep.Flows, fr)
	}

	printReport(os.Stdout, rep)
	if b, err := json.MarshalIndent(rep, "", "  "); err == nil {
		if err := os.WriteFile(cfg.Out, b, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "loadtest: write results:", err)
		} else {
			fmt.Fprintln(os.Stderr, "results written to", cfg.Out)
		}
	}
}

func waitReady(ctx context.Context, base string) error {
	c := newClient(base, 5*time.Second)
	deadline := time.Now().Add(2 * time.Minute)
	for {
		_, _, err := c.do(ctx, req{method: http.MethodGet, path: "/health/ready"})
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%s is not ready: %w", base, err)
		}
		if err := sleepCtx(ctx, time.Second); err != nil {
			return err
		}
	}
}
