# tools/loadtest

A re-runnable load harness for the main positive flows, driven only through the
public HTTP API (plus Mailpit, where the local stack delivers mail). Standard
library only, like `tools/seed`. Results and their reading are in
[`docs/perf/README.md`](../../docs/perf/README.md).

```
make loadtest-up        # compose project scperf + this overlay, migrations, first admin
make loadtest           # setup, then every flow; Markdown tables on stdout, JSON in loadtest-results.json
make loadtest-down      # removes the scperf project and its volumes
```

`make loadtest LOADTEST_ARGS='-flows login,enroll -stage 20s -stages-login 120,480,1920'`
runs a subset. `go run ./tools/loadtest -h` lists every flag.

## What it measures

The calls that start a workflow follow the 202 contract (ADR-0048, PR #77): they
answer `202 Accepted` at once with a `Location`, and the harness polls that
status read (`200` with pending, then the final state, or rejected/failed with a
reason) every `-poll`. The API metric is the time to the 202; the end-to-end
metric includes the polls. A rejected or failed status is an error, classed by
its reason. A 503 on the starting POST is sent again with the same id (it joins
the same run) and counted in Retries; pending polls are counted there too.

| Flow | One operation | API metric | End-to-end metric (done as the public API shows it) |
|---|---|---|---|
| signup | `POST /auth/register` (202), read the link from Mailpit, `POST /auth/verify-email/confirm` (always 202 `activating`, no Location), log in until it succeeds (the login is the activation's status read) | `signup.register_api`; `signup.confirm_api` (time to the confirm 202) | `signup.e2e`: register sent -> first successful login |
| login | `POST /auth/login` | `login.api` | (synchronous) |
| publish | create a course, one module, `-lessons` text lessons (`publish.authoring`), `POST /courses/{id}/publish` (202), poll its Location (`publish-status`) | `publish.api` | `publish.e2e`: publish sent -> `live` |
| enroll | `POST /enrollments` with an Idempotency-Key (202 `{id, status: pending}`), poll its Location `GET /enrollments/{id}` | `enroll.api` (time to the 202) | `enroll.e2e`: POST sent -> status `active` |
| lesson | `POST /enrollments/{id}/lessons/{key}/complete` for a lesson that is not the last: 202 `recorded`, saved in the request's transaction | `lesson.api` | (nothing to wait for: no workflow) |
| complete | the same call for the last lesson: 202 `completing` (the completion workflow starts), poll its Location `GET /enrollments/{id}/progress` | `complete.api` (time to the 202) | `complete.e2e`: POST sent -> `course_completed: true` |

Sampled side effects (`-mail-sample`, default 20% of operations): the time until
the notification mail that closes the event path (Temporal -> Kafka ->
notification-worker -> sweeper -> Asynq -> SMTP -> Mailpit) is searchable:
`signup.welcome_mail`, `publish.mail`, `enroll.mail`, `complete.mail`. Also
`signup.link_mail` (register -> verification mail readable).

## How it loads

- **Setup (untimed):** logs in as the admin, signs up `-instructors` (promoted to
  instructor), `-students` and `-login-users` through the real signup flow, and
  publishes `-courses` courses of `-lessons` lessons. The lesson and complete
  flows prepare the enrollments and earlier lessons they need (untimed). The
  setup repeats a 503 (busy argon2 slots) with a back-off; the measured flows
  never retry a failure they report. Access tokens live 15 minutes, so every
  prepared account is logged in again in the background after 9 minutes.
- **Stages:** each flow runs its `-stages-<flow>` target rates (operations per
  minute) for `-stage` each. Arrivals are open-model: one starts every
  `1/rate` whatever the earlier ones are doing, so saturation shows as latency,
  errors and drops, not as a politely lower request rate. More than
  `-max-inflight` operations at once drops the arrival (counted).
- **Drain:** after a stage, its operations may finish (`-drain`) before the next
  starts, so each stage's numbers are its own. A stage with more than
  `-stop-err-pct` errors or drops is the flow's last.
- **Knee rule:** a stage passes when errors < 1%, nothing was dropped or left
  unfinished, the served rate is at least 90% of the target, and the primary
  metric's p95 is at most max(2 x the first stage's p95, first p95 + 250 ms).
  *Sustainable* is the highest stage of the unbroken passing run from the
  bottom; the *knee* is the first stage that fails, with the reason.
- **Rate limits:** the public APIs limit registrations and logins per client IP
  (DR-022). The harness sends a new `X-Forwarded-For` address per request and
  `compose.perf.yml` sets `TRUSTED_PROXIES` on identity-api and course-api so
  they believe it: otherwise one host could only sign up 5 users a minute and
  that is all the run would measure. Per-account limits, per-address mail
  limits and the argon2 slots stay as shipped. Every load-test account logs in
  with the right password, so the failure-only login limits never apply.

## Safety

Refuses a non-loopback target unless `LOADTEST_ALLOW=1`, and any `APP_ENV`
other than `development`. Accounts are `lt-<run>-NNNNNN@loadtest.local` with a
random password generated per run and never printed. The admin password comes
from `LOADTEST_ADMIN_PASSWORD` (the Makefile passes the documented local
default). Use a disposable stack: the run leaves thousands of accounts,
courses and mails behind (`make loadtest-down` removes them).

## Resolution and limits

- End-to-end times are polled every `-poll` (100 ms): add up to that much.
- Mailpit search is part of the signup measurement (the link must be read)
  and of the mail probes; at high signup rates Mailpit itself is loaded.
- The load generator shares the laptop with the stack.

## Tests

`go test ./tools/loadtest/` covers the percentile maths, the knee rule, the
open-model runner (rate, exhaustion), the pair allocation, and the 202 polling of enroll and lesson completion against a fake server (pending, active, rejected, recorded, course completed).
