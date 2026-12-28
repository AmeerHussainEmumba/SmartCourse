
## Summary (latencies in ms as p50 / p95 / p99; throughput in ops/min)

| Flow | API latency, lowest stage | E2E, lowest stage | API latency at sustainable | E2E at sustainable | Sustainable (target -> served) | Knee |
|---|---|---|---|---|---|---|
| signup | 7 / 12 / 12 | 1071 / 2000 / 2000 | 75 / 349 / 485 | 1587 / 2696 / 3185 | 120 -> 116 | stage 4 (240/min): errors >= 1% |
| login | 98 / 167 / 201 | (sync) | 88 / 136 / 145 | (sync) | 240 -> 240 | stage 4 (480/min): p95 above the latency limit |
| publish | 21 / 22 / 22 | 128 / 230 / 230 | 5 / 10 / 12 | 109 / 118 / 416 | 192 -> 192 | not reached (highest stage passed) |
| enroll | 14 / 27 / 31 | 124 / 141 / 150 | 4 / 19 / 54 | 110 / 226 / 414 | 960 -> 955 | stage 6 (1920/min): p95 above the latency limit |

### signup (primary metric signup.e2e)

| Stage | Target/min | Served/min | OK | Failed | Dropped | Err % | signup.register_api p50/p95/p99 | signup.e2e p50/p95/p99 | Pass | Errors | Retries |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 30 | 30 | 15 | 0 | 0 | 0.0 | 7 / 12 / 12 | 1071 / 2000 / 2000 | yes |  | login_401_pending=15 |
| 2 | 60 | 60 | 30 | 0 | 0 | 0.0 | 3 / 38 / 59 | 1170 / 1981 / 2006 | yes |  | login_401_pending=30 |
| 3 | 120 | 116 | 60 | 0 | 0 | 0.0 | 75 / 349 / 485 | 1587 / 2696 / 3185 | yes |  | login_401_pending=59 |
| 4 | 240 | 130 | 90 | 30 | 0 | 25.0 | 823 / 1348 / 1453 | 13497 / 16929 / 17148 | no: errors >= 1% | 503:temporarily_unavailable=30 | login_401_pending=96 |

| Stage | Metric | n | p50 / p95 / p99 ms |
|---|---|---|---|
| 1 | signup.confirm_api | 15 | 118 / 141 / 141 |
| 1 | signup.link_mail | 15 | 554 / 1306 / 1306 |
| 1 | signup.welcome_mail | 5 | 3714 / 5618 / 5618 |
| 2 | signup.confirm_api | 30 | 112 / 218 / 255 |
| 2 | signup.link_mail | 30 | 626 / 1190 / 1259 |
| 2 | signup.welcome_mail | 7 | 4223 / 7132 / 7132 |
| 3 | signup.confirm_api | 60 | 254 / 614 / 818 |
| 3 | signup.link_mail | 60 | 589 / 1232 / 1715 |
| 3 | signup.welcome_mail | 9 | 4475 / 8404 / 8404 |
| 4 | signup.confirm_api | 120 | 2660 / 3660 / 3871 |
| 4 | signup.link_mail | 120 | 1300 / 2096 / 2484 |
| 4 | signup.welcome_mail | 21 | 14426 / 16805 / 17042 |

### login (primary metric login.api)

| Stage | Target/min | Served/min | OK | Failed | Dropped | Err % | login.api p50/p95/p99 | login.api p50/p95/p99 | Pass | Errors | Retries |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 60 | 60 | 30 | 0 | 0 | 0.0 | 98 / 167 / 201 | 98 / 167 / 201 | yes |  |  |
| 2 | 120 | 120 | 60 | 0 | 0 | 0.0 | 95 / 118 / 180 | 95 / 118 / 180 | yes |  |  |
| 3 | 240 | 240 | 120 | 0 | 0 | 0.0 | 88 / 136 / 145 | 88 / 136 / 145 | yes |  |  |
| 4 | 480 | 480 | 240 | 0 | 0 | 0.0 | 92 / 463 / 630 | 92 / 463 / 630 | no: p95 above the latency limit |  |  |
| 5 | 960 | 491 | 289 | 191 | 0 | 39.8 | 5281 / 6084 / 6173 | 5281 / 6084 / 6173 | no: errors >= 1% | 503:temporarily_unavailable=191 |  |

### publish (primary metric publish.e2e)

| Stage | Target/min | Served/min | OK | Failed | Dropped | Err % | publish.api p50/p95/p99 | publish.e2e p50/p95/p99 | Pass | Errors | Retries |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 6 | 6 | 3 | 0 | 0 | 0.0 | 21 / 22 / 22 | 128 / 230 / 230 | yes |  |  |
| 2 | 12 | 12 | 6 | 0 | 0 | 0.0 | 13 / 20 / 20 | 119 / 223 / 223 | yes |  |  |
| 3 | 24 | 24 | 12 | 0 | 0 | 0.0 | 8 / 18 / 18 | 115 / 127 / 127 | yes |  |  |
| 4 | 48 | 48 | 24 | 0 | 0 | 0.0 | 7 / 9 / 10 | 111 / 113 / 114 | yes |  |  |
| 5 | 96 | 96 | 48 | 0 | 0 | 0.0 | 7 / 15 / 22 | 111 / 236 / 246 | yes |  |  |
| 6 | 192 | 192 | 96 | 0 | 0 | 0.0 | 5 / 10 / 12 | 109 / 118 / 416 | yes |  |  |

| Stage | Metric | n | p50 / p95 / p99 ms |
|---|---|---|---|
| 1 | publish.authoring | 3 | 51 / 53 / 53 |
| 1 | publish.mail | 1 | 1561 / 1561 / 1561 |
| 2 | publish.authoring | 6 | 43 / 71 / 71 |
| 3 | publish.authoring | 12 | 39 / 93 / 93 |
| 3 | publish.mail | 3 | 2450 / 2835 / 2835 |
| 4 | publish.authoring | 24 | 32 / 51 / 52 |
| 4 | publish.mail | 7 | 2332 / 5950 / 5950 |
| 5 | publish.authoring | 48 | 27 / 60 / 86 |
| 5 | publish.mail | 8 | 2392 / 3339 / 3339 |
| 6 | publish.authoring | 96 | 20 / 37 / 57 |
| 6 | publish.mail | 18 | 4186 / 7829 / 7829 |

### enroll (primary metric enroll.e2e)

| Stage | Target/min | Served/min | OK | Failed | Dropped | Err % | enroll.api p50/p95/p99 | enroll.e2e p50/p95/p99 | Pass | Errors | Retries |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 60 | 60 | 30 | 0 | 0 | 0.0 | 14 / 27 / 31 | 124 / 141 / 150 | yes |  | enroll_status_pending=30 |
| 2 | 120 | 120 | 60 | 0 | 0 | 0.0 | 7 / 18 / 52 | 114 / 131 / 161 | yes |  | enroll_status_pending=60 |
| 3 | 240 | 240 | 120 | 0 | 0 | 0.0 | 7 / 15 / 24 | 114 / 127 / 145 | yes |  | enroll_status_pending=120 |
| 4 | 480 | 480 | 240 | 0 | 0 | 0.0 | 4 / 14 / 35 | 109 / 128 / 218 | yes |  | enroll_status_pending=243 |
| 5 | 960 | 955 | 480 | 0 | 0 | 0.0 | 4 / 19 / 54 | 110 / 226 / 414 | yes |  | enroll_status_pending=558 |
| 6 | 1920 | 1908 | 960 | 0 | 0 | 0.0 | 7 / 32 / 59 | 217 / 716 / 894 | no: p95 above the latency limit |  | enroll_status_pending=2361 |
| 7 | 3840 | 1248 | 1000 | 0 | 920 | 0.0 | 59 / 208 / 316 | 15465 / 23829 / 24979 | no: in-flight cap reached (requests dropped) |  | enroll_status_pending=75468 |

| Stage | Metric | n | p50 / p95 / p99 ms |
|---|---|---|---|
| 1 | enroll.mail | 7 | 2244 / 5016 / 5016 |
| 2 | enroll.mail | 15 | 3996 / 5175 / 5175 |
| 3 | enroll.mail | 12 | 3747 / 6829 / 6829 |
| 4 | enroll.mail | 53 | 4016 / 6936 / 7707 |
| 5 | enroll.mail | 100 | 4386 / 6826 / 7312 |
| 6 | enroll.mail | 203 | 6840 / 8551 / 8804 |
| 7 | enroll.mail | 152 | 34084 / 44214 / 46788 |

Setup took 97 s.
