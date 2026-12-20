
## Summary (latencies in ms as p50 / p95 / p99; throughput in ops/min)

| Flow | API latency, lowest stage | E2E, lowest stage | API latency at sustainable | E2E at sustainable | Sustainable (target -> served) | Knee |
|---|---|---|---|---|---|---|
| signup | 6 / 35 / 35 | 1218 / 1991 / 1991 | 8 / 112 / 298 | 1098 / 1897 / 2384 | 60 -> 59 | stage 3 (120/min): p95 above the latency limit |
| login | 171 / 293 / 296 | (sync) | 91 / 266 / 507 | (sync) | 120 -> 120 | stage 3 (240/min): errors >= 1% |
| publish | 25 / 43 / 43 | 129 / 250 / 250 | 9 / 28 / 50 | 116 / 233 / 382 | 48 -> 48 | stage 5 (96/min): p95 above the latency limit |
| enroll | 89 / 519 / 749 | 89 / 519 / 752 | 136 / 496 / 777 | 137 / 497 / 778 | 480 -> 480 | stage 5 (960/min): p95 above the latency limit |
| lesson | 6 / 36 / 103 | (sync) | 4 / 17 / 57 | (sync) | 960 -> 960 | stage 5 (1920/min): errors >= 1% |

### signup (primary metric signup.e2e)

| Stage | Target/min | Served/min | OK | Failed | Dropped | Err % | signup.register_api p50/p95/p99 | signup.e2e p50/p95/p99 | Pass | Errors | Retries |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 30 | 30 | 15 | 0 | 0 | 0.0 | 6 / 35 / 35 | 1218 / 1991 / 1991 | yes |  |  |
| 2 | 60 | 59 | 30 | 0 | 0 | 0.0 | 8 / 112 / 298 | 1098 / 1897 / 2384 | yes |  |  |
| 3 | 120 | 117 | 60 | 0 | 0 | 0.0 | 196 / 706 / 881 | 2519 / 6912 / 7769 | no: p95 above the latency limit |  |  |
| 4 | 240 | 137 | 100 | 20 | 0 | 16.7 | 670 / 1107 / 1387 | 9660 / 15402 / 16896 | no: errors >= 1% | 503:temporarily_unavailable=20 |  |

| Stage | Metric | n | p50 / p95 / p99 ms |
|---|---|---|---|
| 1 | signup.confirm_api | 15 | 228 / 401 / 401 |
| 1 | signup.link_mail | 15 | 755 / 1459 / 1459 |
| 1 | signup.welcome_mail | 2 | 2470 / 2587 / 2587 |
| 2 | signup.confirm_api | 30 | 297 / 498 / 499 |
| 2 | signup.link_mail | 30 | 570 / 1173 / 1405 |
| 2 | signup.welcome_mail | 6 | 3791 / 7067 / 7067 |
| 3 | signup.confirm_api | 60 | 820 / 4240 / 4660 |
| 3 | signup.link_mail | 60 | 770 / 1717 / 2125 |
| 3 | signup.welcome_mail | 13 | 6889 / 7411 / 7411 |
| 4 | signup.confirm_api | 120 | 5266 / 8084 / 11208 |
| 4 | signup.link_mail | 120 | 1138 / 1886 / 2141 |
| 4 | signup.welcome_mail | 16 | 10742 / 15947 / 15947 |

### login (primary metric login.api)

| Stage | Target/min | Served/min | OK | Failed | Dropped | Err % | login.api p50/p95/p99 | login.api p50/p95/p99 | Pass | Errors | Retries |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 60 | 60 | 30 | 0 | 0 | 0.0 | 171 / 293 / 296 | 171 / 293 / 296 | yes |  |  |
| 2 | 120 | 120 | 60 | 0 | 0 | 0.0 | 91 / 266 / 507 | 91 / 266 / 507 | yes |  |  |
| 3 | 240 | 164 | 92 | 28 | 0 | 23.3 | 5211 / 6655 / 7177 | 5211 / 6655 / 7177 | no: errors >= 1% | 503:temporarily_unavailable=28 |  |

### publish (primary metric publish.e2e)

| Stage | Target/min | Served/min | OK | Failed | Dropped | Err % | publish.api p50/p95/p99 | publish.e2e p50/p95/p99 | Pass | Errors | Retries |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 6 | 6 | 3 | 0 | 0 | 0.0 | 25 / 43 / 43 | 129 / 250 / 250 | yes |  |  |
| 2 | 12 | 12 | 6 | 0 | 0 | 0.0 | 15 / 21 / 21 | 126 / 352 / 352 | yes |  |  |
| 3 | 24 | 24 | 12 | 0 | 0 | 0.0 | 18 / 154 / 154 | 123 / 489 / 489 | yes |  |  |
| 4 | 48 | 48 | 24 | 0 | 0 | 0.0 | 9 / 28 / 50 | 116 / 233 / 382 | yes |  |  |
| 5 | 96 | 96 | 48 | 0 | 0 | 0.0 | 16 / 111 / 223 | 235 / 674 / 1024 | no: p95 above the latency limit |  |  |
| 6 | 192 | 192 | 96 | 0 | 0 | 0.0 | 7 / 31 / 77 | 117 / 422 / 684 | yes |  |  |

| Stage | Metric | n | p50 / p95 / p99 ms |
|---|---|---|---|
| 1 | publish.authoring | 3 | 61 / 83 / 83 |
| 2 | publish.authoring | 6 | 33 / 48 / 48 |
| 2 | publish.mail | 2 | 1216 / 1713 / 1713 |
| 3 | publish.authoring | 12 | 44 / 448 / 448 |
| 3 | publish.mail | 5 | 1960 / 4360 / 4360 |
| 4 | publish.authoring | 24 | 30 / 72 / 252 |
| 4 | publish.mail | 4 | 2999 / 7246 / 7246 |
| 5 | publish.authoring | 48 | 47 / 431 / 537 |
| 5 | publish.mail | 5 | 5415 / 6878 / 6878 |
| 6 | publish.authoring | 96 | 25 / 122 / 291 |
| 6 | publish.mail | 20 | 5721 / 6734 / 7446 |

### enroll (primary metric enroll.e2e)

| Stage | Target/min | Served/min | OK | Failed | Dropped | Err % | enroll.api p50/p95/p99 | enroll.e2e p50/p95/p99 | Pass | Errors | Retries |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 60 | 60 | 30 | 0 | 0 | 0.0 | 89 / 519 / 749 | 89 / 519 / 752 | yes |  |  |
| 2 | 120 | 120 | 60 | 0 | 0 | 0.0 | 67 / 250 / 527 | 67 / 251 / 527 | yes |  |  |
| 3 | 240 | 237 | 120 | 0 | 0 | 0.0 | 107 / 399 / 571 | 107 / 399 / 572 | yes |  |  |
| 4 | 480 | 480 | 240 | 0 | 0 | 0.0 | 136 / 496 / 777 | 137 / 497 / 778 | yes |  |  |
| 5 | 960 | 955 | 480 | 0 | 0 | 0.0 | 257 / 2252 / 2730 | 257 / 2252 / 2730 | no: p95 above the latency limit |  |  |
| 6 | 1920 | 709 | 804 | 0 | 156 | 0.0 | 5045 / 5786 / 6491 | 18222 / 36171 / 38760 | no: in-flight cap reached (requests dropped) |  | enroll_202=2002 enroll_503=152 |

| Stage | Metric | n | p50 / p95 / p99 ms |
|---|---|---|---|
| 1 | enroll.mail | 4 | 1788 / 2548 / 2548 |
| 2 | enroll.mail | 11 | 3343 / 6574 / 6574 |
| 3 | enroll.mail | 29 | 2643 / 6134 / 6390 |
| 4 | enroll.mail | 48 | 4404 / 6900 / 7767 |
| 5 | enroll.mail | 88 | 5539 / 7729 / 8794 |
| 6 | enroll.mail | 132 | 48856 / 61606 / 62449 |

### lesson (primary metric lesson.api)

| Stage | Target/min | Served/min | OK | Failed | Dropped | Err % | lesson.api p50/p95/p99 | lesson.api p50/p95/p99 | Pass | Errors | Retries |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 120 | 120 | 60 | 0 | 0 | 0.0 | 6 / 36 / 103 | 6 / 36 / 103 | yes |  |  |
| 2 | 240 | 240 | 120 | 0 | 0 | 0.0 | 6 / 13 / 24 | 6 / 13 / 24 | yes |  |  |
| 3 | 480 | 480 | 240 | 0 | 0 | 0.0 | 5 / 23 / 60 | 5 / 23 / 60 | yes |  |  |
| 4 | 960 | 960 | 480 | 0 | 0 | 0.0 | 4 / 17 / 57 | 4 / 17 / 57 | yes |  |  |
| 5 | 1920 | 1792 | 896 | 64 | 0 | 6.7 | 4 / 10 / 25 | 4 / 10 / 25 | no: errors >= 1% | 401:unauthorized=64 |  |
| 6 | 3840 | 2550 | 1275 | 645 | 0 | 33.6 | 2 / 6 / 13 | 2 / 6 / 13 | no: errors >= 1% | 401:unauthorized=645 |  |

Setup took 139 s.
