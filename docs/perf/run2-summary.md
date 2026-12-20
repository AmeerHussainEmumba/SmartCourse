
## Summary (latencies in ms as p50 / p95 / p99; throughput in ops/min)

| Flow | API latency, lowest stage | E2E, lowest stage | API latency at sustainable | E2E at sustainable | Sustainable (target -> served) | Knee |
|---|---|---|---|---|---|---|
| publish | 7 / 30 / 104 | 112 / 352 / 567 | 7 / 30 / 104 | 112 / 352 / 567 | 192 -> 190 | stage 2 (384/min): p95 above the latency limit |
| lesson | 6 / 12 / 33 | (sync) | 2 / 63 / 216 | (sync) | 15360 -> 15360 | not reached (highest stage passed) |
| complete | 66 / 177 / 184 | 66 / 177 / 184 | 261 / 402 / 713 | 261 / 402 / 713 | 960 -> 956 | stage 6 (1920/min): errors >= 1% |

### publish (primary metric publish.e2e)

| Stage | Target/min | Served/min | OK | Failed | Dropped | Err % | publish.api p50/p95/p99 | publish.e2e p50/p95/p99 | Pass | Errors | Retries |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 192 | 190 | 96 | 0 | 0 | 0.0 | 7 / 30 / 104 | 112 / 352 / 567 | yes |  |  |
| 2 | 384 | 380 | 192 | 0 | 0 | 0.0 | 7 / 53 / 242 | 417 / 834 / 1162 | no: p95 above the latency limit |  |  |
| 3 | 768 | 746 | 384 | 0 | 0 | 0.0 | 10 / 49 / 91 | 666 / 1210 / 1567 | no: p95 above the latency limit |  |  |
| 4 | 1536 | 665 | 719 | 0 | 49 | 0.0 | 55 / 183 / 288 | 19283 / 32868 / 33809 | no: in-flight cap reached (requests dropped) |  |  |

| Stage | Metric | n | p50 / p95 / p99 ms |
|---|---|---|---|
| 1 | publish.authoring | 96 | 22 / 117 / 326 |
| 1 | publish.mail | 15 | 4446 / 7063 / 7063 |
| 2 | publish.authoring | 192 | 27 / 239 / 535 |
| 2 | publish.mail | 48 | 5146 / 7460 / 7910 |
| 3 | publish.authoring | 384 | 40 / 127 / 184 |
| 3 | publish.mail | 77 | 6029 / 8708 / 9346 |
| 4 | publish.authoring | 719 | 373 / 1521 / 1906 |
| 4 | publish.mail | 110 | 48567 / 56916 / 58122 |

### lesson (primary metric lesson.api)

| Stage | Target/min | Served/min | OK | Failed | Dropped | Err % | lesson.api p50/p95/p99 | lesson.api p50/p95/p99 | Pass | Errors | Retries |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 120 | 120 | 60 | 0 | 0 | 0.0 | 6 / 12 / 33 | 6 / 12 / 33 | yes |  |  |
| 2 | 240 | 240 | 120 | 0 | 0 | 0.0 | 6 / 13 / 25 | 6 / 13 / 25 | yes |  |  |
| 3 | 480 | 480 | 240 | 0 | 0 | 0.0 | 5 / 25 / 85 | 5 / 25 / 85 | yes |  |  |
| 4 | 960 | 960 | 480 | 0 | 0 | 0.0 | 4 / 9 / 18 | 4 / 9 / 18 | yes |  |  |
| 5 | 1920 | 1920 | 960 | 0 | 0 | 0.0 | 3 / 10 / 24 | 3 / 10 / 24 | yes |  |  |
| 6 | 3840 | 3840 | 1920 | 0 | 0 | 0.0 | 3 / 10 / 117 | 3 / 10 / 117 | yes |  |  |
| 7 | 7680 | 7680 | 3840 | 0 | 0 | 0.0 | 3 / 78 / 253 | 3 / 78 / 253 | yes |  |  |
| 8 | 15360 | 15360 | 7680 | 0 | 0 | 0.0 | 2 / 63 / 216 | 2 / 63 / 216 | yes |  |  |

### complete (primary metric complete.e2e)

| Stage | Target/min | Served/min | OK | Failed | Dropped | Err % | complete.api p50/p95/p99 | complete.e2e p50/p95/p99 | Pass | Errors | Retries |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 60 | 60 | 30 | 0 | 0 | 0.0 | 66 / 177 / 184 | 66 / 177 / 184 | yes |  |  |
| 2 | 120 | 120 | 60 | 0 | 0 | 0.0 | 50 / 115 / 162 | 50 / 115 / 162 | yes |  |  |
| 3 | 240 | 240 | 120 | 0 | 0 | 0.0 | 46 / 96 / 131 | 46 / 96 / 131 | yes |  |  |
| 4 | 480 | 480 | 240 | 0 | 0 | 0.0 | 182 / 290 / 322 | 182 / 290 / 323 | yes |  |  |
| 5 | 960 | 956 | 480 | 0 | 0 | 0.0 | 261 / 402 / 713 | 261 / 402 / 713 | yes |  | certificate_mail_missing=34 |
| 6 | 1920 | 1161 | 919 | 41 | 0 | 4.3 | 3248 / 5132 / 5218 | 3088 / 16623 / 17779 | no: errors >= 1% | 409:enrollment_not_active=41 | certificate_mail_missing=26 complete_503=843 |

| Stage | Metric | n | p50 / p95 / p99 ms |
|---|---|---|---|
| 1 | complete.mail | 6 | 3772 / 7240 / 7240 |
| 2 | complete.mail | 17 | 3745 / 6277 / 6277 |
| 3 | complete.mail | 22 | 3982 / 5935 / 6200 |
| 4 | complete.mail | 44 | 4045 / 6978 / 8493 |
| 5 | complete.mail | 61 | 20794 / 54660 / 60341 |
| 6 | complete.mail | 2 | 71143 / 72357 / 72357 |

Setup took 107 s.
