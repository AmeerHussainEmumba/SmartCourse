
## Summary (latencies in ms as p50 / p95 / p99; throughput in ops/min)

| Flow | API latency, lowest stage | E2E, lowest stage | API latency at sustainable | E2E at sustainable | Sustainable (target -> served) | Knee |
|---|---|---|---|---|---|---|
| publish | 5 / 13 / 32 | 110 / 418 / 422 | 5 / 29 / 63 | 412 / 560 / 953 | 384 -> 381 | stage 3 (768/min): p95 above the latency limit |
| lesson | 6 / 17 / 30 | (sync) | 2 / 4 / 9 | (sync) | 15360 -> 15359 | not reached (highest stage passed) |
| complete | 11 / 25 / 31 | 120 / 139 / 156 | 8 / 45 / 99 | 116 / 332 / 543 | 960 -> 953 | stage 6 (1920/min): served < 90% of target rate |

### publish (primary metric publish.e2e)

| Stage | Target/min | Served/min | OK | Failed | Dropped | Err % | publish.api p50/p95/p99 | publish.e2e p50/p95/p99 | Pass | Errors | Retries |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 192 | 192 | 96 | 0 | 0 | 0.0 | 5 / 13 / 32 | 110 / 418 / 422 | yes |  |  |
| 2 | 384 | 381 | 192 | 0 | 0 | 0.0 | 5 / 29 / 63 | 412 / 560 / 953 | yes |  |  |
| 3 | 768 | 752 | 384 | 0 | 0 | 0.0 | 7 / 23 / 47 | 534 / 924 / 1137 | no: p95 above the latency limit |  |  |
| 4 | 1536 | 844 | 768 | 0 | 0 | 0.0 | 28 / 119 / 187 | 12516 / 23859 / 24342 | no: served < 90% of target rate |  |  |

| Stage | Metric | n | p50 / p95 / p99 ms |
|---|---|---|---|
| 1 | publish.authoring | 96 | 18 / 48 / 84 |
| 1 | publish.mail | 18 | 4457 / 7181 / 7181 |
| 2 | publish.authoring | 192 | 17 / 105 / 186 |
| 2 | publish.mail | 41 | 3984 / 6789 / 7006 |
| 3 | publish.authoring | 384 | 26 / 82 / 151 |
| 3 | publish.mail | 70 | 6016 / 8146 / 8544 |
| 4 | publish.authoring | 768 | 132 / 840 / 1320 |
| 4 | publish.mail | 133 | 36853 / 43799 / 44220 |

### lesson (primary metric lesson.api)

| Stage | Target/min | Served/min | OK | Failed | Dropped | Err % | lesson.api p50/p95/p99 | lesson.api p50/p95/p99 | Pass | Errors | Retries |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 120 | 120 | 60 | 0 | 0 | 0.0 | 6 / 17 / 30 | 6 / 17 / 30 | yes |  |  |
| 2 | 240 | 240 | 120 | 0 | 0 | 0.0 | 7 / 14 / 17 | 7 / 14 / 17 | yes |  |  |
| 3 | 480 | 480 | 240 | 0 | 0 | 0.0 | 7 / 12 / 21 | 7 / 12 / 21 | yes |  |  |
| 4 | 960 | 960 | 480 | 0 | 0 | 0.0 | 6 / 10 / 19 | 6 / 10 / 19 | yes |  |  |
| 5 | 1920 | 1920 | 960 | 0 | 0 | 0.0 | 5 / 9 / 16 | 5 / 9 / 16 | yes |  |  |
| 6 | 3840 | 3840 | 1920 | 0 | 0 | 0.0 | 3 / 6 / 10 | 3 / 6 / 10 | yes |  |  |
| 7 | 7680 | 7680 | 3840 | 0 | 0 | 0.0 | 2 / 5 / 11 | 2 / 5 / 11 | yes |  |  |
| 8 | 15360 | 15359 | 7680 | 0 | 0 | 0.0 | 2 / 4 / 9 | 2 / 4 / 9 | yes |  |  |

### complete (primary metric complete.e2e)

| Stage | Target/min | Served/min | OK | Failed | Dropped | Err % | complete.api p50/p95/p99 | complete.e2e p50/p95/p99 | Pass | Errors | Retries |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 60 | 60 | 30 | 0 | 0 | 0.0 | 11 / 25 / 31 | 120 / 139 / 156 | yes |  | progress_pending=30 |
| 2 | 120 | 120 | 60 | 0 | 0 | 0.0 | 10 / 21 / 74 | 121 / 137 / 199 | yes |  | progress_pending=60 |
| 3 | 240 | 240 | 120 | 0 | 0 | 0.0 | 7 / 17 / 42 | 114 / 134 / 164 | yes |  | progress_pending=121 |
| 4 | 480 | 480 | 240 | 0 | 0 | 0.0 | 6 / 25 / 44 | 114 / 220 / 258 | yes |  | progress_pending=255 |
| 5 | 960 | 953 | 480 | 0 | 0 | 0.0 | 8 / 45 / 99 | 116 / 332 / 543 | yes |  | certificate_mail_missing=41 progress_pending=629 |
| 6 | 1920 | 1128 | 960 | 0 | 0 | 0.0 | 41 / 232 / 497 | 5461 / 20213 / 21389 | no: served < 90% of target rate |  | certificate_mail_missing=48 progress_pending=38273 |

| Stage | Metric | n | p50 / p95 / p99 ms |
|---|---|---|---|
| 1 | complete.mail | 6 | 1591 / 5375 / 5375 |
| 2 | complete.mail | 3 | 4596 / 7125 / 7125 |
| 3 | complete.mail | 27 | 4460 / 7183 / 7637 |
| 4 | complete.mail | 51 | 4848 / 7097 / 10262 |
| 5 | complete.mail | 48 | 21618 / 56539 / 59684 |

Setup took 111 s.
