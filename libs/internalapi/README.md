# libs/internalapi

How the orchestrator reaches the steps a service owns (ADR-0039): plain HTTP/JSON, one POST per business step, a signing key per service (the orchestrator holds every one, a service only its own), an allowed-issuer check, and a token bound to its request (method, path, SHA-256 of the body), so a token captured in flight authorizes that one call only. A step that refuses with a status the client reads as transport (401, 403, 408, 423, 425, 429) is answered as a final 409 keeping its code. No mesh, no gRPC, no gateway.

- **`token/token.go`** (re-exported by `token_alias.go`): the service token, `<key id>.<claims>.<HMAC-SHA256>`. Claims are the calling service, the audience (the service the token is for), issue and expiry; a token lives one minute by default and never longer than five. A `KeyRing` holds the current key and previous keys that only verify, so a key rotates without a window of refused calls. Any bad token is the same `ErrUnauthorized` (a wrong signature, an unknown key id, an expired token and a wrong audience look alike).
- **`internalapi.go`**: the headers that carry the identity of one run of one activity (`X-Flow-Workflow-Id`, `-Run-Id`, `-Activity-Id`, `X-Flow-Step` (the activity type, part of every event id), `X-Actor-Id`). The service builds its `step.Flow` (`libs/eventflow/step`) from them, so `step.Run`'s transaction, stored result and lock stay inside the service and a retried call gets the first answer.
- **`client.go`**: a pooled client with a timeout (20 s, below the activities' 30 s) and a response cap. `Call` turns the answer into the error an activity returns: 2xx decodes; 408, 423, 425 and 429 are retryable ("not now"); `422 step_failed` is a retryable `ApplicationError` carrying the reason; 401/403 log an ERROR with `alert=true` (a key is wrong) and stay retryable, so a half-done flow finishes once the key is fixed; 5xx and network errors are retryable; any other 4xx, 409 included, is the final, non-retryable rejection the flows already use (`eventflow.Fail`, so `eventflow.Decode` gives the API the original status and code).
- **`server/`**: `RequireToken` (a gin middleware) and `Handle`, which turns a step into a handler (decode, flow identity, actor and trace, run, map the error; an unexpected error is a 500 without its text).

Configuration is in `libs/config` (`INTERNAL_API_*`). `go test -race ./...` needs no Docker.

## Packages

- `token`: the request-bound service token (Signer, Verifier, Binding, KeyRing); no Temporal dependency. The root re-exports its names.
- `server`: steps that change data (`Handle` runs them under `step.Run`'s stored result); links eventflow.
- `plain`: the token check and a JSON handler for read-only steps, answering `{"Result": ...}`; no Temporal dependency (analytics-api and notification-worker use it, to keep their link graphs small).
