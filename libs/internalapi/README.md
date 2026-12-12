# libs/internalapi

How the orchestrator reaches the steps a service owns (ADR-0039): plain HTTP/JSON, one POST per business step, a shared signing key. No mesh, no gRPC, no gateway.

- **`token.go`**: the service token, `<key id>.<claims>.<HMAC-SHA256>`. Claims are the calling service, the audience (the service the token is for), issue and expiry; a token lives one minute by default and never longer than five. A `KeyRing` holds the current key and previous keys that only verify, so a key rotates without a window of refused calls. Any bad token is the same `ErrUnauthorized` (a wrong signature, an unknown key id, an expired token and a wrong audience look alike).
- **`internalapi.go`**: the headers that carry the identity of one run of one activity (`X-Flow-Workflow-Id`, `-Run-Id`, `-Activity-Id`, `X-Actor-Id`). The service builds its `eventflow.Flow` from them, so `eventflow.Run`'s transaction, stored result and lock stay inside the service and a retried call gets the first answer.
- **`client.go`**: a pooled client with a timeout (20 s, below the activities' 30 s) and a response cap. `Call` turns the answer into the error an activity returns: 2xx decodes; `422 step_failed` is a retryable `ApplicationError` carrying the reason; 401/403 and 5xx and network errors are retryable; any other 4xx is the non-retryable rejection the flows already use (`eventflow.Fail`, so `eventflow.Decode` gives the API the original status and code).
- **`server/`**: `RequireToken` (a gin middleware) and `Handle`, which turns a step into a handler (decode, flow identity, actor and trace, run, map the error; an unexpected error is a 500 without its text).

Configuration is in `libs/config` (`INTERNAL_API_*`). `go test -race ./...` needs no Docker.
