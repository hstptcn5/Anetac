# Security

Destination aliases, URLs, headers, retry policies, and timeouts are trusted configuration. Event rows cannot override the URL. This makes the SSRF boundary explicit: local/private destinations are allowed, but only an operator can configure them.

Only absolute `http` and `https` URLs without embedded credentials are accepted. TLS certificate verification is always enabled. Redirects are rejected so credentials and signatures are not forwarded to another host.

`${ENV_VAR}` references must exist. HMAC secrets and the non-loopback operational API key are read from environment variables. Anetac does not log payloads, configured secrets, authorization headers, signatures, or full response bodies. External errors are sanitized and truncated before persistence.

HMAC signs `<unix-seconds>.<raw-request-body>` using HMAC-SHA256 and sends lowercase hexadecimal as `X-Anetac-Signature: v1=...`. Receivers should enforce a timestamp tolerance and compare signatures in constant time before parsing or processing the event.

The operational server defaults to loopback. A non-loopback bind requires `server.api_key_env`; `/v1/status` and `/metrics` then require `Authorization: Bearer <key>`. Query-string credentials are unsupported. Health responses remain minimal and unauthenticated.

The SQLite database contains payloads. YAML reveals topology and secret variable names. Environment variables contain credentials. Protect all three with OS permissions, disk encryption where appropriate, and least-privilege service identities.
