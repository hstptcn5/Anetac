package model

// Stable error codes are persisted and may be consumed by operational tooling.
const (
	ErrorInvalidPayloadJSON  = "invalid_payload_json"
	ErrorPayloadTooLarge     = "payload_too_large"
	ErrorDestinationNotFound = "destination_not_found"
	ErrorDestinationInvalid  = "destination_invalid"
	ErrorRequestTimeout      = "request_timeout"
	ErrorConnectionRefused   = "connection_refused"
	ErrorDNS                 = "dns_error"
	ErrorTLS                 = "tls_error"
	ErrorTransport           = "transport_error"
	ErrorRedirectRejected    = "redirect_rejected"
	ErrorHTTP3xx             = "http_3xx"
	ErrorHTTP4xx             = "http_4xx"
	ErrorHTTP408             = "http_408"
	ErrorHTTP425             = "http_425"
	ErrorHTTP429             = "http_429"
	ErrorHTTP5xx             = "http_5xx"
	ErrorRetryAfterInvalid   = "retry_after_invalid"
	ErrorAttemptsExhausted   = "attempts_exhausted"
	ErrorLeaseLost           = "lease_lost"
	ErrorDatabaseBusy        = "database_busy"
	ErrorDatabase            = "database_error"
	ErrorShutdownCancelled   = "shutdown_cancelled"
)
