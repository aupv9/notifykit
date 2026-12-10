package notifykit

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Error is implemented by every error the package returns for a request
// or reports for a subscription: *APIError, *ConnectionError and
// *ProtocolError.
//
//	var nkErr notifykit.Error
//	if errors.As(err, &nkErr) { … }
type Error interface {
	error
	notifyKitError()
}

// ErrClosed is returned by [Subscription.Next] after the subscription was
// closed without an error (by [Subscription.Close] or its context).
var ErrClosed = errors.New("notifykit: subscription closed")

// APIError is an error status from the server.
type APIError struct {
	// Status is the HTTP status code.
	Status int
	// Code is the machine-readable `error` field of the body
	// (invalid_notification, forbidden_tenant, unauthorized, not_found, …),
	// or http_<status> when the body isn't NotifyKit's (a proxy answered).
	Code string
	// Message is the human-readable detail.
	Message string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("notifykit: %d %s: %s", e.Status, e.Code, e.Message)
}

func (*APIError) notifyKitError() {}

// Retryable reports whether the same request may succeed later: 408, 429
// and 5xx.
func (e *APIError) Retryable() bool {
	switch e.Status {
	case http.StatusRequestTimeout, http.StatusTooManyRequests,
		http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

// ConnectionError means no answer: the connection failed, broke, timed
// out, or (for subscriptions) went silent.
type ConnectionError struct {
	// Op is what failed, e.g. "POST /v1/notifications" or "stream".
	Op string
	// Timeout is set when the attempt ran out of time.
	Timeout bool
	Err     error
}

func (e *ConnectionError) Error() string {
	return fmt.Sprintf("notifykit: %s: %v", e.Op, e.Err)
}

func (e *ConnectionError) Unwrap() error { return e.Err }

func (*ConnectionError) notifyKitError() {}

// ProtocolError is an answer the client can't understand. Retrying won't
// help.
type ProtocolError struct {
	Msg string
	Err error
}

func (e *ProtocolError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("notifykit: %s: %v", e.Msg, e.Err)
	}
	return "notifykit: " + e.Msg
}

func (e *ProtocolError) Unwrap() error { return e.Err }

func (*ProtocolError) notifyKitError() {}

// readAPIError reads `{"error", "message"}` from an error response.
func readAPIError(response *http.Response) *APIError {
	raw, _ := io.ReadAll(io.LimitReader(response.Body, 64<<10))
	var body struct {
		Error   *string `json:"error"`
		Message *string `json:"message"`
	}
	if json.Unmarshal(raw, &body) == nil && body.Error != nil {
		message := *body.Error
		if body.Message != nil {
			message = *body.Message
		}
		return &APIError{Status: response.StatusCode, Code: *body.Error, Message: message}
	}
	message := strings.TrimSpace(string(raw))
	if len(message) > 200 {
		message = message[:200]
	}
	if message == "" {
		message = http.StatusText(response.StatusCode)
	}
	return &APIError{
		Status:  response.StatusCode,
		Code:    fmt.Sprintf("http_%d", response.StatusCode),
		Message: message,
	}
}

const retryAfterMax = 60 * time.Second

// parseRetryAfter reads seconds or an HTTP date; false when absent or bad.
func parseRetryAfter(value string) (time.Duration, bool) {
	if value == "" {
		return 0, false
	}
	var delay time.Duration
	if seconds, err := parseSeconds(value); err == nil {
		delay = seconds
	} else if at, err := http.ParseTime(value); err == nil {
		delay = time.Until(at)
	} else {
		return 0, false
	}
	if delay < 0 {
		return 0, false
	}
	return min(delay, retryAfterMax), true
}

func parseSeconds(value string) (time.Duration, error) {
	seconds, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
	if err != nil {
		return 0, err
	}
	if seconds != seconds { // NaN
		return 0, strconv.ErrSyntax
	}
	seconds = min(max(seconds, 0), retryAfterMax.Seconds())
	return time.Duration(seconds * float64(time.Second)), nil
}
