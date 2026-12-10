package connector

import (
	"errors"
	"fmt"
	"time"
)

type Kind string

const (
	KindRateLimited Kind = "rate_limited"
	KindAuthExpired Kind = "auth_expired"
	KindNotFound    Kind = "not_found"
	KindConflict    Kind = "conflict"
	KindValidation  Kind = "validation"
	KindUnavailable Kind = "unavailable"
	KindPermanent   Kind = "permanent"
)

type Error struct {
	Kind           Kind
	Provider       Provider
	Op             string
	Status         int
	ProviderCode   string
	RetryAfter     time.Duration
	DailyExhausted bool
	ResetAt        time.Time
	Err            error
}

func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	msg := fmt.Sprintf("%s %s: %s", e.Provider, e.Op, e.Kind)
	if e.Status != 0 {
		msg += fmt.Sprintf(" (%d)", e.Status)
	}
	if e.ProviderCode != "" {
		msg += " [" + e.ProviderCode + "]"
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Retryable reports whether the worker should park the row and try again.
func (e *Error) Retryable() bool {
	if e == nil {
		return false
	}
	switch e.Kind {
	case KindRateLimited, KindUnavailable, KindConflict:
		return true
	default:
		return false
	}
}

// CountsTowardDLQ is false for rate limits. A 429 is backpressure, not poison.
func (e *Error) CountsTowardDLQ() bool {
	if e == nil {
		return false
	}
	return e.Kind == KindUnavailable || e.Kind == KindConflict
}

// AsError reports err as a connector error.
func AsError(err error) (*Error, bool) {
	var target *Error
	if errors.As(err, &target) {
		return target, true
	}
	return nil, false
}

func RateLimited(p Provider, op string, after time.Duration) *Error {
	if after <= 0 {
		after = time.Second
	}
	return &Error{Kind: KindRateLimited, Provider: p, Op: op, Status: 429, RetryAfter: after}
}

func Unavailable(p Provider, op string, cause error) *Error {
	return &Error{Kind: KindUnavailable, Provider: p, Op: op, Status: 503, Err: cause}
}

func Validation(p Provider, op, msg string) *Error {
	return &Error{Kind: KindValidation, Provider: p, Op: op, Status: 400, Err: errors.New(msg)}
}

func Permanent(p Provider, op string, status int, code string) *Error {
	return &Error{Kind: KindPermanent, Provider: p, Op: op, Status: status, ProviderCode: code}
}
