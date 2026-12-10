// Package outbox will own the worker claim loop. The SQL lives in internal/store so later units can call Repository.Claim, Complete, and Reschedule.
package outbox
