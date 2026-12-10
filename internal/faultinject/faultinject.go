// Package faultinject is the chaos seam. Hooks land with the chaos test.
// Guard refuses to run when injection is configured in prod or when the
// environment is unset.
package faultinject

import "errors"

func Guard(env, inject string) error {
	if inject == "" {
		return nil
	}
	if env == "" || env == "prod" {
		return errors.New("fault injection is refused")
	}
	return nil
}
