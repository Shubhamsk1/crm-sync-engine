package connector

import (
	"errors"
	"testing"
	"time"
)

func TestHTTPCalls(t *testing.T) {
	hub := DefaultCapabilities(ProviderHubSpot)
	if got := hub.HTTPCalls(0); got != 0 {
		t.Fatalf("zero records: %d", got)
	}
	if got := hub.HTTPCalls(100); got != 1 {
		t.Fatalf("one full batch: %d", got)
	}
	if got := hub.HTTPCalls(101); got != 2 {
		t.Fatalf("overflow batch: %d", got)
	}
	pd := DefaultCapabilities(ProviderPipedrive)
	if pd.MaxBatchSize != 1 || pd.HTTPCalls(3) != 3 {
		t.Fatalf("pipedrive calls = records, got size %d calls %d", pd.MaxBatchSize, pd.HTTPCalls(3))
	}
	sf := DefaultCapabilities(ProviderSalesforce)
	if sf.MaxRatePerSec != 10 || sf.MaxBatchSize != 200 {
		t.Fatalf("salesforce ceiling drifted: %+v", sf)
	}
	if hub.MaxRatePerSec != 11 || hub.SearchRatePerSec != 5 {
		t.Fatalf("hubspot ceiling drifted: %+v", hub)
	}
}

func TestErrorPolicy(t *testing.T) {
	rl := RateLimited(ProviderHubSpot, "upsert", 2*time.Second)
	if !rl.Retryable() || rl.CountsTowardDLQ() {
		t.Fatalf("rate limit should retry and not count toward the dead letter: %+v", rl)
	}
	un := Unavailable(ProviderSalesforce, "fetch", errors.New("reset"))
	if !un.Retryable() || !un.CountsTowardDLQ() {
		t.Fatalf("unavailable should retry and count: %+v", un)
	}
	val := Validation(ProviderHubSpot, "upsert", "bad email")
	if val.Retryable() || val.CountsTowardDLQ() {
		t.Fatalf("validation is terminal and not a retry counter: %+v", val)
	}
	got, ok := AsError(val)
	if !ok || got.Kind != KindValidation {
		t.Fatalf("AsError: %v %v", got, ok)
	}
}
