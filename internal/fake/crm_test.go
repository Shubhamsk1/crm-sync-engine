package fake

import (
	"context"
	"sync"
	"testing"

	"github.com/google/uuid"

	"github.com/Shubhamsk1/crm-sync-engine/internal/connector"
	"github.com/Shubhamsk1/crm-sync-engine/internal/connector/contracttest"
)

func TestContract(t *testing.T) {
	contracttest.Run(t, contracttest.Harness{
		New: func() connector.Connector { return New(connector.ProviderHubSpot) },
		ApplyFault: func(c connector.Connector, f contracttest.Fault) {
			c.(*CRM).SetFault(Fault{
				Latency: f.Latency, FailCall: f.FailCall, FailKind: f.Kind,
				RetryAfter: f.RetryAfter, CrashAfter: f.CrashAfter,
			})
		},
	})
}

func TestCountersAndRace(t *testing.T) {
	c := New(connector.ProviderSalesforce)
	cn := connector.Connection{ID: uuid.New(), TenantID: uuid.New(), Provider: connector.ProviderSalesforce, ExternalAccount: "org"}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := c.BatchUpsert(context.Background(), connector.BatchUpsertRequest{
				Connection: cn,
				Object:     connector.ObjectContact,
				Records:    []connector.UpsertRecord{{RecordID: uuid.New(), Fields: map[string]any{"email": "a@example.test"}}},
			})
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	snap := c.Snapshot()
	if snap.BatchUpsert != 20 || snap.Records != 20 {
		t.Fatalf("counters: %+v", snap)
	}
}

func TestPipedriveRejectsBatch(t *testing.T) {
	c := New(connector.ProviderPipedrive)
	_, err := c.BatchUpsert(context.Background(), connector.BatchUpsertRequest{
		Connection: connector.Connection{ID: uuid.New(), Provider: connector.ProviderPipedrive},
		Object:     connector.ObjectContact,
		Records: []connector.UpsertRecord{
			{RecordID: uuid.New()},
			{RecordID: uuid.New()},
		},
	})
	ce, ok := connector.AsError(err)
	if !ok || ce.Kind != connector.KindValidation {
		t.Fatalf("got %v", err)
	}
}
