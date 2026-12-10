// Package fake is an in-memory CRM that implements connector.Connector.
// BatchUpsert is idempotent on the canonical record id: a repeated call updates
// the same record and never inserts a second one. Faults are deterministic.
package fake

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/Shubhamsk1/crm-sync-engine/internal/clock"
	"github.com/Shubhamsk1/crm-sync-engine/internal/connector"
)

// Fault controls the next calls. SetFault resets the call counter and does
// not clear stored records. Call numbers are 1-based and count Fetch and
// BatchUpsert together, in the order they enter the critical section.
type Fault struct {
	Latency        time.Duration
	FailCall       int
	FailKind       connector.Kind
	RetryAfter     time.Duration
	DailyExhausted bool
	ResetAt        time.Time
	CrashAfter     int // that call is stored, then the CRM dies
}

// Counters are per process, not per connection.
type Counters struct {
	Fetch         int
	BatchUpsert   int
	Subscribe     int
	VerifyWebhook int
	Refresh       int
	RateLimited   int
	Unavailable   int
	Records       int
}

type record struct {
	rec connector.ExternalRecord
}

type subscription struct {
	id     string
	secret string
	object connector.ObjectType
}

// CRM is safe for concurrent use.
type CRM struct {
	mu       sync.Mutex
	provider connector.Provider
	caps     connector.Capabilities
	clock    clock.Clock
	fault    Fault
	call     int
	dead     bool
	records  map[string]*record // connection|object|recordID
	subs     map[string]subscription
	counters Counters
	subSeq   int
}

func New(p connector.Provider) *CRM {
	return NewWithClock(p, clock.System())
}

func NewWithClock(p connector.Provider, clk clock.Clock) *CRM {
	if clk == nil {
		clk = clock.System()
	}
	return &CRM{
		provider: p,
		caps:     connector.DefaultCapabilities(p),
		clock:    clk,
		records:  make(map[string]*record),
		subs:     make(map[string]subscription),
	}
}

func (c *CRM) SetFault(f Fault) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fault = f
	c.call = 0
	c.dead = false
}

func (c *CRM) Snapshot() Counters {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counters.Records = len(c.records)
	return c.counters
}

func (c *CRM) Provider() connector.Provider { return c.provider }

func (c *CRM) Capabilities(ctx context.Context, _ connector.Connection) (connector.Capabilities, error) {
	if err := ctx.Err(); err != nil {
		return connector.Capabilities{}, err
	}
	return c.caps, nil
}

func (c *CRM) Fetch(ctx context.Context, req connector.FetchRequest) (connector.FetchPage, error) {
	if err := c.before(ctx, "fetch"); err != nil {
		return connector.FetchPage{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counters.Fetch++
	if err := c.failLocked("fetch"); err != nil {
		return connector.FetchPage{}, err
	}
	limit := req.Limit
	if limit <= 0 {
		limit = 50
	}
	offset := 0
	if req.Cursor != "" {
		n, err := strconv.Atoi(req.Cursor)
		if err != nil {
			return connector.FetchPage{}, connector.Validation(c.provider, "fetch", "cursor")
		}
		offset = n
	}
	var all []connector.ExternalRecord
	prefix := keyPrefix(req.Connection.ID, req.Object)
	for k, rec := range c.records {
		if len(k) < len(prefix) || k[:len(prefix)] != prefix {
			continue
		}
		if !req.UpdatedSince.IsZero() && rec.rec.SourceUpdatedAt.Before(req.UpdatedSince) {
			continue
		}
		all = append(all, filterFields(rec.rec, req.Fields))
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].SourceUpdatedAt.Equal(all[j].SourceUpdatedAt) {
			return all[i].CorrelationID < all[j].CorrelationID
		}
		return all[i].SourceUpdatedAt.Before(all[j].SourceUpdatedAt)
	})
	if offset > len(all) {
		offset = len(all)
	}
	end := offset + limit
	if end > len(all) {
		end = len(all)
	}
	page := all[offset:end]
	done := end >= len(all)
	next := ""
	if !done {
		next = strconv.Itoa(end)
	}
	return connector.FetchPage{Records: page, NextCursor: next, Done: done}, nil
}

func (c *CRM) BatchUpsert(ctx context.Context, req connector.BatchUpsertRequest) (connector.BatchUpsertResult, error) {
	if err := c.before(ctx, "upsert"); err != nil {
		return connector.BatchUpsertResult{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counters.BatchUpsert++
	if c.caps.MaxBatchSize > 0 && len(req.Records) > c.caps.MaxBatchSize {
		return connector.BatchUpsertResult{}, connector.Validation(c.provider, "upsert", "batch exceeds MaxBatchSize")
	}
	if err := c.failLocked("upsert"); err != nil {
		return connector.BatchUpsertResult{}, err
	}
	crashThis := c.fault.CrashAfter > 0 && c.call == c.fault.CrashAfter
	now := c.clock.Now().UTC()
	out := connector.BatchUpsertResult{Items: make([]connector.ItemResult, 0, len(req.Records))}
	for _, in := range req.Records {
		k := recordKey(req.Connection.ID, req.Object, in.RecordID)
		existing, ok := c.records[k]
		ext := in.ExternalID
		if ok && existing.rec.ExternalID != "" {
			ext = existing.rec.ExternalID
		}
		if ext == "" {
			ext = "ext-" + in.RecordID.String()
		}
		fields := map[string]any{}
		for fk, fv := range in.Fields {
			fields[fk] = fv
		}
		raw, _ := json.Marshal(fields)
		c.records[k] = &record{rec: connector.ExternalRecord{
			ExternalID:      ext,
			CorrelationID:   in.RecordID.String(),
			SourceUpdatedAt: now,
			Fields:          fields,
			Raw:             raw,
		}}
		out.Items = append(out.Items, connector.ItemResult{RecordID: in.RecordID, ExternalID: ext})
	}
	c.counters.Records = len(c.records)
	if crashThis {
		c.dead = true
		c.counters.Unavailable++
		return out, connector.Unavailable(c.provider, "upsert", errors.New("crm crashed after apply"))
	}
	return out, nil
}

func (c *CRM) Subscribe(ctx context.Context, req connector.SubscribeRequest) (connector.Subscription, error) {
	if err := ctx.Err(); err != nil {
		return connector.Subscription{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counters.Subscribe++
	c.subSeq++
	id := fmt.Sprintf("sub-%d", c.subSeq)
	c.subs[subKey(req.Connection.ID, req.Object)] = subscription{id: id, secret: req.Secret, object: req.Object}
	return connector.Subscription{ProviderSubscriptionID: id}, nil
}

func (c *CRM) VerifyWebhook(ctx context.Context, req connector.WebhookRequest) ([]connector.InboundEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counters.VerifyWebhook++
	var events []connector.InboundEvent
	if err := json.Unmarshal(req.Body, &events); err != nil {
		return nil, connector.Validation(c.provider, "webhook", "body")
	}
	if len(events) == 0 {
		return nil, connector.Validation(c.provider, "webhook", "empty batch")
	}
	secret := req.Headers.Get("X-Fake-Secret")
	for _, sub := range c.subs {
		if subtle.ConstantTimeCompare([]byte(sub.secret), []byte(secret)) == 1 {
			return events, nil
		}
	}
	return nil, connector.Permanent(c.provider, "webhook", 401, "bad_signature")
}

func (c *CRM) Refresh(ctx context.Context, _ connector.Connection, cred connector.Credential) (connector.Credential, error) {
	if err := ctx.Err(); err != nil {
		return connector.Credential{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.counters.Refresh++
	cred.AccessToken = "refreshed-" + cred.AccessToken
	if cred.ExpiresAt.IsZero() {
		cred.ExpiresAt = c.clock.Now().Add(time.Hour)
	} else {
		cred.ExpiresAt = cred.ExpiresAt.Add(time.Hour)
	}
	return cred, nil
}

func (c *CRM) before(ctx context.Context, _ string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	latency := c.fault.Latency
	c.mu.Unlock()
	if latency <= 0 {
		return nil
	}
	timer := time.NewTimer(latency)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// failLocked runs under c.mu. It counts the call, then maybe fails it.
// A crash-after call returns nil so the caller can persist, then die.
func (c *CRM) failLocked(op string) error {
	if c.dead {
		c.counters.Unavailable++
		return connector.Unavailable(c.provider, op, errors.New("crm is dead"))
	}
	c.call++
	n := c.call
	f := c.fault
	if f.CrashAfter > 0 && n > f.CrashAfter {
		c.dead = true
		c.counters.Unavailable++
		return connector.Unavailable(c.provider, op, errors.New("crm is dead"))
	}
	if f.FailCall > 0 && n == f.FailCall {
		return c.injectLocked(op, f)
	}
	return nil
}

func (c *CRM) injectLocked(op string, f Fault) error {
	switch f.FailKind {
	case connector.KindRateLimited, "":
		c.counters.RateLimited++
		err := connector.RateLimited(c.provider, op, f.RetryAfter)
		err.DailyExhausted = f.DailyExhausted
		err.ResetAt = f.ResetAt
		return err
	case connector.KindUnavailable:
		c.counters.Unavailable++
		return connector.Unavailable(c.provider, op, errors.New("injected 5xx"))
	default:
		c.counters.Unavailable++
		return &connector.Error{Kind: f.FailKind, Provider: c.provider, Op: op, Status: 500}
	}
}

func keyPrefix(conn uuid.UUID, object connector.ObjectType) string {
	return conn.String() + "|" + string(object) + "|"
}

func recordKey(conn uuid.UUID, object connector.ObjectType, id uuid.UUID) string {
	return keyPrefix(conn, object) + id.String()
}

func subKey(conn uuid.UUID, object connector.ObjectType) string {
	return conn.String() + "|" + string(object)
}

func filterFields(in connector.ExternalRecord, fields []string) connector.ExternalRecord {
	if len(fields) == 0 {
		return in
	}
	keep := map[string]any{}
	for _, name := range fields {
		if v, ok := in.Fields[name]; ok {
			keep[name] = v
		}
	}
	in.Fields = keep
	return in
}
