package gateway

import (
	"bytes"
	"encoding/json"
	"errors"

	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}
type Request struct {
	Model       string    `json:"model"`
	Messages    []Message `json:"messages"`
	MaxTokens   int       `json:"max_tokens"`
	Temperature *float64  `json:"temperature,omitempty"`
	Stream      bool      `json:"stream"`
}

func parse(body []byte, model string) (Request, int, error) {
	var req Request
	bad := errors.New("unsupported chat request")
	if !utf8.Valid(body) || decode(bytes.NewReader(body), &req) != nil || req.Model != model ||
		len(req.Messages) < 1 || len(req.Messages) > 32 || req.MaxTokens < 1 || req.MaxTokens > 4096 ||
		(req.Temperature != nil && (*req.Temperature < 0 || *req.Temperature > 2)) {
		return req, 0, bad
	}
	// Charge a deterministic reservation, independent of provider tokenizers.
	units := req.MaxTokens
	for i, m := range req.Messages {
		if strings.TrimSpace(m.Content) == "" || !(m.Role == "user" || m.Role == "assistant" || (i == 0 && m.Role == "system")) {
			return req, 0, bad
		}
		units += len(m.Content) + 8
	}
	if req.Messages[len(req.Messages)-1].Role != "user" {
		return req, 0, bad
	}
	return req, units, nil
}
func (g *Gateway) eligible(r Request, opt string) bool {
	return g.cfg.CacheEntries > 0 && opt == "use" && !r.Stream && len(r.Messages) == 1 &&
		r.Messages[0].Role == "user" && r.Temperature != nil && *r.Temperature == 0 &&
		g.prompts[r.Messages[0].Content]
}

// Fixed-point credits avoid denying a request exactly on a refill boundary.
// Rates are bounded in config and elapsed time is clamped to one minute.
const credit int64 = int64(time.Minute)

type account struct {
	mu              sync.Mutex
	tenant          Tenant
	requests, units int64
	active          int
	last            time.Time
}

func newAccount(t Tenant, now time.Time) *account {
	return &account{tenant: t, requests: int64(t.RPM) * credit, units: int64(t.Units) * credit, last: now}
}

// Both buckets and the concurrency slot are acquired together, or none are.
func (a *account) admit(cost int, now time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if now.After(a.last) {
		elapsed := int64(min(now.Sub(a.last), time.Minute))
		a.last = now
		a.requests = min(int64(a.tenant.RPM)*credit, a.requests+int64(a.tenant.RPM)*elapsed)
		a.units = min(int64(a.tenant.Units)*credit, a.units+int64(a.tenant.Units)*elapsed)
	}
	if a.active >= a.tenant.Concurrent || a.requests < credit || a.units < int64(cost)*credit {
		return false
	}
	a.active++
	a.requests -= credit
	a.units -= int64(cost) * credit
	return true
}
func (a *account) release() { a.mu.Lock(); a.active--; a.mu.Unlock() }

// Canonical JSON is also the exact wire payload. Reordering chat messages
// changes the key. A missing temperature is not equivalent to zero.
func canonical(r Request) []byte { b, _ := json.Marshal(r); return b }
