package gateway

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

const MaxRequest = 64 << 10

type counters struct {
	requests, ok, quota, capacity, errors, interrupted, hits, misses, joins, bypass, retries, units atomic.Uint64
}
type Gateway struct {
	cfg      Config
	pool     *pool
	cache    *cache
	accounts map[[32]byte]*account
	admin    [32]byte
	client   *http.Client
	prompts  map[string]bool
	now      func() time.Time
	stats    counters
}

func New(c Config, env func(string) string) (*Gateway, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	g := &Gateway{cfg: c, pool: newPool(c), accounts: make(map[[32]byte]*account), prompts: map[string]bool{}, now: time.Now}
	g.cache = newCache(c, func() time.Time { return g.now() })
	admin := env("RELAY_ADMIN_KEY")
	if !validKey(admin) {
		return nil, errors.New("set RELAY_ADMIN_KEY to a unique secret of at least 16 characters")
	}
	g.admin = sha256.Sum256([]byte(admin))
	for _, t := range c.Tenants {
		raw := env(t.KeyEnv)
		key := sha256.Sum256([]byte(raw))
		if !validKey(raw) || key == g.admin || g.accounts[key] != nil {
			return nil, errors.New("missing, invalid or duplicate tenant key")
		}
		g.accounts[key] = newAccount(t, g.now())
	}
	for _, p := range c.PublicPrompts {
		g.prompts[p] = true
	}
	// No environment proxy, redirects, or forwarded credentials.
	g.client = &http.Client{Transport: &http.Transport{
		MaxIdleConnsPerHost: 128, MaxIdleConns: 256, IdleConnTimeout: 30 * time.Second, MaxResponseHeaderBytes: 32 << 10,
	}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return g, nil
}
func validKey(s string) bool {
	return len(s) >= 16 && len(s) <= 256 && !strings.ContainsAny(s, " \n\r\t")
}
func (g *Gateway) Close() { g.client.CloseIdleConnections() }
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Type", "application/json")
	if r.URL.Path == "/healthz" && r.Method == "GET" {
		io.WriteString(w, `{"live":true}`)
		return
	}
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	key := sha256.Sum256([]byte(token))
	if !ok || len(r.Header.Values("Authorization")) != 1 {
		write(w, problem(401, "unauthorized"))
		return
	}
	if r.URL.Path == "/metrics" && r.Method == "GET" && subtle.ConstantTimeCompare(key[:], g.admin[:]) == 1 {
		json.NewEncoder(w).Encode(g.snapshot())
		return
	}
	a := g.accounts[key]
	if a == nil {
		write(w, problem(401, "unauthorized"))
		return
	}
	if r.URL.Path != "/v1/chat/completions" || r.URL.RawQuery != "" {
		write(w, problem(404, "unknown_route"))
		return
	}
	if r.Method != "POST" {
		w.Header().Set("Allow", "POST")
		write(w, problem(405, "method_not_allowed"))
		return
	}
	media, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if media != "application/json" || r.Header.Get("Content-Encoding") != "" {
		write(w, problem(415, "expected_json"))
		return
	}
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxRequest))
	if err != nil {
		write(w, problem(413, "invalid_or_oversized_body"))
		return
	}
	req, units, err := parse(data, g.cfg.Model)
	if err != nil {
		write(w, problem(400, "invalid_chat_request"))
		return
	}
	g.stats.requests.Add(1)
	if !a.admit(units, g.now()) {
		g.stats.quota.Add(1)
		write(w, problem(429, "tenant_limit"))
		return
	}
	defer a.release()
	g.stats.units.Add(uint64(units))
	ctx, cancel := context.WithTimeout(r.Context(), seconds(g.cfg.DeadlineSeconds))
	defer cancel()
	body := canonical(req)
	var result response
	if g.eligible(req, r.Header.Get("X-Relay-Cache")) && len(r.Header.Values("X-Relay-Cache")) == 1 {
		k := cacheKey{a.tenant.Name, g.cfg.Revision, string(body)}
		var state string
		result, state = g.cache.do(ctx, k, func(op context.Context) response { return g.forward(op, nil, body, false) })
		w.Header().Set("X-Relay-Cache", state)
		switch state {
		case "hit":
			g.stats.hits.Add(1)
		case "miss":
			g.stats.misses.Add(1)
		case "joined":
			g.stats.joins.Add(1)
		}
	} else {
		g.stats.bypass.Add(1)
		w.Header().Set("X-Relay-Cache", "bypass")
		result = g.forward(ctx, w, body, req.Stream)
	}
	switch result.code {
	case 200:
		g.stats.ok.Add(1)
	case 503:
		g.stats.capacity.Add(1)
	default:
		g.stats.errors.Add(1)
		if result.committed {
			g.stats.interrupted.Add(1)
		}
	}
	if !result.committed {
		write(w, result)
	}
}
func write(w http.ResponseWriter, r response) {
	w.WriteHeader(r.code)
	w.Write(r.body)
}

type NodeView struct {
	Name, State   string
	Busy, Slots   int
	Calls, Failed uint64
}
type Metrics struct {
	Requests, Completed, QuotaRejected, CapacityRejected, Errors, InterruptedStreams uint64
	Hits, Misses, Joined, Bypass, Retries, ReservedUnits                             uint64
	Cached, InFlight                                                                 int
	Backends                                                                         []NodeView
}

func (g *Gateway) snapshot() Metrics {
	s := &g.stats
	m := Metrics{Requests: s.requests.Load(), Completed: s.ok.Load(), QuotaRejected: s.quota.Load(),
		CapacityRejected: s.capacity.Load(), Errors: s.errors.Load(), InterruptedStreams: s.interrupted.Load(),
		Hits: s.hits.Load(), Misses: s.misses.Load(), Joined: s.joins.Load(), Bypass: s.bypass.Load(),
		Retries: s.retries.Load(), ReservedUnits: s.units.Load()}
	g.cache.mu.Lock()
	m.Cached = g.cache.lru.Len()
	m.InFlight = len(g.cache.pending)
	g.cache.mu.Unlock()
	g.pool.mu.Lock()
	defer g.pool.mu.Unlock()
	for _, e := range g.pool.nodes {
		state := "closed"
		if g.now().Before(e.until) {
			state = "open"
		} else if !e.until.IsZero() {
			state = "half-open"
		}
		m.Backends = append(m.Backends, NodeView{e.Name, state, e.busy, e.Slots, e.calls, e.failed})
	}
	return m
}
