package gateway

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAdmissionIsAtomic(t *testing.T) {
	now := time.Unix(0, 0)
	a := newAccount(Tenant{RPM: 100, Units: 100, Concurrent: 100}, now)
	var n atomic.Int32
	var wg sync.WaitGroup
	for range 200 {
		wg.Go(func() {
			if a.admit(10, now) {
				n.Add(1)
				a.release()
			}
		})
	}
	wg.Wait()
	if n.Load() != 10 || a.requests != 90*credit {
		t.Fatalf("got %d admissions, %v requests left", n.Load(), a.requests)
	}
	if a.admit(10, now.Add(5*time.Second)) || !a.admit(10, now.Add(6*time.Second)) {
		t.Fatal("bad refill")
	}
	a = newAccount(Tenant{RPM: 1, Units: 100, Concurrent: 2}, now)
	if !a.admit(1, now) || a.admit(1, now) || !a.admit(1, now.Add(time.Minute)) {
		t.Fatal("request limit")
	}
	if a.admit(1, now.Add(2*time.Minute)) {
		t.Fatal("active cap")
	}
}
func TestBreakerAndStaleCompletion(t *testing.T) {
	now := time.Unix(0, 0)
	p := newPool(Config{Backends: []Backend{{Slots: 2}}, FailureLimit: 1, CooldownSeconds: 2})
	old, bad := p.acquire(now, nil), p.acquire(now, nil)
	if p.acquire(now, nil) != nil {
		t.Fatal("overbooked")
	}
	p.release(bad, failure, now)
	p.release(old, success, now)
	if p.acquire(now, nil) != nil {
		t.Fatal("stale completion closed open circuit")
	}
	now = now.Add(2 * time.Second)
	probe := p.acquire(now, nil)
	if probe == nil || p.acquire(now, nil) != nil {
		t.Fatal("expected exactly one probe")
	}
	p.release(probe, failure, now)
	if p.acquire(now, nil) != nil {
		t.Fatal("failed probe did not reopen circuit")
	}
	now = now.Add(2 * time.Second)
	p.release(p.acquire(now, nil), success, now)
	if p.acquire(now, nil) == nil || p.acquire(now, nil) == nil {
		t.Fatal("did not recover")
	}
}
func TestLeastOccupiedFraction(t *testing.T) {
	p := newPool(Config{Backends: []Backend{{Name: "a", Slots: 1}, {Name: "b", Slots: 3}}})
	now := time.Now()
	for _, want := range []string{"a", "b", "b", "b"} {
		if got := p.acquire(now, nil); got == nil || got.node.Name != want {
			t.Fatal("unexpected backend")
		}
	}
	if p.acquire(now, nil) != nil {
		t.Fatal("overbooked")
	}
}
func TestCoalescingSurvivesLeaderCancellation(t *testing.T) {
	started, release := make(chan struct{}, 1), make(chan struct{})
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
			respond(w, r)
		case <-r.Context().Done():
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	leader := make(chan int, 1)
	go func() { leader <- send(ctx, g, "A", sample, "use").Code }()
	<-started
	const followers = 20
	results := make(chan *httptest.ResponseRecorder, followers)
	for range followers {
		go func() { results <- call(g, "A", sample) }()
	}
	ready := false
	for limit := time.Now().Add(4 * time.Second); time.Now().Before(limit); {
		g.cache.mu.Lock()
		for _, f := range g.cache.pending {
			ready = f.waiters == followers+1
		}
		g.cache.mu.Unlock()
		if ready {
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	code := <-leader
	close(release)
	if !ready || code == 200 {
		t.Fatalf("barrier ready %v leader status %d", ready, code)
	}
	for range followers {
		w := <-results
		if w.Code != 200 || w.Header().Get("X-Relay-Cache") != "joined" {
			t.Fatal(w)
		}
	}
	if g.snapshot().Backends[0].Calls != 1 {
		t.Fatal("duplicate call")
	}
}
func TestLastWaiterCancelsWork(t *testing.T) {
	started, aborted := make(chan struct{}), make(chan struct{})
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		close(started)
		select {
		case <-r.Context().Done():
			close(aborted)
		case <-time.After(4 * time.Second):
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { send(ctx, g, "A", sample, "use"); close(done) }()
	<-started
	cancel()
	<-done
	select {
	case <-aborted:
	case <-time.After(3 * time.Second):
		t.Fatal("leaked work")
	}
	if m := g.snapshot(); m.Cached != 0 || m.InFlight != 0 {
		t.Fatal(m)
	}
}
func TestFullPoolFailsFast(t *testing.T) {
	g := setup(t, respond)
	for range 4 {
		g.pool.acquire(time.Now(), nil)
	}
	if w := call(g, "A", sample); w.Code != 503 {
		t.Fatal(w.Code)
	}
}
func TestRealHTTPStreamFlushAndDisconnect(t *testing.T) {
	aborted := make(chan struct{})
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, frame)
		http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
			close(aborted)
		case <-time.After(5 * time.Second):
		}
	})
	srv := httptest.NewServer(g)
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	r, _ := http.NewRequestWithContext(ctx, "POST", srv.URL+path, strings.NewReader(strings.Replace(sample, "{", `{"stream":true,`, 1)))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer "+secret("A"))
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, len(frame))
	if _, err = io.ReadFull(res.Body, buf); err != nil || string(buf) != frame {
		t.Fatal(err)
	}
	res.Body.Close()
	select {
	case <-aborted:
	case <-time.After(3 * time.Second):
		t.Fatal("stream cancellation not propagated")
	}
}
func TestBadConfig(t *testing.T) {
	for _, edit := range []func(*Config){
		func(c *Config) { c.Listen = "0.0.0.0:80" },
		func(c *Config) { c.Backends[0].URL = "http://example.com/v1/chat/completions" },
		func(c *Config) { c.Backends[1] = c.Backends[0] },
		func(c *Config) { c.Tenants[0].KeyEnv = "RELAY_ADMIN_KEY" },
		func(c *Config) { c.TTLSeconds = 0 },
	} {
		c, _ := ReadConfig("../../config.json")
		edit(&c)
		if _, e := New(c, secret); e == nil {
			t.Fatal("bad configuration accepted")
		}
	}
}
