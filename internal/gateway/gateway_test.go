package gateway

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const sample = `{"model":"demo","temperature":0,"max_tokens":64,"messages":[{"role":"user","content":"What is a queue?"}]}`
const answer = `{"choices":[{"message":{"role":"assistant","content":"FIFO"},"finish_reason":"stop"}]}`
const frame = "data: {\"choices\":[{\"delta\":{\"content\":\"one\"}}]}\n\n"
const path = "/v1/chat/completions"

func secret(name string) string { return "test-only-secret-" + name }
func setup(t *testing.T, handlers ...http.HandlerFunc) *Gateway {
	t.Helper()
	c, err := ReadConfig("../../config.json")
	if err != nil {
		t.Fatal(err)
	}
	c.Backends = nil
	for i, h := range handlers {
		s := httptest.NewServer(h)
		t.Cleanup(s.Close)
		c.Backends = append(c.Backends, Backend{Name: fmt.Sprint(i), URL: s.URL + path, Slots: 4})
	}
	c.Tenants = []Tenant{{"one", "A", 200, 100000, 64}, {"two", "B", 200, 100000, 64}}
	g, err := New(c, secret)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Close)
	return g
}
func send(ctx context.Context, g *Gateway, key, data, opt string) *httptest.ResponseRecorder {
	r := httptest.NewRequestWithContext(ctx, "POST", path, strings.NewReader(data))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer "+secret(key))
	if opt != "" {
		r.Header.Set("X-Relay-Cache", opt)
	}
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	return w
}
func call(g *Gateway, key, data string) *httptest.ResponseRecorder {
	return send(context.Background(), g, key, data, "use")
}
func respond(w http.ResponseWriter, r *http.Request) { io.WriteString(w, answer) }
func TestRequestPolicy(t *testing.T) {
	g := setup(t, respond)
	for _, tc := range []struct {
		key, data string
		status    int
	}{
		{"invalid", sample, 401}, {"RELAY_ADMIN_KEY", sample, 401}, {"A", sample + "{}", 400},
		{"A", strings.Replace(sample, "demo", "private", 1), 400},
		{"A", strings.Replace(sample, "64", "0", 1), 400}, {"A", strings.Replace(sample, "64", "4097", 1), 400},
		{"A", strings.Replace(sample, "user", "system", 1), 400},
		{"A", strings.Replace(sample, "0,", `0,"tools":[],`, 1), 400},
		{"A", strings.Repeat("x", MaxRequest+1), 413},
	} {
		if w := call(g, tc.key, tc.data); w.Code != tc.status {
			t.Fatalf("got %d want %d", w.Code, tc.status)
		}
	}
	if g.snapshot().Backends[0].Calls != 0 {
		t.Fatal("invalid input reached backend")
	}
}
func TestCachePartitionTTLAndBypass(t *testing.T) {
	g := setup(t, respond)
	now := time.Now()
	g.now = func() time.Time { return now }
	check := func(key, data, opt, want string) {
		t.Helper()
		w := send(context.Background(), g, key, data, opt)
		if w.Code != 200 || w.Header().Get("X-Relay-Cache") != want {
			t.Fatal(w.Code, w.Header(), want)
		}
	}
	check("A", sample, "", "bypass")
	check("A", sample, "use", "miss")
	check("A", "  "+sample, "use", "hit")
	check("B", sample, "use", "miss")
	check("A", strings.Replace(sample, "64", "65", 1), "use", "miss")
	check("A", strings.Replace(sample, "queue", "stack", 1), "use", "bypass")
	check("A", strings.Replace(sample, "0,", "0.5,", 1), "use", "bypass")
	check("A", strings.Replace(sample, "[{", `[{"role":"system","content":"short"},{`, 1), "use", "bypass")
	check("A", sample, "bypass", "bypass")
	now = now.Add(time.Minute)
	check("A", sample, "use", "miss")
	if g.snapshot().Hits != 1 {
		t.Fatal("unexpected hit count")
	}
}
func TestCacheDoesNotStoreFailedOrTruncatedReplies(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
	}{
		{503, "provider error"}, {200, strings.Replace(answer, "stop", "length", 1)}, {200, "not-json"},
		{200, strings.Repeat("x", maxReply+1)},
	} {
		g := setup(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(tc.status); io.WriteString(w, tc.body) })
		for range 2 {
			call(g, "A", sample)
		}
		if s := g.snapshot(); s.Cached != 0 || s.Backends[0].Calls != 2 {
			t.Fatal(s)
		}
	}
}
func TestLRUEviction(t *testing.T) {
	g := setup(t, respond)
	g.cache.capacity = 2
	for _, n := range []string{"64", "65", "64", "66", "65"} {
		call(g, "A", strings.Replace(sample, "64", n, 1))
	}
	if s := g.snapshot(); s.Hits != 1 || s.Cached != 2 {
		t.Fatal(s)
	}
}
func TestNoSecretsOrPromptsInMetrics(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.Header.Get("X-Relay-Cache") != "" {
			t.Error("forwarded private headers")
		}
		w.WriteHeader(500)
		fmt.Fprint(w, "private error details")
	})
	if w := call(g, "A", sample); strings.Contains(w.Body.String(), "private") {
		t.Fatal("exposed error")
	}
	for _, key := range []string{"A", "RELAY_ADMIN_KEY"} {
		r := httptest.NewRequest("GET", "/metrics", nil)
		r.Header.Set("Authorization", "Bearer "+secret(key))
		w := httptest.NewRecorder()
		g.ServeHTTP(w, r)
		if (w.Code == 200) != (key == "RELAY_ADMIN_KEY") {
			t.Fatal(w.Code)
		}
		for _, term := range []string{"What is", "private", "test-only-secret"} {
			if strings.Contains(w.Body.String(), term) {
				t.Fatal("exposed content")
			}
		}
	}
}
func TestFallbackPolicy(t *testing.T) {
	for _, status := range []int{400, 401, 429, 500, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			g := setup(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }, respond)
			w := call(g, "A", sample)
			retry := status == 429 || status >= 500
			if (w.Code == 200) != retry || (g.snapshot().Retries == 1) != retry {
				t.Fatal(w.Code, g.snapshot())
			}
		})
	}
}
func TestStreamingBoundary(t *testing.T) {
	for _, partial := range []bool{true, false} {
		var second atomic.Int32
		g := setup(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			if partial {
				io.WriteString(w, frame)
			} else {
				io.WriteString(w, "data: broken\n\n")
			}
		}, func(w http.ResponseWriter, r *http.Request) {
			second.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			io.WriteString(w, frame+"data: [DONE]\n\n")
		})
		w := call(g, "A", strings.Replace(sample, "{", `{"stream":true,`, 1))
		if w.Code != 200 || !w.Flushed || w.Header().Get("X-Relay-Cache") != "bypass" {
			t.Fatal(w)
		}
		if partial {
			if second.Load() != 0 || strings.Contains(w.Body.String(), "DONE") || g.snapshot().InterruptedStreams != 1 {
				t.Fatal("replayed partial stream")
			}
		} else if second.Load() != 1 || !strings.Contains(w.Body.String(), "DONE") {
			t.Fatal("missing pre-commit fallback")
		}
	}
}

func TestOriginStorageRestrictions(t *testing.T) {
	for _, directive := range []string{"no-store", "NO-CACHE", "private", "max-age=0", "s-maxage=1", "cookie", "empty"} {
		t.Run(directive, func(t *testing.T) {
			g := setup(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Add("Cache-Control", "public")
				switch directive {
				case "cookie":
					w.Header().Set("Set-Cookie", "example=1")
				case "empty":
					io.WriteString(w, strings.Replace(answer, "FIFO", "", 1))
					return
				default:
					w.Header().Add("Cache-Control", directive)
				}
				respond(w, r)
			})
			for range 2 {
				if call(g, "A", sample).Code != 200 {
					t.Fatal("unexpected status")
				}
			}
			if s := g.snapshot(); s.Hits != 0 || s.Cached != 0 {
				t.Fatal(s)
			}
		})
	}
}

func TestRedirectsAreNeverFollowed(t *testing.T) {
	var calls atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
	defer other.Close()
	g := setup(t, func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, other.URL, 307) })
	if call(g, "A", sample).Code != 502 || calls.Load() != 0 {
		t.Fatal("redirect followed")
	}
}

func TestDeadlineReleasesCapacity(t *testing.T) {
	g := setup(t, func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	w := send(ctx, g, "A", sample, "bypass")
	if w.Code != 504 || g.snapshot().Backends[0].Busy != 0 {
		t.Fatal(w.Code, g.snapshot())
	}
}

func TestFastRejectionAndHealth(t *testing.T) {
	g := setup(t, respond)
	for _, tc := range []struct {
		method, route, media string
		status               int
	}{
		{"GET", "/healthz", "", 200}, {"GET", path, "", 405}, {"POST", path, "text/plain", 415},
		{"POST", path + "?secret=unused", "application/json", 404},
	} {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(tc.method, tc.route, nil)
		req.Header.Set("Authorization", "Bearer "+secret("A"))
		req.Header.Set("Content-Type", tc.media)
		g.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Fatalf("%s got %d", tc.route, w.Code)
		}
	}
}
