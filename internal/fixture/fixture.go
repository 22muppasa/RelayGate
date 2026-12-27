// Package fixture supplies a deterministic local chat endpoint. No model runs.
package fixture

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"
)

type Mock struct {
	Delay     time.Duration
	FailEvery uint64
	Calls     atomic.Uint64
}

func (m *Mock) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" || r.URL.Path != "/v1/chat/completions" {
		http.NotFound(w, r)
		return
	}
	n := m.Calls.Add(1)
	if m.FailEvery > 0 && n%m.FailEvery == 0 {
		w.WriteHeader(503)
		return
	}
	var req struct {
		Stream bool
		Model  string
	}
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req) != nil {
		w.WriteHeader(400)
		return
	}
	select {
	case <-r.Context().Done():
		return
	case <-time.After(m.Delay):
	}
	if req.Stream {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, part := range []string{"A queue ", "stores work ", "until a worker is ready."} {
			fmt.Fprintf(w, `data: {"id":"demo","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":%q}}]}`+"\n\n", part)
			http.NewResponseController(w).Flush()
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprint(w, `{"id":"demo","model":"demo","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"A queue stores work until a worker is ready."},"finish_reason":"stop"}]}`)
}
