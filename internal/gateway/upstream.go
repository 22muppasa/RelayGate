package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"
)

const maxReply = 512 << 10

type response struct {
	code      int
	body      []byte
	cacheable bool
	committed bool
}

func problem(status int, kind string) response {
	b, _ := json.Marshal(map[string]any{"error": map[string]string{"type": kind, "message": strings.ReplaceAll(kind, "_", " ")}})
	return response{code: status, body: b}
}
func (g *Gateway) forward(ctx context.Context, w http.ResponseWriter, body []byte, stream bool) response {
	var skip *endpoint
	for i := 0; i < 2; i++ {
		if ctx.Err() != nil {
			return problem(504, "request_timeout")
		}
		l := g.pool.acquire(g.now(), skip)
		if l == nil {
			if skip == nil {
				return problem(503, "no_capacity")
			}
			return problem(502, "upstream_unavailable")
		}
		if i == 1 {
			g.stats.retries.Add(1)
		}
		r, o := g.attempt(ctx, w, l.node.URL, body, stream)
		g.pool.release(l, o, g.now())
		if r.committed || o != failure {
			return r
		}
		if ctx.Err() != nil {
			return problem(504, "request_timeout")
		}
		if i == 1 || len(g.cfg.Backends) == 1 {
			return r
		}
		skip = l.node
		// No retries on the same backend or after committing streaming headers.
		select {
		case <-ctx.Done():
			return problem(504, "request_timeout")
		case <-time.After(time.Duration(3+rand.IntN(10)) * time.Millisecond):
		}
	}
	return problem(502, "upstream_unavailable")
}
func (g *Gateway) attempt(ctx context.Context, w http.ResponseWriter, url string, body []byte, stream bool) (response, outcome) {
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(body))
	if err != nil {
		return problem(502, "invalid_backend"), failure
	}
	req.Header.Set("Content-Type", "application/json")
	if stream {
		req.Header.Set("Accept", "text/event-stream")
	}
	// Deliberately do not forward the tenant bearer token or any client headers.
	res, err := g.client.Do(req)
	if err != nil {
		return transportError(ctx)
	}
	defer res.Body.Close()
	if res.StatusCode == 429 || res.StatusCode >= 500 {
		return problem(502, "upstream_unavailable"), failure
	}
	if res.StatusCode != 200 {
		return problem(502, "upstream_rejected_request"), neutral
	}
	if stream {
		if !strings.EqualFold(strings.TrimSpace(strings.Split(res.Header.Get("Content-Type"), ";")[0]), "text/event-stream") {
			return problem(502, "invalid_stream"), failure
		}
		return relay(ctx, w, res.Body)
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, maxReply+1))
	if err != nil {
		return transportError(ctx)
	}
	var answer struct {
		Choices []struct {
			Message struct {
				Role    string
				Content *string
				Tools   []any `json:"tool_calls"`
			}
			Finish string `json:"finish_reason"`
		}
	}
	if len(raw) > maxReply || json.Unmarshal(raw, &answer) != nil || len(answer.Choices) != 1 {
		return problem(502, "invalid_reply"), failure
	}
	c := answer.Choices[0]
	if c.Message.Role != "assistant" || c.Message.Content == nil || len(c.Message.Tools) > 0 {
		return problem(502, "invalid_reply"), failure
	}
	// A successful HTTP status alone is insufficient for storage. Honor even
	// repeated cache directives, cookie-bearing replies and empty completions.
	cacheable := c.Finish == "stop" && strings.TrimSpace(*c.Message.Content) != "" &&
		len(raw) <= 64<<10 && res.Header.Get("Set-Cookie") == ""
	for _, value := range res.Header.Values("Cache-Control") {
		for _, directive := range strings.Split(strings.ToLower(value), ",") {
			name, _, _ := strings.Cut(strings.TrimSpace(directive), "=")
			switch strings.TrimSpace(name) {
			case "no-store", "no-cache", "private", "max-age", "s-maxage":
				cacheable = false
			}
		}
	}
	return response{code: 200, body: raw, cacheable: cacheable}, success
}
func transportError(ctx context.Context) (response, outcome) {
	if errors.Is(ctx.Err(), context.Canceled) {
		return problem(499, "client_cancelled"), neutral
	}
	if ctx.Err() != nil {
		return problem(504, "request_timeout"), failure
	}
	return problem(502, "upstream_unavailable"), failure
}

// Only the single-line data frames used by the chat completion subset are
// supported. Interruption never fabricates [DONE] or switches providers.
func relay(ctx context.Context, w http.ResponseWriter, src io.Reader) (response, outcome) {
	scanner := bufio.NewScanner(io.LimitReader(src, maxReply+1))
	scanner.Buffer(make([]byte, 4096), 64<<10)
	started := false
	controller := http.NewResponseController(w)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}
		data, ok := strings.CutPrefix(line, "data:")
		if !ok {
			break
		}
		data = strings.TrimSpace(data)
		if data == "[DONE]" {
			if !started {
				break
			}
		} else {
			var chunk struct {
				Choices []json.RawMessage
				Error   json.RawMessage
			}
			if json.Unmarshal([]byte(data), &chunk) != nil || chunk.Choices == nil || chunk.Error != nil {
				break
			}
		}
		if !started {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("X-Accel-Buffering", "no")
			started = true
		}
		if _, err := io.WriteString(w, "data: "+data+"\n\n"); err != nil || controller.Flush() != nil {
			return response{code: 499, committed: true}, neutral
		}
		if data == "[DONE]" {
			return response{code: 200, committed: true}, success
		}
	}
	r, o := transportError(ctx)
	r.committed = started
	return r, o
}
