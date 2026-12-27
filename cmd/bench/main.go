// Command bench drives fixed-rate loopback HTTP traffic. The two deterministic
// HTTP fixtures model waiting for an upstream, not model inference capacity.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"sort"
	"sync"
	"time"

	"github.com/22muppasa/RelayGate/internal/fixture"
	"github.com/22muppasa/RelayGate/internal/gateway"
)

const path = "/v1/chat/completions"
const body = `{"model":"demo","temperature":0,"max_tokens":64,"messages":[{"role":"user","content":"What is a queue?"}]}`

func credential(name string) string { return "in-process-benchmark-only-" + name }

type timing struct {
	code         int
	elapsed, lag time.Duration
}
type row struct {
	Mode                                                              string
	OfferedRPS, Planned, OK, Full, Unexpected, UpstreamCalls          int
	SuccessfulRPS, P50ms, P95ms, P99ms, LaunchP95ms, DrainMs, HeapMiB float64
}

func round(n float64) float64 { return math.Round(n*1000) / 1000 }
func pct(sorted []time.Duration, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	return round(float64(sorted[int(math.Ceil(p*float64(len(sorted))))-1]) / 1e6)
}
func trial(mode string, rate, seconds int) row {
	east, west := &fixture.Mock{Delay: 25 * time.Millisecond}, &fixture.Mock{Delay: 25 * time.Millisecond}
	a, b := httptest.NewServer(east), httptest.NewServer(west)
	defer a.Close()
	defer b.Close()
	cfg, err := gateway.ReadConfig("config.json")
	if err != nil {
		panic(err)
	}
	cfg.Backends[0].URL = a.URL + path
	cfg.Backends[1].URL = b.URL + path
	cfg.Tenants[0].Concurrent = 1024
	cfg.Tenants[0].RPM = 1000000
	cfg.Tenants[0].Units = 10000000
	cfg.TTLSeconds = 3600
	g, err := gateway.New(cfg, credential)
	if err != nil {
		panic(err)
	}
	defer g.Close()
	relay := httptest.NewServer(g)
	defer relay.Close()
	client := http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 128}}
	defer client.CloseIdleConnections()
	send := func(i int) int {
		url := relay.URL
		if mode == "direct" {
			url = a.URL
			if i%2 == 1 {
				url = b.URL
			}
		}
		req, _ := http.NewRequest("POST", url+path, bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		if mode != "direct" {
			req.Header.Set("Authorization", "Bearer "+credential("RELAY_API_KEY"))
		}
		if mode == "warm" {
			req.Header.Set("X-Relay-Cache", "use")
		}
		res, err := client.Do(req)
		if err != nil {
			return 0
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode == 200 && !bytes.Contains(data, []byte("A queue stores work")) {
			return 0
		}
		return res.StatusCode
	}
	for i := range 4 {
		if send(i) != 200 {
			panic("warmup failed")
		}
	}
	calls := func() uint64 { return east.Calls.Load() + west.Calls.Load() }
	before := calls()
	n := rate * seconds
	results := make([]timing, n)
	var wg sync.WaitGroup
	start := time.Now()
	for i := range n {
		due := start.Add(time.Second * time.Duration(i) / time.Duration(rate))
		time.Sleep(time.Until(due))
		wg.Go(func() {
			begin := time.Now()
			status := send(i)
			results[i] = timing{status, time.Since(begin), begin.Sub(due)}
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	r := row{Mode: mode, OfferedRPS: rate, Planned: n, UpstreamCalls: int(calls() - before),
		HeapMiB: round(float64(mem.HeapAlloc) / (1 << 20)), DrainMs: round(math.Max(0, elapsed.Seconds()-float64(seconds)) * 1000)}
	var latencies, lags []time.Duration
	for _, sample := range results {
		lags = append(lags, sample.lag)
		switch sample.code {
		case 200:
			r.OK++
			latencies = append(latencies, sample.elapsed)
		case 503:
			r.Full++
		default:
			r.Unexpected++
		}
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	sort.Slice(lags, func(i, j int) bool { return lags[i] < lags[j] })
	r.SuccessfulRPS = round(float64(r.OK) / math.Max(float64(seconds), elapsed.Seconds()))
	r.P50ms = pct(latencies, .50)
	r.P95ms = pct(latencies, .95)
	r.P99ms = pct(latencies, .99)
	r.LaunchP95ms = pct(lags, .95)
	return r
}
func main() {
	seconds := flag.Int("seconds", 5, "measurement window per scenario (1 to 60 seconds)")
	flag.Parse()
	if *seconds < 1 || *seconds > 60 {
		panic("seconds must be 1 to 60")
	}
	var rows []row
	invalid := false
	for _, rate := range []int{50, 100, 250, 500} {
		for _, mode := range []string{"direct", "bypass", "warm"} {
			r := trial(mode, rate, *seconds)
			fmt.Fprintf(os.Stderr, "%s %d/s  OK %d  full %d  unexpected %d  p95 %.3f ms\n", mode, rate, r.OK, r.Full, r.Unexpected, r.P95ms)
			if r.Unexpected != 0 || r.OK == 0 || r.Mode == "warm" && r.UpstreamCalls != 0 || r.Mode != "warm" && r.UpstreamCalls != r.OK {
				invalid = true
			}
			rows = append(rows, r)
		}
	}
	out := json.NewEncoder(os.Stdout)
	out.SetIndent("", "  ")
	if err := out.Encode(struct {
		Go, OS, Arch string
		Seconds      int
		Rows         []row
	}{runtime.Version(), runtime.GOOS, runtime.GOARCH, *seconds, rows}); err != nil {
		panic(err)
	}
	if invalid {
		os.Exit(1)
	}
}
