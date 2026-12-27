// Command demo is a self-contained integration check using real loopback HTTP.
// All credentials are ephemeral. Fixtures return canned text, not model output.
package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/22muppasa/RelayGate/internal/fixture"
	"github.com/22muppasa/RelayGate/internal/gateway"
)

func main() {
	c, err := gateway.ReadConfig("config.json")
	if err != nil {
		panic(err)
	}
	a, b := httptest.NewServer(&fixture.Mock{FailEvery: 1}), httptest.NewServer(&fixture.Mock{})
	defer a.Close()
	defer b.Close()
	c.Backends[0].URL = a.URL + "/v1/chat/completions"
	c.Backends[1].URL = b.URL + "/v1/chat/completions"
	c.FailureLimit = 1
	c.CooldownSeconds = 60
	c.Tenants = append(c.Tenants, gateway.Tenant{Name: "second", KeyEnv: "SECOND", RPM: 10, Units: 2048, Concurrent: 1})
	secrets := map[string]string{"RELAY_API_KEY": rand.Text(), "RELAY_ADMIN_KEY": rand.Text(), "SECOND": rand.Text()}
	g, err := gateway.New(c, func(key string) string { return secrets[key] })
	if err != nil {
		panic(err)
	}
	defer g.Close()
	srv := httptest.NewServer(g)
	defer srv.Close()
	client := http.Client{Timeout: 4 * time.Second, Transport: &http.Transport{}}
	defer client.CloseIdleConnections()
	fmt.Println("RelayGate  /  two mock backends, one injected outage")
	fmt.Println("STEP                      HTTP    CACHE     UPSTREAM CALLS")
	for i, step := range []struct {
		label, key, cache string
		stream            bool
		calls             uint64
	}{
		{"First backend fails", "RELAY_API_KEY", "miss", false, 2},
		{"Repeat in tenant A", "RELAY_API_KEY", "hit", false, 2},
		{"Same input in tenant B", "SECOND", "miss", false, 3},
		{"Stream in tenant A", "RELAY_API_KEY", "bypass", true, 4},
	} {
		payload := fmt.Sprintf(`{"model":"demo","messages":[{"role":"user","content":"What is a queue?"}],"temperature":0,"max_tokens":64,"stream":%t}`, step.stream)
		req, _ := http.NewRequest("POST", srv.URL+"/v1/chat/completions", strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Relay-Cache", "use")
		req.Header.Set("Authorization", "Bearer "+secrets[step.key])
		res, err := client.Do(req)
		if err != nil {
			panic(err)
		}
		data, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil || res.StatusCode != 200 || res.Header.Get("X-Relay-Cache") != step.cache || !bytes.Contains(data, []byte("A queue")) || step.stream != bytes.Contains(data, []byte("[DONE]")) {
			panic("unexpected chat response")
		}
		metrics, _ := http.NewRequest("GET", srv.URL+"/metrics", nil)
		metrics.Header.Set("Authorization", "Bearer "+secrets["RELAY_ADMIN_KEY"])
		res, err = client.Do(metrics)
		if err != nil {
			panic(err)
		}
		var m gateway.Metrics
		err = json.NewDecoder(res.Body).Decode(&m)
		res.Body.Close()
		if err != nil || len(m.Backends) != 2 || m.Backends[0].State != "open" || m.Backends[0].Calls != 1 || m.Retries != 1 || m.Completed != uint64(i+1) {
			panic("unexpected routing state")
		}
		calls := m.Backends[0].Calls + m.Backends[1].Calls
		if calls != step.calls {
			panic("unexpected upstream call count")
		}
		fmt.Printf("%-25s  200    %-8s  %d\n", step.label, step.cache, calls)
	}
	fmt.Println("PASS  /  one retry, no cross-tenant hit, complete stream")
}
