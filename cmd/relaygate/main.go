package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/22muppasa/RelayGate/internal/gateway"
)

func main() {
	path := flag.String("config", "config.json", "path to gateway JSON")
	watch := flag.Bool("watch", false, "show a live operator dashboard in this terminal")
	flag.Parse()
	c, err := gateway.ReadConfig(*path)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *watch {
		monitor(ctx, c.Listen)
		return
	}
	g, err := gateway.New(c, os.Getenv)
	if err != nil {
		log.Fatal(err)
	}
	defer g.Close()
	srv := &http.Server{Addr: c.Listen, Handler: g, ReadHeaderTimeout: 4 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: time.Duration(c.DeadlineSeconds+12) * time.Second,
		IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10}
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	log.Printf("RelayGate at http://%s with %d backends", c.Listen, len(c.Backends))
	select {
	case err := <-done:
		log.Fatal(err)
	case <-ctx.Done():
		grace, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(grace); err != nil {
			srv.Close()
		}
	}
}
func monitor(ctx context.Context, addr string) {
	client := http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for ctx.Err() == nil {
		req, _ := http.NewRequestWithContext(ctx, "GET", "http://"+addr+"/metrics", nil)
		req.Header.Set("Authorization", "Bearer "+os.Getenv("RELAY_ADMIN_KEY"))
		r, err := client.Do(req)
		if err != nil {
			return
		}
		var m gateway.Metrics
		err = json.NewDecoder(r.Body).Decode(&m)
		r.Body.Close()
		if err != nil || r.StatusCode != 200 {
			log.Fatal("metrics unavailable: check admin key and listen address")
		}
		fmt.Printf("\033[2J\033[HRelayGate   %s   cumulative since startup\n\n", time.Now().Format("15:04:05"))
		fmt.Printf("Requests %d    Completed %d    Tenant limited %d    Full %d    Errors %d\n", m.Requests, m.Completed, m.QuotaRejected, m.CapacityRejected, m.Errors)
		fmt.Printf("Cache hits %d    Misses %d    Joined %d    Bypassed %d    Retries %d\n\n", m.Hits, m.Misses, m.Joined, m.Bypass, m.Retries)
		fmt.Printf("%-20s %-12s %10s %10s %10s\n", "BACKEND", "CIRCUIT", "SLOTS", "CALLS", "FAILURES")
		for _, b := range m.Backends {
			fmt.Printf("%-20s %-12s %10s %10d %10d\n", b.Name, b.State, fmt.Sprintf("%d/%d", b.Busy, b.Slots), b.Calls, b.Failed)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}
