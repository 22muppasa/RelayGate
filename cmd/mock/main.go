// Command mock starts both loopback fixtures for the sample configuration.
package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"github.com/22muppasa/RelayGate/internal/fixture"
)

func main() {
	delay := flag.Duration("delay", 25*time.Millisecond, "per-request delay")
	fail := flag.Uint64("fail-every", 0, "return HTTP 503 on every Nth request to the first server")
	flag.Parse()
	for i, addr := range []string{"127.0.0.1:8091", "127.0.0.1:8092"} {
		mock := &fixture.Mock{Delay: *delay}
		if i == 0 {
			mock.FailEvery = *fail
		}
		srv := &http.Server{Addr: addr, Handler: mock, ReadTimeout: 5 * time.Second, WriteTimeout: 30 * time.Second}
		go func() { log.Print("Mock listening at ", addr); log.Fatal(srv.ListenAndServe()) }()
	}
	select {}
}
