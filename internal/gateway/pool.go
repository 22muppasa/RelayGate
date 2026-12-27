package gateway

import (
	"sync"
	"time"
)

type endpoint struct {
	Backend
	busy, failures int
	until          time.Time
	probing        bool
	epoch          uint64
	calls, failed  uint64
}
type pool struct {
	mu            sync.Mutex
	nodes         []*endpoint
	cursor, limit int
	cooldown      time.Duration
}
type lease struct {
	node  *endpoint
	epoch uint64
}

func newPool(c Config) *pool {
	p := &pool{limit: c.FailureLimit, cooldown: seconds(c.CooldownSeconds)}
	for _, b := range c.Backends {
		p.nodes = append(p.nodes, &endpoint{Backend: b})
	}
	return p
}

// Minimum occupied fraction. Rotate the scan to break ties fairly.
func (p *pool) acquire(now time.Time, skip *endpoint) *lease {
	p.mu.Lock()
	defer p.mu.Unlock()
	best := -1
	for i := range p.nodes {
		j := (p.cursor + i) % len(p.nodes)
		e := p.nodes[j]
		if e == skip || e.probing || now.Before(e.until) || e.busy >= e.Slots {
			continue
		}
		if best < 0 || e.busy*p.nodes[best].Slots < p.nodes[best].busy*e.Slots {
			best = j
		}
	}
	if best < 0 {
		return nil
	}
	e := p.nodes[best]
	p.cursor = (best + 1) % len(p.nodes)
	e.busy++
	e.calls++
	e.probing = !e.until.IsZero()
	return &lease{e, e.epoch}
}

type outcome int

const (
	neutral outcome = iota
	success
	failure
)

func (p *pool) release(l *lease, result outcome, now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	e := l.node
	e.busy--
	if result == failure {
		e.failed++
	}
	// Late completions must not close a circuit opened by another request.
	if l.epoch != e.epoch {
		return
	}
	probe := e.probing
	e.probing = false
	switch result {
	case success:
		e.failures = 0
		e.until = time.Time{}
	case failure:
		e.failures++
		if probe || e.failures >= p.limit {
			e.until = now.Add(p.cooldown)
			e.epoch++
		}
	}
}
