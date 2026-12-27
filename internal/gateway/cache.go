package gateway

import (
	"container/list"
	"context"
	"sync"
	"time"
)

type cacheKey struct{ tenant, revision, body string }
type cached struct {
	key     cacheKey
	value   response
	expires time.Time
}
type flight struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	value   response
}
type cache struct {
	mu           sync.Mutex
	lru          list.List
	byKey        map[cacheKey]*list.Element
	pending      map[cacheKey]*flight
	capacity     int
	ttl, timeout time.Duration
	now          func() time.Time
}

func newCache(c Config, now func() time.Time) *cache {
	return &cache{byKey: make(map[cacheKey]*list.Element), pending: make(map[cacheKey]*flight),
		capacity: c.CacheEntries, ttl: seconds(c.TTLSeconds), timeout: seconds(c.DeadlineSeconds), now: now}
}

// A shared request has its own deadline. A disconnected leader cannot cancel
// a healthy follower. The last departing waiter cancels the upstream request.
func (c *cache) do(ctx context.Context, k cacheKey, fetch func(context.Context) response) (response, string) {
	c.mu.Lock()
	if e := c.byKey[k]; e != nil {
		v := e.Value.(cached)
		if c.now().Before(v.expires) {
			c.lru.MoveToFront(e)
			c.mu.Unlock()
			return v.value, "hit"
		}
		c.remove(e)
	}
	f := c.pending[k]
	status := "joined"
	if f == nil {
		status = "miss"
		op, cancel := context.WithTimeout(context.Background(), c.timeout)
		f = &flight{done: make(chan struct{}), cancel: cancel}
		c.pending[k] = f
		go func() {
			defer cancel()
			result := fetch(op)
			c.mu.Lock()
			defer c.mu.Unlock()
			f.value = result
			if c.pending[k] == f {
				delete(c.pending, k)
				if result.code == 200 && result.cacheable && op.Err() == nil {
					if c.lru.Len() >= c.capacity {
						c.remove(c.lru.Back())
					}
					c.byKey[k] = c.lru.PushFront(cached{k, result, c.now().Add(c.ttl)})
				}
			}
			close(f.done)
		}()
	}
	f.waiters++
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		c.mu.Lock()
		f.waiters--
		if f.waiters == 0 && c.pending[k] == f {
			delete(c.pending, k)
			f.cancel()
		}
		c.mu.Unlock()
		return problem(504, "request_timeout"), status
	case <-f.done:
		return f.value, status
	}
}
func (c *cache) remove(e *list.Element) {
	delete(c.byKey, e.Value.(cached).key)
	c.lru.Remove(e)
}
