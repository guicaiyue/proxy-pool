package source

import "sync"

// FlightGroup collapses concurrent calls with the same key into one execution
// (single-flight per source). It is generic over the result type.
type FlightGroup[T any] struct {
	mu    sync.Mutex
	calls map[string]*flightCall[T]
}

type flightCall[T any] struct {
	done chan struct{}
	val  T
	err  error
}

// Do runs fn once for a given key while it is in flight. Concurrent callers
// with the same key wait for the first call and receive its result with
// shared=true. Different keys run concurrently.
func (g *FlightGroup[T]) Do(key string, fn func() (T, error)) (val T, shared bool, err error) {
	g.mu.Lock()
	if g.calls == nil {
		g.calls = map[string]*flightCall[T]{}
	}
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		<-c.done
		return c.val, true, c.err
	}
	c := &flightCall[T]{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	defer func() {
		if p := recover(); p != nil {
			c.err = panicError{p}
			close(c.done)
			g.remove(key, c)
			panic(p)
		}
	}()
	c.val, c.err = fn()
	close(c.done)
	g.remove(key, c)
	return c.val, false, c.err
}

func (g *FlightGroup[T]) remove(key string, c *flightCall[T]) {
	g.mu.Lock()
	if g.calls[key] == c {
		delete(g.calls, key)
	}
	g.mu.Unlock()
}

type panicError struct{ v any }

func (p panicError) Error() string { return "flight: panic" }
