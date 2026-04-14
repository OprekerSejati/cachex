package singleflight

import (
	"context"
	"sync"
)

type call[T any] struct {
	wg  sync.WaitGroup
	val T
	err error
}

// Group deduplicates concurrent calls for the same key.
// Unlike golang.org/x/sync/singleflight, it is generic and context-aware.
type Group[T any] struct {
	mu sync.Mutex
	m  map[string]*call[T]
}

func (g *Group[T]) Do(ctx context.Context, key string, fn func(ctx context.Context) (T, error)) (T, bool, error) {
	g.mu.Lock()
	if g.m == nil {
		g.m = make(map[string]*call[T])
	}

	if c, ok := g.m[key]; ok {
		g.mu.Unlock()
		// Wait with context cancellation support.
		done := make(chan struct{})
		go func() {
			c.wg.Wait()
			close(done)
		}()
		select {
		case <-ctx.Done():
			var zero T
			return zero, false, ctx.Err()
		case <-done:
			return c.val, true, c.err
		}
	}

	c := &call[T]{}
	c.wg.Add(1)
	g.m[key] = c
	g.mu.Unlock()

	c.val, c.err = fn(ctx)
	c.wg.Done()

	g.mu.Lock()
	delete(g.m, key)
	g.mu.Unlock()

	return c.val, false, c.err
}

// Forget removes an in-flight call, allowing the next caller to start fresh.
func (g *Group[T]) Forget(key string) {
	g.mu.Lock()
	delete(g.m, key)
	g.mu.Unlock()
}
