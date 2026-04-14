package singleflight_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OprekerSejati/cachex/internal/singleflight"
)

func TestGroup_DeduplicatesConcurrentCalls(t *testing.T) {
	var g singleflight.Group[string]
	var calls atomic.Int32

	const n = 50
	var wg sync.WaitGroup
	results := make([]string, n)

	wg.Add(n)
	for i := range n {
		go func(idx int) {
			defer wg.Done()
			v, _, err := g.Do(context.Background(), "key", func(_ context.Context) (string, error) {
				calls.Add(1)
				time.Sleep(10 * time.Millisecond)
				return "result", nil
			})
			if err != nil {
				t.Errorf("Do error: %v", err)
			}
			results[idx] = v
		}(i)
	}
	wg.Wait()

	for i, r := range results {
		if r != "result" {
			t.Errorf("goroutine %d: got %q", i, r)
		}
	}

	if c := calls.Load(); c > 3 {
		t.Errorf("loader called %d times, expected ≤3", c)
	}
}

func TestGroup_ContextCancellation(t *testing.T) {
	var g singleflight.Group[string]

	// Slow in-flight call.
	started := make(chan struct{})
	go func() {
		_, _, _ = g.Do(context.Background(), "key", func(_ context.Context) (string, error) {
			close(started)
			time.Sleep(200 * time.Millisecond)
			return "done", nil
		})
	}()
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	_, _, err := g.Do(ctx, "key", func(_ context.Context) (string, error) {
		return "", nil
	})

	if err == nil {
		t.Fatal("expected context error")
	}
}

func TestGroup_DifferentKeysRunConcurrently(t *testing.T) {
	var g singleflight.Group[int]
	var mu sync.Mutex
	concurrent := 0
	peak := 0

	const n = 10
	var wg sync.WaitGroup
	wg.Add(n)

	for i := range n {
		go func(idx int) {
			defer wg.Done()
			_, _, _ = g.Do(context.Background(), string(rune('a'+idx)), func(_ context.Context) (int, error) {
				mu.Lock()
				concurrent++
				if concurrent > peak {
					peak = concurrent
				}
				mu.Unlock()
				time.Sleep(5 * time.Millisecond)
				mu.Lock()
				concurrent--
				mu.Unlock()
				return idx, nil
			})
		}(i)
	}
	wg.Wait()

	if peak < 2 {
		t.Errorf("expected concurrency for distinct keys, peak=%d", peak)
	}
}
