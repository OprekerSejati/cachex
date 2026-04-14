package cachex_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OprekerSejati/cachex"
)

func newTestCache(t *testing.T) cachex.Cache[string] {
	t.Helper()
	c, err := cachex.New[string](
		cachex.WithTTL(5*time.Minute),
		cachex.WithMaxSize(1000),
		cachex.WithoutMetrics(),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestCache_SetGet(t *testing.T) {
	c := newTestCache(t)
	ctx := context.Background()

	if err := c.Set(ctx, "k", "v", time.Minute); err != nil {
		t.Fatalf("Set: %v", err)
	}

	val, ok, err := c.Get(ctx, "k")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !ok {
		t.Fatal("expected hit")
	}
	if val != "v" {
		t.Fatalf("want v, got %q", val)
	}
}

func TestCache_MissOnExpired(t *testing.T) {
	c := newTestCache(t)
	ctx := context.Background()

	_ = c.Set(ctx, "k", "v", 10*time.Millisecond)
	time.Sleep(30 * time.Millisecond)

	_, ok, err := c.Get(ctx, "k")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if ok {
		t.Fatal("expected miss after TTL")
	}
}

func TestCache_Delete(t *testing.T) {
	c := newTestCache(t)
	ctx := context.Background()

	_ = c.Set(ctx, "k", "v", time.Minute)
	_ = c.Delete(ctx, "k")

	_, ok, _ := c.Get(ctx, "k")
	if ok {
		t.Fatal("expected miss after delete")
	}
}

func TestCache_Clear(t *testing.T) {
	c := newTestCache(t)
	ctx := context.Background()

	for i := range 10 {
		_ = c.Set(ctx, string(rune('a'+i)), "x", time.Minute)
	}
	_ = c.Clear(ctx)

	_, ok, _ := c.Get(ctx, "a")
	if ok {
		t.Fatal("expected miss after clear")
	}
}

func TestCache_EmptyKeyError(t *testing.T) {
	c := newTestCache(t)
	ctx := context.Background()

	if err := c.Set(ctx, "", "v", time.Minute); !errors.Is(err, cachex.ErrEmptyKey) {
		t.Fatalf("want ErrEmptyKey, got %v", err)
	}
	_, _, err := c.Get(ctx, "")
	if !errors.Is(err, cachex.ErrEmptyKey) {
		t.Fatalf("want ErrEmptyKey, got %v", err)
	}
}

func TestCache_GetOrLoad_Stampede(t *testing.T) {
	c := newTestCache(t)
	ctx := context.Background()

	var calls atomic.Int32
	loader := func(ctx context.Context) (string, error) {
		calls.Add(1)
		time.Sleep(20 * time.Millisecond)
		return "loaded", nil
	}

	const goroutines = 100
	var wg sync.WaitGroup
	results := make([]string, goroutines)
	errs := make([]error, goroutines)

	wg.Add(goroutines)
	for i := range goroutines {
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = c.GetOrLoad(ctx, "stampede-key", loader)
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("goroutine %d error: %v", i, err)
		}
		if results[i] != "loaded" {
			t.Fatalf("goroutine %d: want 'loaded', got %q", i, results[i])
		}
	}

	if n := calls.Load(); n > 2 {
		t.Fatalf("singleflight failed: loader called %d times (expected ≤2)", n)
	}
}

func TestCache_GetOrLoad_LoaderError(t *testing.T) {
	c := newTestCache(t)
	ctx := context.Background()

	loaderErr := errors.New("db down")
	_, err := c.GetOrLoad(ctx, "k", func(ctx context.Context) (string, error) {
		return "", loaderErr
	})

	if err == nil {
		t.Fatal("expected error from loader")
	}
	var le *cachex.LoaderError
	if !errors.As(err, &le) {
		t.Fatalf("want *LoaderError, got %T: %v", err, err)
	}
	if !errors.Is(le.Unwrap(), loaderErr) {
		t.Fatalf("want loaderErr wrapped, got %v", le.Unwrap())
	}
}

func TestCache_Stats(t *testing.T) {
	c := newTestCache(t)
	ctx := context.Background()

	_ = c.Set(ctx, "k", "v", time.Minute)
	_, _, _ = c.Get(ctx, "k")   // hit
	_, _, _ = c.Get(ctx, "miss") // miss

	stats := c.Stats()
	if stats.Hits != 1 {
		t.Fatalf("want 1 hit, got %d", stats.Hits)
	}
	if stats.Misses != 1 {
		t.Fatalf("want 1 miss, got %d", stats.Misses)
	}
}
