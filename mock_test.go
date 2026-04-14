package cachex_test

import (
	"context"
	"testing"
	"time"

	"github.com/OprekerSejati/cachex"
)

func TestMock_SetGet(t *testing.T) {
	m := cachex.NewMock[int]()
	ctx := context.Background()

	_ = m.Set(ctx, "n", 42, time.Minute)
	val, ok, err := m.Get(ctx, "n")
	if err != nil || !ok || val != 42 {
		t.Fatalf("want 42/true/nil, got %d/%v/%v", val, ok, err)
	}
}

func TestMock_Stats(t *testing.T) {
	m := cachex.NewMock[string]()
	ctx := context.Background()

	_ = m.Set(ctx, "k", "v", 0)
	_, _, _ = m.Get(ctx, "k")
	_, _, _ = m.Get(ctx, "missing")

	s := m.Stats()
	if s.Hits != 1 || s.Misses != 1 || s.Sets != 1 {
		t.Fatalf("stats mismatch: %+v", s)
	}
}

func TestMock_GetOrLoad(t *testing.T) {
	m := cachex.NewMock[string]()
	ctx := context.Background()

	calls := 0
	loader := func(ctx context.Context) (string, error) {
		calls++
		return "fetched", nil
	}

	v1, _ := m.GetOrLoad(ctx, "k", loader)
	v2, _ := m.GetOrLoad(ctx, "k", loader)

	if v1 != "fetched" || v2 != "fetched" {
		t.Fatalf("want 'fetched', got %q/%q", v1, v2)
	}
	if calls != 1 {
		t.Fatalf("loader called %d times, want 1", calls)
	}
}

func TestMock_ImplementsInterface(t *testing.T) {
	var _ cachex.Cache[string] = cachex.NewMock[string]()
}
