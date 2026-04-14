package store_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/OprekerSejati/cachex/store"
)

func newMemory(t *testing.T) store.Store[string] {
	t.Helper()
	s := store.NewMemory[string](100, time.Minute, 0)
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestMemory_SetGet(t *testing.T) {
	s := newMemory(t)
	ctx := context.Background()

	if err := s.Set(ctx, "k", "v", time.Minute); err != nil {
		t.Fatalf("Set: %v", err)
	}

	val, ok, err := s.Get(ctx, "k")
	if err != nil || !ok || val != "v" {
		t.Fatalf("Get: val=%q ok=%v err=%v", val, ok, err)
	}
}

func TestMemory_Expiry(t *testing.T) {
	s := newMemory(t)
	ctx := context.Background()

	_ = s.Set(ctx, "k", "v", 10*time.Millisecond)
	time.Sleep(25 * time.Millisecond)

	_, ok, err := s.Get(ctx, "k")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if ok {
		t.Fatal("expected miss after expiry")
	}
}

func TestMemory_Delete(t *testing.T) {
	s := newMemory(t)
	ctx := context.Background()

	_ = s.Set(ctx, "k", "v", time.Minute)
	_ = s.Delete(ctx, "k")

	_, ok, _ := s.Get(ctx, "k")
	if ok {
		t.Fatal("expected miss after delete")
	}
}

func TestMemory_Clear(t *testing.T) {
	s := newMemory(t)
	ctx := context.Background()

	for i := range 10 {
		_ = s.Set(ctx, string(rune('a'+i)), "x", time.Minute)
	}
	_ = s.Clear(ctx)
	_, ok, _ := s.Get(ctx, "a")
	if ok {
		t.Fatal("expected miss after clear")
	}
}

func TestMemory_MaxSize_Evicts(t *testing.T) {
	s := store.NewMemory[int](5, time.Minute, 0)
	defer s.Close()
	ctx := context.Background()

	for i := range 10 {
		_ = s.Set(ctx, string(rune('a'+i)), i, time.Minute)
	}

	count := 0
	for i := range 10 {
		_, ok, _ := s.Get(ctx, string(rune('a'+i)))
		if ok {
			count++
		}
	}
	if count > 5 {
		t.Fatalf("eviction failed: %d items remain (max 5)", count)
	}
}

func TestMemory_ConcurrentAccess(t *testing.T) {
	s := newMemory(t)
	ctx := context.Background()

	var wg sync.WaitGroup
	const goroutines = 100

	wg.Add(goroutines)
	for i := range goroutines {
		go func(idx int) {
			defer wg.Done()
			key := string(rune('a' + idx%26))
			_ = s.Set(ctx, key, "x", time.Minute)
			_, _, _ = s.Get(ctx, key)
			if idx%10 == 0 {
				_ = s.Delete(ctx, key)
			}
		}(i)
	}
	wg.Wait()
}

func TestMemory_NoExpiry(t *testing.T) {
	s := newMemory(t)
	ctx := context.Background()

	_ = s.Set(ctx, "k", "v", 0)
	time.Sleep(10 * time.Millisecond)

	_, ok, _ := s.Get(ctx, "k")
	if !ok {
		t.Fatal("key with no expiry should persist")
	}
}
