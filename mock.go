package cachex

import (
	"context"
	"sync"
	"time"
)

type MockCache[T any] struct {
	mu      sync.RWMutex
	items   map[string]T
	hitFn   func(key string)
	missFn  func(key string)
	Hits    int
	Misses  int
	Sets    int
	Deletes int
}

func NewMock[T any]() *MockCache[T] {
	return &MockCache[T]{items: make(map[string]T)}
}

func (m *MockCache[T]) Get(_ context.Context, key string) (T, bool, error) {
	m.mu.RLock()
	val, ok := m.items[key]
	m.mu.RUnlock()

	m.mu.Lock()
	if ok {
		m.Hits++
		if m.hitFn != nil {
			m.hitFn(key)
		}
	} else {
		m.Misses++
		if m.missFn != nil {
			m.missFn(key)
		}
	}
	m.mu.Unlock()

	return val, ok, nil
}

func (m *MockCache[T]) Set(_ context.Context, key string, value T, _ time.Duration) error {
	m.mu.Lock()
	m.items[key] = value
	m.Sets++
	m.mu.Unlock()
	return nil
}

func (m *MockCache[T]) GetOrLoad(ctx context.Context, key string, loader func(ctx context.Context) (T, error)) (T, error) {
	val, ok, err := m.Get(ctx, key)
	if err != nil || ok {
		return val, err
	}
	loaded, err := loader(ctx)
	if err != nil {
		return loaded, err
	}
	_ = m.Set(ctx, key, loaded, 0)
	return loaded, nil
}

func (m *MockCache[T]) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	delete(m.items, key)
	m.Deletes++
	m.mu.Unlock()
	return nil
}

func (m *MockCache[T]) Clear(_ context.Context) error {
	m.mu.Lock()
	m.items = make(map[string]T)
	m.mu.Unlock()
	return nil
}

func (m *MockCache[T]) Stats() Stats {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return Stats{
		Hits:    uint64(m.Hits),
		Misses:  uint64(m.Misses),
		Sets:    uint64(m.Sets),
		Deletes: uint64(m.Deletes),
	}
}

func (m *MockCache[T]) Close() error { return nil }

func (m *MockCache[T]) OnHit(fn func(key string))  { m.hitFn = fn }
func (m *MockCache[T]) OnMiss(fn func(key string)) { m.missFn = fn }
