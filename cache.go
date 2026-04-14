package cachex

import (
	"context"
	"time"

	"github.com/OprekerSejati/cachex/internal/metrics"
	"github.com/OprekerSejati/cachex/store"
)

type Stats struct {
	Hits      uint64
	Misses    uint64
	Evictions uint64
	Sets      uint64
	Deletes   uint64
}

type Cache[T any] interface {
	Get(ctx context.Context, key string) (T, bool, error)
	Set(ctx context.Context, key string, value T, ttl time.Duration) error
	GetOrLoad(ctx context.Context, key string, loader func(ctx context.Context) (T, error)) (T, error)
	Delete(ctx context.Context, key string) error
	Clear(ctx context.Context) error
	Stats() Stats
	Close() error
}

type cache[T any] struct {
	store  store.Store[T]
	loader *loader[T]
}

func New[T any](opts ...Option) (Cache[T], error) {
	cfg := defaultConfig()
	for _, opt := range opts {
		opt(&cfg)
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	s, err := newMemoryStore[T](cfg)
	if err != nil {
		return nil, err
	}

	rec := metrics.NewRecorder(cfg.MetricsNamespace, cfg.MetricsEnabled)
	l := newLoader[T](s, rec, cfg)

	return &cache[T]{store: s, loader: l}, nil
}

func NewWithStore[T any](s store.Store[T], opts ...Option) (Cache[T], error) {
	cfg := defaultConfig()
	for _, opt := range opts {
		opt(&cfg)
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	rec := metrics.NewRecorder(cfg.MetricsNamespace, cfg.MetricsEnabled)
	l := newLoader[T](s, rec, cfg)

	return &cache[T]{store: s, loader: l}, nil
}

func (c *cache[T]) Get(ctx context.Context, key string) (T, bool, error) {
	if key == "" {
		var zero T
		return zero, false, ErrEmptyKey
	}
	val, ok, err := c.store.Get(ctx, key)
	if err == nil {
		if ok {
			c.loader.recordHit()
		} else {
			c.loader.recordMiss()
		}
	}
	return val, ok, err
}

func (c *cache[T]) Set(ctx context.Context, key string, value T, ttl time.Duration) error {
	if key == "" {
		return ErrEmptyKey
	}
	err := c.store.Set(ctx, key, value, ttl)
	if err == nil {
		c.loader.recordSet()
	}
	return err
}

func (c *cache[T]) GetOrLoad(ctx context.Context, key string, fn func(ctx context.Context) (T, error)) (T, error) {
	if key == "" {
		var zero T
		return zero, ErrEmptyKey
	}
	if fn == nil {
		var zero T
		return zero, ErrNilLoader
	}
	return c.loader.GetOrLoad(ctx, key, fn)
}

func (c *cache[T]) Delete(ctx context.Context, key string) error {
	if key == "" {
		return ErrEmptyKey
	}
	err := c.store.Delete(ctx, key)
	if err == nil {
		c.loader.recordDel()
	}
	return err
}

func (c *cache[T]) Clear(ctx context.Context) error {
	return c.store.Clear(ctx)
}

func (c *cache[T]) Stats() Stats {
	return c.loader.Stats()
}

func (c *cache[T]) Close() error {
	c.loader.Close()
	return c.store.Close()
}
