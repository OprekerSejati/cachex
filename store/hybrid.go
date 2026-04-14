package store

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

const defaultPromotionTTL = 5 * time.Minute

type hybridStore[T any] struct {
	l1           Store[T]
	l2           Store[T]
	promotionTTL time.Duration
	wg           sync.WaitGroup
	closed       atomic.Bool
}

func NewHybrid[T any](l1, l2 Store[T], promotionTTL time.Duration) Store[T] {
	if promotionTTL <= 0 {
		promotionTTL = defaultPromotionTTL
	}
	return &hybridStore[T]{l1: l1, l2: l2, promotionTTL: promotionTTL}
}

func (s *hybridStore[T]) launch(fn func()) {
	if s.closed.Load() {
		return
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		fn()
	}()
}

func (s *hybridStore[T]) Get(ctx context.Context, key string) (T, bool, error) {
	val, ok, err := s.l1.Get(ctx, key)
	if err != nil {
		return val, false, err
	}
	if ok {
		return val, true, nil
	}

	val, ok, err = s.l2.Get(ctx, key)
	if err != nil {
		return val, false, err
	}
	if !ok {
		var zero T
		return zero, false, nil
	}

	promTTL := s.promotionTTL
	if ttler, ok := s.l2.(TTLer); ok {
		if remaining, err := ttler.TTL(ctx, key); err == nil && remaining > 0 {
			promTTL = remaining
		}
	}

	captured := val
	s.launch(func() {
		bgCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.l1.Set(bgCtx, key, captured, promTTL)
	})

	return val, true, nil
}

func (s *hybridStore[T]) GetEx(ctx context.Context, key string) (T, time.Duration, bool, error) {
	val, remaining, ok, err := s.l1.GetEx(ctx, key)
	if err != nil {
		return val, 0, false, err
	}
	if ok {
		return val, remaining, true, nil
	}

	val, remaining, ok, err = s.l2.GetEx(ctx, key)
	if err != nil {
		return val, 0, false, err
	}
	if !ok {
		var zero T
		return zero, 0, false, nil
	}

	promTTL := s.promotionTTL
	if remaining > 0 {
		promTTL = remaining
	}

	captured := val
	s.launch(func() {
		bgCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.l1.Set(bgCtx, key, captured, promTTL)
	})

	return val, remaining, true, nil
}

func (s *hybridStore[T]) Set(ctx context.Context, key string, value T, ttl time.Duration) error {
	if err := s.l1.Set(ctx, key, value, ttl); err != nil {
		return err
	}
	s.launch(func() {
		bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.l2.Set(bgCtx, key, value, ttl)
	})
	return nil
}

func (s *hybridStore[T]) Delete(ctx context.Context, key string) error {
	if err := s.l1.Delete(ctx, key); err != nil {
		return err
	}
	s.launch(func() {
		bgCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.l2.Delete(bgCtx, key)
	})
	return nil
}

func (s *hybridStore[T]) Clear(ctx context.Context) error {
	if err := s.l1.Clear(ctx); err != nil {
		return err
	}
	return s.l2.Clear(ctx)
}

func (s *hybridStore[T]) Close() error {
	s.closed.Store(true)
	s.wg.Wait()
	l1Err := s.l1.Close()
	l2Err := s.l2.Close()
	if l1Err != nil {
		return l1Err
	}
	return l2Err
}
