package cachex

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/OprekerSejati/cachex/internal/metrics"
	"github.com/OprekerSejati/cachex/internal/singleflight"
	"github.com/OprekerSejati/cachex/store"
)

const maxBgRefreshWorkers = 1000

type loader[T any] struct {
	store  store.Store[T]
	sf     singleflight.Group[T]
	rec    *metrics.Recorder
	cfg    Config
	sem    chan struct{}
	stopCh chan struct{}
	wg     sync.WaitGroup
	closed atomic.Bool
}

func newLoader[T any](s store.Store[T], rec *metrics.Recorder, cfg Config) *loader[T] {
	return &loader[T]{
		store:  s,
		rec:    rec,
		cfg:    cfg,
		sem:    make(chan struct{}, maxBgRefreshWorkers),
		stopCh: make(chan struct{}),
	}
}

func (l *loader[T]) recordHit()  { l.rec.RecordHit() }
func (l *loader[T]) recordMiss() { l.rec.RecordMiss() }
func (l *loader[T]) recordSet()  { l.rec.RecordSet() }
func (l *loader[T]) recordDel()  { l.rec.RecordDelete() }

func (l *loader[T]) Stats() Stats {
	s := l.rec.Snapshot()
	return Stats{
		Hits:      s.Hits,
		Misses:    s.Misses,
		Evictions: s.Evictions,
		Sets:      s.Sets,
		Deletes:   s.Deletes,
	}
}

func (l *loader[T]) Close() {
	if l.closed.CompareAndSwap(false, true) {
		close(l.stopCh)
		l.wg.Wait()
	}
}

func (l *loader[T]) GetOrLoad(ctx context.Context, key string, fn func(ctx context.Context) (T, error)) (T, error) {
	val, remaining, ok, err := l.store.GetEx(ctx, key)
	if err != nil {
		return val, err
	}
	if ok {
		l.rec.RecordHit()
		if l.cfg.StaleWhileRevalidate && l.cfg.RefreshBeforeExpiry > 0 && remaining < l.cfg.RefreshBeforeExpiry {
			l.scheduleRefresh(key, fn)
		}
		return val, nil
	}

	l.rec.RecordMiss()
	return l.load(ctx, key, fn)
}

func (l *loader[T]) load(ctx context.Context, key string, fn func(ctx context.Context) (T, error)) (T, error) {
	val, _, err := l.sf.Do(ctx, key, func(ctx context.Context) (T, error) {
		v, e := fn(ctx)
		if e != nil {
			var zero T
			return zero, &LoaderError{Key: key, Err: e}
		}
		if storeErr := l.store.Set(ctx, key, v, l.cfg.TTL); storeErr != nil {
			return v, storeErr
		}
		return v, nil
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return val, nil
}

func (l *loader[T]) scheduleRefresh(key string, fn func(context.Context) (T, error)) {
	if l.closed.Load() {
		return
	}
	select {
	case l.sem <- struct{}{}:
	default:
		return
	}
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		defer func() { <-l.sem }()
		select {
		case <-l.stopCh:
			return
		default:
		}
		bgCtx, cancel := context.WithTimeout(context.Background(), l.cfg.TTL)
		defer cancel()
		_ = time.Now()
		l.load(bgCtx, key, fn)
	}()
}
