package store

import (
	"context"
	"hash/maphash"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/OprekerSejati/cachex/internal/eviction"
)

const (
	numShards     = 256
	accessBufSize = 64
)

type entry[T any] struct {
	value     T
	expiresAt int64
	hash      uint64
}

func (e *entry[T]) expired(now int64) bool {
	return e.expiresAt != 0 && now > e.expiresAt
}

type accessItem struct {
	key  string
	hash uint64
}

type shard[T any] struct {
	mu        sync.RWMutex
	items     map[string]*entry[T]
	policy    *eviction.WTinyLFU
	accessBuf chan accessItem
}

func (s *shard[T]) evictOne() bool {
	key := s.policy.Evict()
	if key == "" {
		return false
	}
	delete(s.items, key)
	return true
}

type memoryStore[T any] struct {
	shards     [numShards]shard[T]
	maxSize    int
	totalItems atomic.Int64
	seed       maphash.Seed
	closed     atomic.Bool
	jitter     float64
	stopGC     chan struct{}
	gcWg       sync.WaitGroup
}

func NewMemory[T any](maxSize int, defaultTTL time.Duration, jitter float64) Store[T] {
	perShard := max(1, maxSize/numShards)
	initCap := min(perShard, 64)

	gcInterval := defaultTTL / 2
	if gcInterval <= 0 {
		gcInterval = 30 * time.Second
	}

	s := &memoryStore[T]{
		maxSize: maxSize,
		seed:    maphash.MakeSeed(),
		jitter:  jitter,
		stopGC:  make(chan struct{}),
	}
	for i := range s.shards {
		s.shards[i].items = make(map[string]*entry[T], initCap)
		s.shards[i].policy = eviction.NewWTinyLFU(perShard)
		s.shards[i].accessBuf = make(chan accessItem, accessBufSize)
	}

	s.gcWg.Add(numShards)
	for i := range numShards {
		go s.runShardGC(i, gcInterval)
	}

	return s
}

func (s *memoryStore[T]) shardAt(key string) (int, *shard[T]) {
	h := maphash.String(s.seed, key)
	idx := int(h & (numShards - 1))
	return idx, &s.shards[idx]
}

func (s *memoryStore[T]) jitterDuration(ttl time.Duration) time.Duration {
	if s.jitter == 0 || ttl == 0 {
		return ttl
	}
	delta := float64(ttl) * s.jitter
	offset := rand.Float64()*2*delta - delta
	return ttl + time.Duration(offset)
}

func (s *memoryStore[T]) Get(_ context.Context, key string) (T, bool, error) {
	_, sh := s.shardAt(key)
	sh.mu.RLock()
	e, ok := sh.items[key]
	if !ok || e.expired(time.Now().UnixNano()) {
		sh.mu.RUnlock()
		var zero T
		return zero, false, nil
	}
	val := e.value
	h := e.hash
	sh.mu.RUnlock()
	select {
	case sh.accessBuf <- accessItem{key: key, hash: h}:
	default:
	}
	return val, true, nil
}

func (s *memoryStore[T]) GetEx(_ context.Context, key string) (T, time.Duration, bool, error) {
	_, sh := s.shardAt(key)
	sh.mu.RLock()
	now := time.Now().UnixNano()
	e, ok := sh.items[key]
	if !ok || e.expired(now) {
		sh.mu.RUnlock()
		var zero T
		return zero, 0, false, nil
	}
	val := e.value
	h := e.hash
	var remaining time.Duration
	if e.expiresAt > 0 {
		remaining = time.Duration(e.expiresAt - now)
	}
	sh.mu.RUnlock()
	select {
	case sh.accessBuf <- accessItem{key: key, hash: h}:
	default:
	}
	return val, remaining, true, nil
}

func (s *memoryStore[T]) Set(_ context.Context, key string, value T, ttl time.Duration) error {
	if s.closed.Load() {
		return ErrClosed
	}
	ttl = s.jitterDuration(ttl)
	var expiresAt int64
	if ttl > 0 {
		expiresAt = time.Now().Add(ttl).UnixNano()
	}

	h := maphash.String(s.seed, key)
	newEntry := &entry[T]{value: value, expiresAt: expiresAt, hash: h}

	shardIdx, sh := s.shardAt(key)
	sh.mu.Lock()

	now := time.Now().UnixNano()
	existing, exists := sh.items[key]
	isExpired := exists && existing.expired(now)

	if exists && !isExpired {
		sh.policy.Access(key, h)
		sh.items[key] = newEntry
		sh.mu.Unlock()
		return nil
	}

	if isExpired {
		sh.policy.Remove(key)
		delete(sh.items, key)
		s.totalItems.Add(-1)
	}

	evicted := sh.policy.Add(key, h)
	sh.items[key] = newEntry
	s.totalItems.Add(1)
	if evicted != "" {
		delete(sh.items, evicted)
		s.totalItems.Add(-1)
	}

	if s.totalItems.Load() > int64(s.maxSize) {
		sh.mu.Unlock()
		s.evictFromAnyShard(shardIdx)
		return nil
	}

	sh.mu.Unlock()
	return nil
}

func (s *memoryStore[T]) evictFromAnyShard(skipIdx int) {
	for i := 1; i < numShards; i++ {
		sh := &s.shards[(skipIdx+i)%numShards]
		sh.mu.Lock()
		if len(sh.items) > 0 {
			if sh.evictOne() {
				s.totalItems.Add(-1)
			}
			sh.mu.Unlock()
			return
		}
		sh.mu.Unlock()
	}
}

func (s *memoryStore[T]) Delete(_ context.Context, key string) error {
	_, sh := s.shardAt(key)
	sh.mu.Lock()
	_, exists := sh.items[key]
	if exists {
		sh.policy.Remove(key)
		delete(sh.items, key)
		s.totalItems.Add(-1)
	}
	sh.mu.Unlock()
	return nil
}

func (s *memoryStore[T]) Clear(_ context.Context) error {
	perShard := max(1, s.maxSize/numShards)
	initCap := min(perShard, 64)
	for i := range s.shards {
		s.shards[i].mu.Lock()
		n := int64(len(s.shards[i].items))
		s.shards[i].items = make(map[string]*entry[T], initCap)
		s.shards[i].policy = eviction.NewWTinyLFU(perShard)
		s.shards[i].mu.Unlock()
		if n > 0 {
			s.totalItems.Add(-n)
		}
	}
	return nil
}

func (s *memoryStore[T]) Close() error {
	if s.closed.CompareAndSwap(false, true) {
		close(s.stopGC)
		s.gcWg.Wait()
	}
	return nil
}

func (s *memoryStore[T]) runShardGC(idx int, interval time.Duration) {
	defer s.gcWg.Done()
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-tick.C:
			sh := &s.shards[idx]
			sh.mu.Lock()
		drain:
			for {
				select {
				case item := <-sh.accessBuf:
					sh.policy.Access(item.key, item.hash)
				default:
					break drain
				}
			}
			now := time.Now().UnixNano()
			var n int64
			for k, e := range sh.items {
				if e.expired(now) {
					sh.policy.Remove(k)
					delete(sh.items, k)
					n++
				}
			}
			sh.mu.Unlock()
			if n > 0 {
				s.totalItems.Add(-n)
			}
		case <-s.stopGC:
			return
		}
	}
}

var ErrClosed = storeError("cache is closed")

type storeError string

func (e storeError) Error() string { return "cachex: " + string(e) }
