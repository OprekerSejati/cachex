package cachex

import "github.com/OprekerSejati/cachex/store"

func newMemoryStore[T any](cfg Config) (store.Store[T], error) {
	return store.NewMemory[T](cfg.MaxSize, cfg.TTL, cfg.JitterFraction), nil
}
