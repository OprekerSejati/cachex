package cachex

import "github.com/OprekerSejati/cachex/store"

func NewHybrid[T any](l1, l2 store.Store[T], opts ...Option) (Cache[T], error) {
	cfg := defaultConfig()
	for _, opt := range opts {
		opt(&cfg)
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	h := store.NewHybrid[T](l1, l2, cfg.TTL)
	return NewWithStore[T](h, opts...)
}
