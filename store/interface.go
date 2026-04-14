package store

import (
	"context"
	"time"
)

type Store[T any] interface {
	Get(ctx context.Context, key string) (T, bool, error)
	GetEx(ctx context.Context, key string) (T, time.Duration, bool, error)
	Set(ctx context.Context, key string, value T, ttl time.Duration) error
	Delete(ctx context.Context, key string) error
	Clear(ctx context.Context) error
	Close() error
}

type TTLer interface {
	TTL(ctx context.Context, key string) (time.Duration, error)
}

type Codec[T any] interface {
	Marshal(v T) ([]byte, error)
	Unmarshal(data []byte) (T, error)
}
