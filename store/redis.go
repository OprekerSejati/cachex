package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/redis/rueidis"
)

type jsonCodec[T any] struct{}

func (jsonCodec[T]) Marshal(v T) ([]byte, error) {
	return json.Marshal(v)
}

func (jsonCodec[T]) Unmarshal(data []byte) (T, error) {
	var v T
	err := json.Unmarshal(data, &v)
	return v, err
}

type redisStore[T any] struct {
	client rueidis.Client
	prefix string
	codec  Codec[T]
}

type RedisOptions[T any] struct {
	InitAddress  []string
	KeyPrefix    string
	ClientOption rueidis.ClientOption
	Codec        Codec[T]
}

func NewRedis[T any](opts RedisOptions[T]) (Store[T], error) {
	o := opts.ClientOption
	if len(opts.InitAddress) > 0 {
		o.InitAddress = opts.InitAddress
	}
	if len(o.InitAddress) == 0 {
		o.InitAddress = []string{"127.0.0.1:6379"}
	}

	client, err := rueidis.NewClient(o)
	if err != nil {
		return nil, fmt.Errorf("cachex/store: redis connect: %w", err)
	}

	codec := opts.Codec
	if codec == nil {
		codec = jsonCodec[T]{}
	}

	return &redisStore[T]{client: client, prefix: opts.KeyPrefix, codec: codec}, nil
}

func (s *redisStore[T]) prefixed(key string) string {
	if s.prefix == "" {
		return key
	}
	return s.prefix + ":" + key
}

func (s *redisStore[T]) Get(ctx context.Context, key string) (T, bool, error) {
	cmd := s.client.B().Get().Key(s.prefixed(key)).Build()
	res := s.client.Do(ctx, cmd)

	if res.Error() != nil {
		if rueidis.IsRedisNil(res.Error()) {
			var zero T
			return zero, false, nil
		}
		var zero T
		return zero, false, fmt.Errorf("cachex/store: redis get: %w", res.Error())
	}

	raw, err := res.AsBytes()
	if err != nil {
		var zero T
		return zero, false, fmt.Errorf("cachex/store: redis decode: %w", err)
	}

	val, err := s.codec.Unmarshal(raw)
	if err != nil {
		var zero T
		return zero, false, fmt.Errorf("cachex/store: redis unmarshal: %w", err)
	}

	return val, true, nil
}

func (s *redisStore[T]) GetEx(ctx context.Context, key string) (T, time.Duration, bool, error) {
	pk := s.prefixed(key)
	cmds := s.client.DoMulti(ctx,
		s.client.B().Get().Key(pk).Build(),
		s.client.B().Pttl().Key(pk).Build(),
	)

	if cmds[0].Error() != nil {
		if rueidis.IsRedisNil(cmds[0].Error()) {
			var zero T
			return zero, 0, false, nil
		}
		var zero T
		return zero, 0, false, fmt.Errorf("cachex/store: redis getex: %w", cmds[0].Error())
	}

	raw, err := cmds[0].AsBytes()
	if err != nil {
		var zero T
		return zero, 0, false, fmt.Errorf("cachex/store: redis getex decode: %w", err)
	}

	val, err := s.codec.Unmarshal(raw)
	if err != nil {
		var zero T
		return zero, 0, false, fmt.Errorf("cachex/store: redis getex unmarshal: %w", err)
	}

	var remaining time.Duration
	if ms, pttlErr := cmds[1].AsInt64(); pttlErr == nil && ms > 0 {
		remaining = time.Duration(ms) * time.Millisecond
	}

	return val, remaining, true, nil
}

func (s *redisStore[T]) Set(ctx context.Context, key string, value T, ttl time.Duration) error {
	raw, err := s.codec.Marshal(value)
	if err != nil {
		return fmt.Errorf("cachex/store: redis marshal: %w", err)
	}

	var cmd rueidis.Completed
	if ttl > 0 {
		cmd = s.client.B().Set().Key(s.prefixed(key)).Value(rueidis.BinaryString(raw)).Px(ttl).Build()
	} else {
		cmd = s.client.B().Set().Key(s.prefixed(key)).Value(rueidis.BinaryString(raw)).Build()
	}

	if err := s.client.Do(ctx, cmd).Error(); err != nil {
		return fmt.Errorf("cachex/store: redis set: %w", err)
	}
	return nil
}

func (s *redisStore[T]) Delete(ctx context.Context, key string) error {
	cmd := s.client.B().Unlink().Key(s.prefixed(key)).Build()
	if err := s.client.Do(ctx, cmd).Error(); err != nil {
		return fmt.Errorf("cachex/store: redis unlink: %w", err)
	}
	return nil
}

func (s *redisStore[T]) Clear(ctx context.Context) error {
	if s.prefix == "" {
		cmd := s.client.B().Flushdb().Build()
		if err := s.client.Do(ctx, cmd).Error(); err != nil {
			return fmt.Errorf("cachex/store: redis flushdb: %w", err)
		}
		return nil
	}

	pattern := s.prefix + ":*"
	var cursor uint64

	for {
		cmd := s.client.B().Scan().Cursor(cursor).Match(pattern).Count(100).Build()
		res := s.client.Do(ctx, cmd)
		if res.Error() != nil {
			return fmt.Errorf("cachex/store: redis scan: %w", res.Error())
		}

		scanEntry, err := res.AsScanEntry()
		if err != nil {
			return fmt.Errorf("cachex/store: redis scan entry: %w", err)
		}

		if len(scanEntry.Elements) > 0 {
			unlinkCmd := s.client.B().Unlink().Key(scanEntry.Elements...).Build()
			if err := s.client.Do(ctx, unlinkCmd).Error(); err != nil {
				return fmt.Errorf("cachex/store: redis unlink batch: %w", err)
			}
		}

		cursor = scanEntry.Cursor
		if cursor == 0 {
			break
		}
	}

	return nil
}

func (s *redisStore[T]) TTL(ctx context.Context, key string) (time.Duration, error) {
	cmd := s.client.B().Pttl().Key(s.prefixed(key)).Build()
	ms, err := s.client.Do(ctx, cmd).AsInt64()
	if err != nil {
		return 0, fmt.Errorf("cachex/store: redis pttl: %w", err)
	}
	if ms <= 0 {
		return 0, nil
	}
	return time.Duration(ms) * time.Millisecond, nil
}

func (s *redisStore[T]) Close() error {
	s.client.Close()
	return nil
}
