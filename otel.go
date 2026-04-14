//go:build !no_otel

package cachex

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const tracerName = "github.com/OprekerSejati/cachex"

type otelCache[T any] struct {
	inner  Cache[T]
	tracer trace.Tracer
}

func WithTracing[T any](c Cache[T]) Cache[T] {
	return &otelCache[T]{
		inner:  c,
		tracer: otel.Tracer(tracerName),
	}
}

func (o *otelCache[T]) Get(ctx context.Context, key string) (T, bool, error) {
	ctx, span := o.tracer.Start(ctx, "cachex.Get", trace.WithAttributes(
		attribute.String("cache.key", key),
	))
	defer span.End()

	val, ok, err := o.inner.Get(ctx, key)
	span.SetAttributes(attribute.Bool("cache.hit", ok))
	if err != nil {
		span.RecordError(err)
	}
	return val, ok, err
}

func (o *otelCache[T]) Set(ctx context.Context, key string, value T, ttl time.Duration) error {
	ctx, span := o.tracer.Start(ctx, "cachex.Set", trace.WithAttributes(
		attribute.String("cache.key", key),
		attribute.Int64("cache.ttl_ms", ttl.Milliseconds()),
	))
	defer span.End()

	err := o.inner.Set(ctx, key, value, ttl)
	if err != nil {
		span.RecordError(err)
	}
	return err
}

func (o *otelCache[T]) GetOrLoad(ctx context.Context, key string, loader func(ctx context.Context) (T, error)) (T, error) {
	ctx, span := o.tracer.Start(ctx, "cachex.GetOrLoad", trace.WithAttributes(
		attribute.String("cache.key", key),
	))
	defer span.End()

	val, err := o.inner.GetOrLoad(ctx, key, loader)
	if err != nil {
		span.RecordError(err)
	}
	return val, err
}

func (o *otelCache[T]) Delete(ctx context.Context, key string) error {
	ctx, span := o.tracer.Start(ctx, "cachex.Delete", trace.WithAttributes(
		attribute.String("cache.key", key),
	))
	defer span.End()

	err := o.inner.Delete(ctx, key)
	if err != nil {
		span.RecordError(err)
	}
	return err
}

func (o *otelCache[T]) Clear(ctx context.Context) error {
	ctx, span := o.tracer.Start(ctx, "cachex.Clear")
	defer span.End()

	err := o.inner.Clear(ctx)
	if err != nil {
		span.RecordError(err)
	}
	return err
}

func (o *otelCache[T]) Stats() Stats  { return o.inner.Stats() }
func (o *otelCache[T]) Close() error  { return o.inner.Close() }
