//go:build no_otel

package cachex

func WithTracing[T any](c Cache[T]) Cache[T] {
	return c
}
