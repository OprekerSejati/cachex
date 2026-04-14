package benchmark

import (
	"context"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OprekerSejati/cachex"
	"github.com/maypok86/otter"
)

const (
	cacheSize = 100_000
	benchTime = 10 * time.Second
)

// Benchmark untuk cachex (W-TinyLFU + 256 Shards)
func BenchmarkCachex(b *testing.B) {
	c, _ := cachex.New[string](
		cachex.WithMaxSize(cacheSize),
		cachex.WithoutMetrics(), // Matikan metrics agar pure throughput
	)
	defer c.Close()
	runBenchmark(b, "cachex", func(key string) {
		_, _, _ = c.Get(context.Background(), key)
	}, func(key string, val string) {
		_ = c.Set(context.Background(), key, val, 5*time.Minute)
	})
}

// Benchmark untuk Otter (S3-FIFO / W-TinyLFU)
func BenchmarkOtter(b *testing.B) {
	c, _ := otter.MustBuilder[string, string](cacheSize).
		CollectStats().
		Cost(func(key string, value string) uint32 { return 1 }).
		Build()
	runBenchmark(b, "otter", func(key string) {
		_, _ = c.Get(key)
	}, func(key string, val string) {
		c.Set(key, val)
	})
}

// Fungsi pembantu untuk menjalankan beban kerja Zipfian
func runBenchmark(b *testing.B, name string, getter func(string), setter func(string, string)) {
	var workerSeed atomic.Uint64
	workerSeed.Store(42)
	b.Helper()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		seed := int64(workerSeed.Add(1))
		rng := rand.New(rand.NewSource(seed))
		zipf := rand.NewZipf(rng, 1.01, 1, cacheSize*10)
		for pb.Next() {
			key := fmt.Sprintf("key:%d", zipf.Uint64())
			if rng.Float64() < 0.9 { // 90% Read
				getter(key)
			} else { // 10% Write
				setter(key, "value")
			}
		}
	})
}