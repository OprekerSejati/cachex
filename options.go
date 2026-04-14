package cachex

import (
	"fmt"
	"time"
)

type Config struct {
	TTL                  time.Duration
	MaxSize              int
	MetricsNamespace     string
	MetricsEnabled       bool
	OTelEnabled          bool
	StaleWhileRevalidate bool
	RefreshBeforeExpiry  time.Duration
	JitterFraction       float64
}

func defaultConfig() Config {
	return Config{
		TTL:              5 * time.Minute,
		MaxSize:          10_000,
		MetricsEnabled:   true,
		MetricsNamespace: "cachex",
		JitterFraction:   0.1,
	}
}

func (c Config) validate() error {
	if c.MaxSize <= 0 {
		return fmt.Errorf("cachex: maxSize must be > 0, got %d", c.MaxSize)
	}
	if c.JitterFraction < 0 {
		return fmt.Errorf("cachex: jitter must be >= 0, got %f", c.JitterFraction)
	}
	if c.StaleWhileRevalidate && c.RefreshBeforeExpiry > 0 && c.RefreshBeforeExpiry >= c.TTL {
		return fmt.Errorf("cachex: refreshBeforeExpiry (%v) must be < TTL (%v)", c.RefreshBeforeExpiry, c.TTL)
	}
	return nil
}

type Option func(*Config)

func WithTTL(ttl time.Duration) Option {
	return func(c *Config) { c.TTL = ttl }
}

func WithMaxSize(n int) Option {
	return func(c *Config) { c.MaxSize = n }
}

func WithMetrics(namespace string) Option {
	return func(c *Config) {
		c.MetricsEnabled = true
		c.MetricsNamespace = namespace
	}
}

func WithoutMetrics() Option {
	return func(c *Config) { c.MetricsEnabled = false }
}

func WithOTel() Option {
	return func(c *Config) { c.OTelEnabled = true }
}

func WithStaleWhileRevalidate() Option {
	return func(c *Config) { c.StaleWhileRevalidate = true }
}

func WithRefreshBeforeExpiry(d time.Duration) Option {
	return func(c *Config) { c.RefreshBeforeExpiry = d }
}

func WithJitter(fraction float64) Option {
	return func(c *Config) { c.JitterFraction = fraction }
}
