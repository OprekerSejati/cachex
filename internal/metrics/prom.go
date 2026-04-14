//go:build !no_prometheus

package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

func NewRecorder(namespace string, enabled bool) *Recorder {
	r := newRecorder()
	if !enabled {
		return r
	}
	r.cHit = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: namespace, Name: "hits_total", Help: "Total cache hits",
	})
	r.cMiss = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: namespace, Name: "misses_total", Help: "Total cache misses",
	})
	r.cEvict = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: namespace, Name: "evictions_total", Help: "Total cache evictions",
	})
	r.cSet = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: namespace, Name: "sets_total", Help: "Total cache sets",
	})
	r.cDel = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: namespace, Name: "deletes_total", Help: "Total cache deletes",
	})
	return r
}
