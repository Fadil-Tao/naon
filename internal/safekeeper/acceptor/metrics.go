package acceptor

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/Fadil-Tao/naon/internal/metrics"
)

var (
	appendedBytes = promauto.NewCounter(prometheus.CounterOpts{
		Name: "naon_sk_append_bytes_total", Help: "WAL bytes appended and synced.",
	})
	fsyncSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "naon_sk_fsync_seconds", Help: "Time to sync appended WAL to disk; commits wait for it.", Buckets: metrics.Seconds,
	})
)
