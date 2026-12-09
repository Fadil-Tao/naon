// Package metrics holds what every naon service exports to Prometheus besides
// its own metrics: free disk for its data directory, and the HTTP handler.
// The default registry already carries Go runtime and process metrics.
package metrics

import (
	"net/http"
	"syscall"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"
)

// Handler serves every registered metric in the Prometheus text format.
func Handler() http.Handler { return promhttp.Handler() }

// RegisterDiskFree exports naon_disk_free_bytes for the filesystem holding dir.
func RegisterDiskFree(dir string) {
	prometheus.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name:        "naon_disk_free_bytes",
		Help:        "Free bytes on the filesystem holding the data directory.",
		ConstLabels: prometheus.Labels{"dir": dir},
	}, func() float64 { return DiskFree(dir) }))
}

// DiskFree is the free space, in bytes, of the filesystem holding dir, or -1.
func DiskFree(dir string) float64 {
	var st syscall.Statfs_t
	if syscall.Statfs(dir, &st) != nil {
		return -1
	}
	return float64(st.Bavail) * float64(st.Bsize)
}

// Seconds are histogram buckets for request and commit latency, 1 ms to 30 s.
var Seconds = []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30}

// SampleCount is how many observations h has seen; for tests.
func SampleCount(h prometheus.Observer) uint64 {
	var m dto.Metric
	if err := h.(prometheus.Metric).Write(&m); err != nil {
		return 0
	}
	return m.GetHistogram().GetSampleCount()
}
