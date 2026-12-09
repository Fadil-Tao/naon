package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestDiskFree(t *testing.T) {
	if n := DiskFree(t.TempDir()); n <= 0 {
		t.Fatalf("DiskFree = %v, want positive", n)
	}
	if n := DiskFree("/no/such/dir"); n != -1 {
		t.Fatalf("DiskFree(missing) = %v, want -1", n)
	}
}

func TestSampleCount(t *testing.T) {
	h := prometheus.NewHistogram(prometheus.HistogramOpts{Name: "x", Buckets: Seconds})
	h.Observe(.2)
	h.Observe(3)
	if n := SampleCount(h); n != 2 {
		t.Fatalf("SampleCount = %d, want 2", n)
	}
}
