package acceptor

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Fadil-Tao/naon/internal/metrics"
	"github.com/Fadil-Tao/naon/internal/safekeeper/protocol"
)

func TestAppendMetrics(t *testing.T) {
	a, _ := newAcceptor(t)
	elect(t, a, 1, start, h(protocol.TermLsn{Term: 1, Lsn: start}))
	bytes0, syncs0 := testutil.ToFloat64(appendedBytes), metrics.SampleCount(fsyncSeconds)
	data := recs(t, 3)
	appendRecs(t, a, 1, 3, 0)
	if got := testutil.ToFloat64(appendedBytes) - bytes0; got != float64(len(data)) {
		t.Fatalf("appended bytes = %v, want %d", got, len(data))
	}
	if n := metrics.SampleCount(fsyncSeconds) - syncs0; n != 1 {
		t.Fatalf("fsync samples = %d, want 1", n)
	}
}
