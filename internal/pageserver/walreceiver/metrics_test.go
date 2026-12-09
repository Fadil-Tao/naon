package walreceiver

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestIngestMetrics(t *testing.T) {
	c := newCluster(t, time.Hour)
	tl := newFakeTL()
	cfg := fastConfig(c.sks)
	cfg.Backoff = time.Minute
	counter := walIngested.WithLabelValues(c.tenant.String(), c.timeline.String())
	before := testutil.ToFloat64(counter)
	run(t, c, tl, cfg)
	end := c.write(t, image(1), image(2))
	waitLast(t, tl, end)
	if got := testutil.ToFloat64(counter) - before; got != float64(end-start) {
		t.Fatalf("ingested bytes = %v, want %d", got, end-start)
	}
}
