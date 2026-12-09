package pageservice

import (
	"context"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/metrics"
	"github.com/Fadil-Tao/naon/internal/pageserver/key"
)

func TestGetPageMetrics(t *testing.T) {
	f := newFixture(t, readerFunc(func(context.Context, key.Key, lsn.Lsn) ([]byte, error) { return []byte("p"), nil }), time.Second)
	before := metrics.SampleCount(getPageSeconds)
	c := f.client(t)
	for range 3 {
		if _, err := c.GetPage(1, 0x160); err != nil {
			t.Fatal(err)
		}
	}
	if n := metrics.SampleCount(getPageSeconds) - before; n != 3 {
		t.Fatalf("getpage samples = %d, want 3", n)
	}
}
