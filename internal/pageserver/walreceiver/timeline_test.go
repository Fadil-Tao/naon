package walreceiver

import (
	"context"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/timeline"
	"github.com/Fadil-Tao/naon/internal/pageserver/waldecode"
	"github.com/Fadil-Tao/naon/internal/pageserver/walredo"
	"github.com/Fadil-Tao/naon/internal/walrecord"
)

var _ Timeline = (*timeline.Timeline)(nil)

func TestRealTimeline(t *testing.T) {
	c := newCluster(t, time.Hour)
	tl, err := timeline.Create(t.TempDir(), c.tenant, c.timeline, timeline.RootMetadata(start, 17), timeline.DefaultConfig(), timeline.Dependencies{Redo: walredo.Patch{}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tl.Stop)
	run(t, c, tl, fastConfig(c.sks))

	first := c.write(t, walrecord.PageImage{Page: 1, Data: []byte("AAAA")})
	second := c.write(t, walrecord.PagePatch{Page: 1, Ranges: []walrecord.Range{{Off: 1, Data: []byte("BB")}}})
	ctx := context.Background()
	if err := tl.WaitLsn(ctx, second); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		at   lsn.Lsn
		want string
	}{{first, "AAAA"}, {second, "ABBA"}} {
		got, err := tl.Get(ctx, waldecode.PageKey(1), c.at)
		if err != nil || string(got) != c.want {
			t.Fatalf("page 1 @ %s = %q %v, want %q", c.at, got, err, c.want)
		}
	}
}
