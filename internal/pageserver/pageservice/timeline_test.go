package pageservice

import (
	"errors"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/layer/inmemory"
	"github.com/Fadil-Tao/naon/internal/pageserver/timeline"
	"github.com/Fadil-Tao/naon/internal/pageserver/value"
	"github.com/Fadil-Tao/naon/internal/pageserver/waldecode"
	"github.com/Fadil-Tao/naon/internal/pageserver/walredo"
)

var _ Reader = (*timeline.Timeline)(nil)

func TestRealTimeline(t *testing.T) {
	tl, err := timeline.Create(t.TempDir(), ids.NewTenantID(), ids.NewTimelineID(), timeline.RootMetadata(0x100, 17), timeline.DefaultConfig(), timeline.Dependencies{Redo: walredo.Patch{}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tl.Stop)
	put := func(v value.Value, at, end lsn.Lsn) {
		if err := tl.PutBatch([]inmemory.Put{{Key: waldecode.PageKey(1), Lsn: at, Value: v}}, end); err != nil {
			t.Error(err)
		}
	}
	put(value.Image([]byte("AAAA")), 0x108, 0x110)
	c := newFixtureFor(t, tl.TenantID(), tl.ID(), tl, 5*time.Second).client(t)

	go func() {
		time.Sleep(50 * time.Millisecond)
		put(value.Record(value.PagePatch{Ranges: []value.PatchRange{{Off: 1, Data: []byte("BB")}}}), 0x118, 0x120)
	}()
	for _, tc := range []struct {
		at   lsn.Lsn
		want string
	}{{0x120, "ABBA"}, {0x110, "AAAA"}} {
		p, err := c.GetPage(1, tc.at)
		if err != nil || string(p) != tc.want {
			t.Fatalf("page 1 @ %s = %q %v, want %q", tc.at, p, err, tc.want)
		}
	}
	if _, err := c.GetPage(2, 0x120); !errors.Is(err, ErrNotFound) {
		t.Fatalf("page 2: got %v, want ErrNotFound", err)
	}
}
