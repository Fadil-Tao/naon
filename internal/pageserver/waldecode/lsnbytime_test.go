package waldecode

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/pageserver/timeline"
	"github.com/Fadil-Tao/naon/internal/walrecord"
)

var base = time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)

// commitEvery writes n commits, the i-th at base + i*10s, each rewriting page 1.
func commitEvery(t *testing.T, tl *timeline.Timeline, n int) []CommitPoint {
	t.Helper()
	return commitsFrom(t, tl, base, n)
}

func commitsFrom(t *testing.T, tl *timeline.Timeline, base time.Time, n int) []CommitPoint {
	t.Helper()
	d, err := NewSQLite(tl.LastRecordLsn())
	if err != nil {
		t.Fatal(err)
	}
	var out []CommitPoint
	for i := range n {
		at := base.Add(time.Duration(i) * 10 * time.Second)
		d.Feed(appendRecs(t,
			walrecord.TxnPart{Images: []walrecord.PageImage{{Page: 1, Data: page1(1, 64)}}},
			walrecord.Commit{TxnID: uint64(i + 1), Timestamp: at.UnixNano()},
		))
		for _, b := range drain(t, d) {
			if err := tl.PutBatch(b.Puts, b.EndLsn); err != nil {
				t.Fatal(err)
			}
			out = append(out, CommitPoint{Lsn: b.EndLsn, Time: at})
		}
	}
	return out
}

func same(a, b CommitPoint) bool { return a.Lsn == b.Lsn && a.Time.Equal(b.Time) }

func ctx5(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestLsnByTime(t *testing.T) {
	ctx := ctx5(t)
	tl := newTL(t, cfg(), dependencies)
	if _, err := LsnByTime(ctx, tl, base); !errors.Is(err, ErrNoHistory) {
		t.Fatalf("empty timeline: %v, want ErrNoHistory", err)
	}
	commits := commitEvery(t, tl, 50)

	check := func(ts time.Time, want CommitPoint) {
		t.Helper()
		got, err := LsnByTime(ctx, tl, ts)
		if err != nil || got.Lsn != want.Lsn || !got.Time.Equal(want.Time) {
			t.Fatalf("LsnByTime(%s) = %+v, %v; want %+v", ts.Format(time.TimeOnly), got, err, want)
		}
	}
	for i, c := range commits {
		check(c.Time, c)
		check(c.Time.Add(9*time.Second), c)
		if i > 0 {
			check(c.Time.Add(-time.Nanosecond), commits[i-1])
		}
	}
	check(base.Add(time.Hour), commits[49])
	if _, err := LsnByTime(ctx, tl, base.Add(-time.Second)); !errors.Is(err, ErrNoHistory) || !strings.Contains(err.Error(), "2026-12-07T10:00:00Z") {
		t.Fatalf("before the first commit: %v, want ErrNoHistory naming the oldest commit", err)
	}
	if p, ok, err := Oldest(ctx, tl); err != nil || !ok || !same(p, commits[0]) {
		t.Fatalf("Oldest = %+v %v %v, want %+v", p, ok, err, commits[0])
	}
	if p, ok, err := Latest(ctx, tl); err != nil || !ok || !same(p, commits[49]) {
		t.Fatalf("Latest = %+v %v %v, want %+v", p, ok, err, commits[49])
	}
}

func TestLsnByTimeStopsAtGCCutoff(t *testing.T) {
	ctx := ctx5(t)
	tl := newTL(t, cfg(), dependencies)
	commits := commitEvery(t, tl, 50)
	if err := tl.FlushAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	res, err := tl.GC(ctx, uint64(tl.LastRecordLsn()-commits[25].Lsn))
	if err != nil || res.Cutoff != commits[25].Lsn {
		t.Fatalf("GC cutoff %s, %v; want %s", res.Cutoff, err, commits[25].Lsn)
	}
	if _, err := LsnByTime(ctx, tl, commits[10].Time); !errors.Is(err, ErrNoHistory) {
		t.Fatalf("time below the GC cutoff: %v, want ErrNoHistory", err)
	}
	if got, err := LsnByTime(ctx, tl, commits[30].Time); err != nil || got.Lsn != commits[30].Lsn {
		t.Fatalf("time above the cutoff = %+v, %v; want %s", got, err, commits[30].Lsn)
	}
	if p, ok, err := Oldest(ctx, tl); err != nil || !ok || !same(p, commits[25]) {
		t.Fatalf("Oldest after GC = %+v %v %v, want %+v", p, ok, err, commits[25])
	}
}

func TestCommitTimeSurvivesImagesAndGC(t *testing.T) {
	ctx := ctx5(t)
	deps := dependencies
	deps.KeySpace = SQLiteKeySpace
	c := cfg()
	c.ImageCreationThreshold = 1
	c.ImageDeltaPercent = 0
	tl := newTL(t, c, deps)
	commitEvery(t, tl, 10)
	if err := tl.FlushAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := tl.CreateImageLayers(ctx); err != nil {
		t.Fatal(err)
	}
	hasImage := false
	for _, e := range tl.Layers().Snapshot().Historic() {
		hasImage = hasImage || !e.Desc.IsDelta
	}
	if !hasImage {
		t.Fatal("no image layer")
	}
	more := commitEvery(t, tl, 3)
	if err := tl.FlushAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := tl.CreateImageLayers(ctx); err != nil {
		t.Fatal(err)
	}
	more = append(more, commitEvery(t, tl, 2)...)
	if err := tl.FlushAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	// GC up to the latest commit: the layers under the second image go, and
	// the commit time key must still be readable, so images must hold it.
	res, err := tl.GC(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	deltas := 0
	for _, d := range res.Removed {
		if d.IsDelta {
			deltas++
		}
	}
	if deltas == 0 {
		t.Fatalf("GC removed %v; want the deltas under the newer image gone, which needs images to hold the commit time key", res.Removed)
	}
	last := more[len(more)-1]
	if p, ok, err := Oldest(ctx, tl); err != nil || !ok || p.Lsn != last.Lsn {
		t.Fatalf("Oldest after GC = %+v %v %v, want %s", p, ok, err, last.Lsn)
	}
	if got, err := LsnByTime(ctx, tl, last.Time); err != nil || got.Lsn != last.Lsn {
		t.Fatalf("LsnByTime after GC = %+v, %v", got, err)
	}
	if _, err := LsnByTime(ctx, tl, more[0].Time); !errors.Is(err, ErrNoHistory) {
		t.Fatalf("time GC removed: %v, want ErrNoHistory", err)
	}
}

func TestGCKeepsRetention(t *testing.T) {
	ctx := ctx5(t)
	deps := dependencies
	deps.RetentionLsn = RetentionLsn
	c := cfg()
	c.GCRetention = 200 * time.Second
	tl := newTL(t, c, deps)
	// 50 commits, one every 10s, the last one 10s ago.
	commits := commitsFrom(t, tl, time.Now().Add(-500*time.Second), 50)
	if err := tl.FlushAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	res, err := tl.GC(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	// now-200s falls between commits 29 and 30 (plus the test's own runtime).
	if res.Cutoff != commits[29].Lsn && res.Cutoff != commits[30].Lsn {
		t.Fatalf("cutoff %s, want commit 29 (%s) or 30 (%s)", res.Cutoff, commits[29].Lsn, commits[30].Lsn)
	}
	if got, err := LsnByTime(ctx, tl, commits[31].Time); err != nil || got.Lsn != commits[31].Lsn {
		t.Fatalf("commit inside the retention: %+v, %v", got, err)
	}

	young := newTL(t, c, deps)
	commitsFrom(t, young, time.Now().Add(-100*time.Second), 5)
	if err := young.FlushAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	if res, err := young.GC(ctx, 0); err != nil || res.Cutoff != 0 {
		t.Fatalf("history younger than the retention: cutoff %s, %v; want nothing cut", res.Cutoff, err)
	}
}
