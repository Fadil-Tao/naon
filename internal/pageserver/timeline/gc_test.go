package timeline

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/key"
	"github.com/Fadil-Tao/naon/internal/pageserver/layer"
	"github.com/Fadil-Tao/naon/internal/pageserver/remote"
)

func deltaDesc(a, b uint32, s, e lsn.Lsn) layer.Desc {
	return layer.Desc{KeyRange: rng(a, b), LsnRange: lsn.Range{Start: s, End: e}, IsDelta: true}
}

func imageDesc(a, b uint32, at lsn.Lsn) layer.Desc {
	return layer.Desc{KeyRange: rng(a, b), LsnRange: lsn.Range{Start: at, End: at + 1}}
}

func TestGCPlan(t *testing.T) {
	d1, d2, d3, d4 := deltaDesc(0, 1, 10, 25), deltaDesc(0, 1, 25, 40), deltaDesc(0, 1, 40, 70), deltaDesc(0, 1, 70, 100)
	i1 := imageDesc(0, 1, 45)
	paper := []layer.Desc{d1, d2, i1, d3, d4}

	a, b, c, d, e := imageDesc(0, 1, 1000), deltaDesc(0, 1, 1000, 2000), imageDesc(0, 1, 2000), deltaDesc(0, 1, 2000, 3000), imageDesc(0, 1, 3000)
	neon := []layer.Desc{a, b, c, d, e}

	wide := deltaDesc(0, 100, 10, 40)
	left, right := imageDesc(0, 60, 45), imageDesc(60, 100, 47)

	old, newer := imageDesc(0, 4, 10), imageDesc(0, 4, 20)

	l0 := layer.Desc{KeyRange: key.FullRange(), LsnRange: lsn.Range{Start: 1, End: 11}, IsDelta: true}
	l0Extra := layer.Desc{KeyRange: key.FullRange(), LsnRange: lsn.Range{Start: 2, End: 11}, IsDelta: true}
	l0Empty := layer.Desc{KeyRange: key.FullRange(), LsnRange: lsn.Range{Start: 3, End: 11}, IsDelta: true}
	twoKeys := imageDesc(0, 2, 20)

	cases := []struct {
		name     string
		historic []layer.Desc
		cutoff   lsn.Lsn
		retain   []lsn.Lsn
		want     []layer.Desc
	}{
		{"older deltas replaced by an image", paper, 50, nil, []layer.Desc{d1, d2}},
		{"branch point pins what starts before it", paper, 50, []lsn.Lsn{22}, []layer.Desc{d2}},
		{"any branch point counts", paper, 50, []lsn.Lsn{5, 60}, nil},
		{"no image inside the window", paper, 35, nil, nil},
		{"neon's example: C stays because D builds on it", neon, 2500, nil, []layer.Desc{a, b}},
		{"two images together cover the keys", []layer.Desc{wide, left, right}, 50, nil, []layer.Desc{wide}},
		{"gap in image coverage keeps the layer", []layer.Desc{wide, left}, 50, nil, nil},
		{"image above the cutoff does not count", []layer.Desc{wide, imageDesc(0, 100, 60)}, 50, nil, nil},
		{"an image goes once a newer one exists", []layer.Desc{old, newer}, 30, nil, []layer.Desc{old}},
		{"nothing is old enough", paper, 20, nil, nil},
		{"full-range L0 goes when its keys are covered", []layer.Desc{l0, twoKeys}, 30, nil, []layer.Desc{l0}},
		{"a key without a newer image keeps the L0", []layer.Desc{l0Extra, twoKeys}, 30, nil, nil},
		{"an L0 with no keys is never needed", []layer.Desc{l0Empty}, 30, nil, []layer.Desc{l0Empty}},
	}
	keys := map[layer.Desc][]key.Key{l0: {pg(0), pg(1)}, l0Extra: {pg(0), pg(5)}, wide: {pg(10), pg(70)}}
	keysOf := func(d layer.Desc) ([]key.Key, error) {
		if ks, ok := keys[d]; ok {
			return ks, nil
		}
		if d.KeyRange == key.FullRange() {
			return nil, nil
		}
		return []key.Key{d.KeyRange.Start}, nil
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := gcPlan(c.historic, c.cutoff, c.retain, keysOf)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, c.want) {
				t.Fatalf("gcPlan = %v, want %v", got, c.want)
			}
		})
	}
}

type memRemote struct {
	mu    sync.Mutex
	files map[string][]byte
}

func (m *memRemote) Upload(ctx context.Context, localPath, remotePath string) error {
	b, err := os.ReadFile(localPath)
	if err != nil {
		return err
	}
	return m.Put(ctx, remotePath, b)
}

func (m *memRemote) Download(ctx context.Context, remotePath, localPath string) error {
	b, err := m.Get(ctx, remotePath)
	if err != nil {
		return err
	}
	return os.WriteFile(localPath, b, 0o644)
}

func (m *memRemote) Put(_ context.Context, remotePath string, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.files[remotePath] = slices.Clone(data)
	return nil
}

func (m *memRemote) Get(_ context.Context, remotePath string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.files[remotePath]
	if !ok {
		return nil, fmt.Errorf("%w: %s", remote.ErrNotFound, remotePath)
	}
	return slices.Clone(b), nil
}

func (m *memRemote) List(_ context.Context, remoteDir string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for k := range m.files {
		if name, ok := strings.CutPrefix(k, remoteDir+"/"); ok {
			out = append(out, name)
		}
	}
	return out, nil
}

func (m *memRemote) Delete(_ context.Context, remotePath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.files, remotePath)
	return nil
}

func (m *memRemote) has(path string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.files[path]
	return ok
}

func writeRange(t *testing.T, tl *Timeline, all *[]op, from, to lsn.Lsn) {
	t.Helper()
	var ops []op
	for l := from; l <= to; l++ {
		k := uint32(l % 2)
		ops = append(ops, op{k: k, lsn: l, init: l <= 2, text: fmt.Sprintf("%d,", l)})
	}
	ingest(t, tl, ops)
	flush(t, tl)
	*all = append(*all, ops...)
}

func checkFrom(t *testing.T, tl *Timeline, all []op, from lsn.Lsn) {
	t.Helper()
	for k := uint32(0); k < 2; k++ {
		for at := from; at <= lastLsn(all); at++ {
			want, _ := expect(all, k, at)
			if got, err := get(t, tl, k, at); err != nil || got != want {
				t.Fatalf("key %d @ %s = %q, %v; want %q", k, at, got, err, want)
			}
		}
	}
}

func TestGCRemovesReplacedLayers(t *testing.T) {
	e := newEnv(t)
	st := &memRemote{files: map[string][]byte{}}
	cfg := imageCfg(2)
	cfg.ImageCreationThreshold = 1
	cfg.GCGracePeriod = 10 * time.Millisecond
	cfg.Remote = st
	tl := e.create(t, cfg)
	ctx := ctx5(t)

	var all []op
	writeRange(t, tl, &all, 1, 10)
	writeRange(t, tl, &all, 11, 20)
	createImages(t, tl)
	writeRange(t, tl, &all, 21, 30)
	createImages(t, tl)
	_, before := layerDescs(tl)
	if err := tl.UploadAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	base := remote.TimelinePath(e.tenant, e.id)

	res, err := tl.GC(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if res.Cutoff != 30 || len(res.Removed) != 1 || res.Removed[0].LsnRange.End != 11 {
		t.Fatalf("first GC = cutoff %s, removed %v; want cutoff 0/1E and only the first delta (layers %v)", res.Cutoff, res.Removed, before)
	}
	gone := res.Removed[0]
	if _, err := os.Stat(filepath.Join(e.dir, gone.FileName())); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("removed layer file still on disk: %v", err)
	}
	if _, historic := layerDescs(tl); slices.Contains(historic, gone) {
		t.Fatal("removed layer still in the layer map")
	}
	checkFrom(t, tl, all, res.Cutoff)
	if _, err := get(t, tl, 0, res.Cutoff-1); !errors.Is(err, ErrBelowGCCutoff) {
		t.Fatalf("read below the cutoff: %v, want ErrBelowGCCutoff", err)
	}

	if err := tl.UploadAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	if st.has(base + "/" + gone.FileName()) {
		t.Fatal("removed layer still in remote storage")
	}
	b, err := st.Get(ctx, base+"/"+remote.IndexPartName)
	if err != nil {
		t.Fatal(err)
	}
	ip, err := remote.DecodeIndexPart(b)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := ip.Layers[gone.FileName()]; ok {
		t.Fatal("remote index still lists the removed layer")
	}
	if m, err := DecodeMetadata(ip.Metadata); err != nil || m.LatestGCCutoffLsn != 30 {
		t.Fatalf("remote metadata cutoff = %s, %v; want 0/1E", m.LatestGCCutoffLsn, err)
	}

	if res, err := tl.GC(ctx, 0); err != nil || len(res.Removed) != 0 {
		t.Fatalf("GC again without progress = %v, %v; want nothing", res.Removed, err)
	}

	writeRange(t, tl, &all, 31, 40)
	res, err = tl.GC(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if res.Cutoff != 40 || len(res.Removed) != 2 {
		t.Fatalf("second GC = cutoff %s, removed %v; want the 11-20 delta and the image at 20", res.Cutoff, res.Removed)
	}
	checkFrom(t, tl, all, res.Cutoff)

	tl.Stop()
	reloaded, err := e.load(t, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.LatestGCCutoffLsn() != 40 {
		t.Fatalf("cutoff after reload = %s, want 0/28", reloaded.LatestGCCutoffLsn())
	}
	checkFrom(t, reloaded, all, 40)
}

func TestGCKeepsBranchHistory(t *testing.T) {
	e := newEnv(t)
	cfg := imageCfg(2)
	cfg.ImageCreationThreshold = 1
	cfg.GCGracePeriod = time.Millisecond
	tl := e.create(t, cfg)
	ctx := ctx5(t)
	var all []op
	writeRange(t, tl, &all, 1, 10)
	writeRange(t, tl, &all, 11, 20)
	createImages(t, tl)
	writeRange(t, tl, &all, 21, 30)

	tl.AddRetainLsn(5)
	if res, err := tl.GC(ctx, 0); err != nil || len(res.Removed) != 0 {
		t.Fatalf("GC with a branch at 5 = %v, %v; want nothing removed", res.Removed, err)
	}
	tl.RemoveRetainLsn(5)
	writeRange(t, tl, &all, 31, 32)
	if res, err := tl.GC(ctx, 0); err != nil || len(res.Removed) != 1 {
		t.Fatalf("GC after the branch is gone = %v, %v; want the first delta", res.Removed, err)
	}
	checkFrom(t, tl, all, tl.LatestGCCutoffLsn())
}

func TestGCHorizonAndStop(t *testing.T) {
	cfg := imageCfg(2)
	tl := newEnv(t).create(t, cfg)
	var all []op
	writeRange(t, tl, &all, 1, 10)
	res, err := tl.GC(ctx5(t), 4)
	if err != nil || res.Cutoff != 6 {
		t.Fatalf("horizon 4 at LSN 10 = cutoff %s, %v; want 0/6", res.Cutoff, err)
	}
	if res, _ := tl.GC(ctx5(t), 8); res.Cutoff != 6 {
		t.Fatalf("a larger horizon moved the cutoff back to %s", res.Cutoff)
	}
	tl.Stop()
	if _, err := tl.GC(ctx5(t), 0); !errors.Is(err, ErrStopped) {
		t.Fatalf("GC on a stopped timeline: %v, want ErrStopped", err)
	}
}

func TestGCRetentionCapsCutoff(t *testing.T) {
	cfg := testCfg()
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	cfg.now = func() time.Time { return now }
	cfg.GCRetention = time.Hour
	var asked time.Time
	keep, ok := lsn.Lsn(0), false
	cfg.RetentionLsn = func(_ context.Context, _ *Timeline, ts time.Time) (lsn.Lsn, bool, error) {
		asked = ts
		return keep, ok, nil
	}
	tl := newEnv(t).create(t, cfg)
	ingest(t, tl, genOps(rand.New(rand.NewSource(1)), map[uint32]bool{}, 0, 40, 4))
	flush(t, tl)

	if res, err := tl.GC(ctx5(t), 0); err != nil || res.Cutoff != 0 {
		t.Fatalf("no commit older than the retention: cutoff %s, %v; want 0", res.Cutoff, err)
	}
	if !asked.Equal(now.Add(-time.Hour)) {
		t.Fatalf("asked for %s, want now - retention", asked)
	}
	keep, ok = 16, true
	if res, err := tl.GC(ctx5(t), 0); err != nil || res.Cutoff != 16 {
		t.Fatalf("retention at 16: cutoff %s, %v", res.Cutoff, err)
	}
	keep = tl.LastRecordLsn() + 100
	if res, err := tl.GC(ctx5(t), 0); err != nil || res.Cutoff != tl.LastRecordLsn() {
		t.Fatalf("retention past the horizon: cutoff %s, %v; want the horizon %s", res.Cutoff, err, tl.LastRecordLsn())
	}
	cfg.GCRetention = 0
	off := newEnv(t).create(t, cfg)
	ingest(t, off, genOps(rand.New(rand.NewSource(1)), map[uint32]bool{}, 0, 40, 4))
	flush(t, off)
	keep, ok = 0, false
	if res, err := off.GC(ctx5(t), 0); err != nil || res.Cutoff != off.LastRecordLsn() {
		t.Fatalf("retention off: cutoff %s, %v", res.Cutoff, err)
	}
}
