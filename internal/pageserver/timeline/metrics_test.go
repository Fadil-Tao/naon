package timeline

import (
	"context"
	"errors"
	"math/rand"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

type failOnceRemote struct {
	*memRemote
	failed atomic.Bool
}

func (f *failOnceRemote) Upload(ctx context.Context, localPath, remotePath string) error {
	if f.failed.CompareAndSwap(false, true) {
		return errors.New("simulated S3 outage")
	}
	return f.memRemote.Upload(ctx, localPath, remotePath)
}

func TestPageserverMetrics(t *testing.T) {
	cfg := imageCfg(4)
	cfg.ImageCreationThreshold = 1
	remote := &failOnceRemote{memRemote: &memRemote{files: map[string][]byte{}}}
	cfg.Remote = remote
	tl := newEnv(t).create(t, cfg)
	r := rand.New(rand.NewSource(3))
	seen := map[uint32]bool{}

	f0, i0, g0, gr0, u0 := testutil.ToFloat64(flushes), testutil.ToFloat64(imagesCreated), testutil.ToFloat64(gcRuns), testutil.ToFloat64(gcRemoved), testutil.ToFloat64(uploadErrors)
	var all []op
	for range 3 {
		ops := genOps(r, seen, lastOrZero(all), 6, 4)
		ingest(t, tl, ops)
		all = append(all, ops...)
		flush(t, tl)
		createImages(t, tl)
	}
	if n := testutil.ToFloat64(flushes) - f0; n != 3 {
		t.Fatalf("flushes went up by %v, want 3", n)
	}
	images := testutil.ToFloat64(imagesCreated) - i0
	if images < 1 {
		t.Fatalf("images went up by %v", images)
	}
	stats := tl.LayerStats()
	if stats["l0"].Count != 3 || stats["l0"].Bytes == 0 || stats["image"].Count != int(images) || stats["image"].Bytes == 0 {
		t.Fatalf("layer stats = %+v, want 3 L0 and %v images with bytes", stats, images)
	}
	if err := tl.UploadAndWait(ctx5(t)); err != nil {
		t.Fatal(err)
	}
	if n := testutil.ToFloat64(uploadErrors) - u0; n != 1 {
		t.Fatalf("upload errors went up by %v, want 1", n)
	}
	res, err := tl.GC(ctx5(t), 0)
	if err != nil {
		t.Fatal(err)
	}
	if testutil.ToFloat64(gcRuns)-g0 != 1 || testutil.ToFloat64(gcRemoved)-gr0 != float64(len(res.Removed)) {
		t.Fatalf("gc runs +%v removed +%v, want 1 and %d", testutil.ToFloat64(gcRuns)-g0, testutil.ToFloat64(gcRemoved)-gr0, len(res.Removed))
	}
}
