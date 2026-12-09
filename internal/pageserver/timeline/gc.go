package timeline

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/Fadil-Tao/naon/internal/iox"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/key"
	"github.com/Fadil-Tao/naon/internal/pageserver/layer"
	"github.com/Fadil-Tao/naon/internal/pageserver/layermap"
	"github.com/Fadil-Tao/naon/internal/pageserver/value"
)

type GCResult struct {
	Cutoff  lsn.Lsn
	Removed []layer.Desc
}

type keysFunc func(layer.Desc) ([]key.Key, error)

func gcPlan(historic []layer.Desc, cutoff lsn.Lsn, retain []lsn.Lsn, keysOf keysFunc) ([]layer.Desc, error) {
	var images []layer.Desc
	for _, d := range historic {
		if !d.IsDelta && d.ImageLsn() < cutoff {
			images = append(images, d)
		}
	}
	var out []layer.Desc
	for _, d := range historic {
		if d.LsnRange.End > cutoff {
			continue
		}
		if slices.ContainsFunc(retain, func(r lsn.Lsn) bool { return d.LsnRange.Start <= r }) {
			continue
		}
		if !d.IsDelta {
			if !imagesCover(images, d.KeyRange, d.LsnRange.End, cutoff) {
				continue
			}
		} else {
			keys, err := keysOf(d)
			if err != nil {
				return nil, err
			}
			if !keysCovered(images, keys, d.LsnRange.End, cutoff) {
				continue
			}
		}
		out = append(out, d)
	}
	return out, nil
}

func keysCovered(images []layer.Desc, keys []key.Key, from, to lsn.Lsn) bool {
	for _, k := range keys {
		covered := slices.ContainsFunc(images, func(img layer.Desc) bool {
			l := img.ImageLsn()
			return l >= from && l < to && img.KeyRange.Contains(k)
		})
		if !covered {
			return false
		}
	}
	return true
}

func imagesCover(images []layer.Desc, r key.KeyRange, from, to lsn.Lsn) bool {
	if r.IsEmpty() {
		return true
	}
	var ranges []key.KeyRange
	for _, img := range images {
		if l := img.ImageLsn(); l >= from && l < to && img.KeyRange.Overlaps(r) {
			ranges = append(ranges, img.KeyRange)
		}
	}
	slices.SortFunc(ranges, func(a, b key.KeyRange) int { return a.Start.Compare(b.Start) })
	pos := r.Start
	for _, kr := range ranges {
		if kr.Start.Compare(pos) > 0 {
			return false
		}
		if kr.End.Compare(pos) > 0 {
			pos = kr.End
		}
		if pos.Compare(r.End) >= 0 {
			return true
		}
	}
	return false
}

func (t *Timeline) GCHorizon() uint64 { return t.cfg.GCHorizon }

func (t *Timeline) cutoffFor(horizon uint64) lsn.Lsn {
	var c lsn.Lsn
	if last := t.LastRecordLsn(); uint64(last) > horizon {
		c = last - lsn.Lsn(horizon)
	}
	return max(min(c, t.DiskConsistentLsn()), t.LatestGCCutoffLsn())
}

func (t *Timeline) GC(ctx context.Context, horizon uint64) (GCResult, error) {
	t.imageMu.Lock()
	defer t.imageMu.Unlock()
	select {
	case <-t.stopCh:
		return GCResult{}, ErrStopped
	default:
	}

	gcRuns.Inc()
	cutoff := t.cutoffFor(horizon)
	if t.cfg.GCRetention > 0 && t.dependencies.RetentionLsn != nil {
		now := time.Now
		if t.cfg.now != nil {
			now = t.cfg.now
		}
		keep, ok, err := t.dependencies.RetentionLsn(ctx, t, now().Add(-t.cfg.GCRetention))
		if err != nil {
			return GCResult{}, fmt.Errorf("timeline: retention: %w", err)
		}
		if !ok {
			keep = t.LatestGCCutoffLsn()
		}
		cutoff = min(cutoff, keep)
	}
	if cutoff <= t.LatestGCCutoffLsn() {
		return GCResult{Cutoff: t.LatestGCCutoffLsn()}, nil
	}
	t.metaMu.Lock()
	t.meta.LatestGCCutoffLsn = cutoff
	t.metaDirty = true
	t.metaMu.Unlock()
	if err := t.persistMetadata(); err != nil {
		return GCResult{}, err
	}
	t.gcCutoff.Store(uint64(cutoff))

	entries := map[layer.Desc]layermap.Entry{}
	var descs []layer.Desc
	for _, e := range t.layers.Snapshot().Historic() {
		entries[e.Desc] = e
		descs = append(descs, e.Desc)
	}
	keysOf := func(d layer.Desc) ([]key.Key, error) {
		it, ok := entries[d].Layer.(interface {
			Iter(func(key.Key, lsn.Lsn, value.Value) bool) error
		})
		if !ok {
			return nil, fmt.Errorf("timeline: layer %s cannot list its keys", d)
		}
		var keys []key.Key
		err := it.Iter(func(k key.Key, _ lsn.Lsn, _ value.Value) bool {
			if len(keys) == 0 || keys[len(keys)-1].Compare(k) != 0 {
				keys = append(keys, k)
			}
			return true
		})
		return keys, err
	}
	plan, err := gcPlan(descs, cutoff, t.RetainLsns(), keysOf)
	if err != nil {
		return GCResult{}, err
	}
	if len(plan) == 0 {
		return GCResult{Cutoff: cutoff}, nil
	}
	if err := t.layers.Update(func(u *layermap.Updater) error {
		for _, d := range plan {
			if err := u.RemoveHistoric(d); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return GCResult{}, err
	}
	for _, d := range plan {
		if err := os.Remove(filepath.Join(t.dir, d.FileName())); err != nil && !os.IsNotExist(err) {
			return GCResult{}, err
		}
		r := entries[d].Layer
		time.AfterFunc(t.cfg.GCGracePeriod, func() { r.Close() })
	}
	if err := iox.SyncDir(t.dir); err != nil {
		return GCResult{}, err
	}
	t.queueRemoteDeletes(plan)
	gcRemoved.Add(float64(len(plan)))
	return GCResult{Cutoff: cutoff, Removed: plan}, nil
}

func (t *Timeline) queueRemoteDeletes(descs []layer.Desc) {
	if t.dependencies.Remote == nil {
		return
	}
	t.pendingDeleteMu.Lock()
	for _, d := range descs {
		t.pendingDeletes = append(t.pendingDeletes, d.FileName())
	}
	t.pendingDeleteMu.Unlock()
	t.requestUpload()
}
