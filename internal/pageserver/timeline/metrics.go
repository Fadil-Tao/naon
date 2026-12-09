package timeline

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	flushes = promauto.NewCounter(prometheus.CounterOpts{
		Name: "naon_ps_flushes_total", Help: "In-memory layers written to disk as L0 deltas.",
	})
	imagesCreated = promauto.NewCounter(prometheus.CounterOpts{
		Name: "naon_ps_images_total", Help: "Image layers created.",
	})
	gcRuns = promauto.NewCounter(prometheus.CounterOpts{
		Name: "naon_ps_gc_runs_total", Help: "GC runs.",
	})
	gcRemoved = promauto.NewCounter(prometheus.CounterOpts{
		Name: "naon_ps_gc_removed_total", Help: "Layers removed by GC.",
	})
	uploadErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "naon_ps_upload_errors_total", Help: "Failed uploads to remote storage (retried).",
	})
	backgroundErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "naon_ps_background_errors_total", Help: "Errors in background work: flush, images, GC, upload.",
	})
)

// LayerStat counts layers of one kind and their bytes on disk.
type LayerStat struct {
	Count int
	Bytes int64
}

// LayerStats summarizes the timeline's on-disk layers by kind: l0, delta
// (non-L0) and image.
func (t *Timeline) LayerStats() map[string]LayerStat {
	out := map[string]LayerStat{"l0": {}, "delta": {}, "image": {}}
	for _, e := range t.layers.Snapshot().Historic() {
		kind := "image"
		switch {
		case e.Desc.IsL0():
			kind = "l0"
		case e.Desc.IsDelta:
			kind = "delta"
		}
		st := out[kind]
		st.Count++
		st.Bytes += int64(t.layerSize(e.Desc))
		out[kind] = st
	}
	return out
}
