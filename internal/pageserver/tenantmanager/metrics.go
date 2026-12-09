package tenantmanager

import (
	"github.com/prometheus/client_golang/prometheus"
)

var (
	layersDesc     = prometheus.NewDesc("naon_ps_layers", "Layers on disk by kind (l0, delta, image).", []string{"tenant", "timeline", "kind"}, nil)
	layerBytesDesc = prometheus.NewDesc("naon_ps_layer_bytes", "Bytes of layers on disk by kind.", []string{"tenant", "timeline", "kind"}, nil)
	timelinesDesc  = prometheus.NewDesc("naon_ps_timelines", "Timelines on this pageserver.", nil, nil)
)

// Collector reports every timeline's layers at scrape time.
func (m *Manager) Collector() prometheus.Collector { return collector{m} }

type collector struct{ m *Manager }

func (c collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- layersDesc
	ch <- layerBytesDesc
	ch <- timelinesDesc
}

func (c collector) Collect(ch chan<- prometheus.Metric) {
	n := 0
	for _, tid := range c.m.TenantIDs() {
		t, err := c.m.Tenant(tid)
		if err != nil {
			continue
		}
		for _, id := range t.TimelineIDs() {
			tl, ok := t.Timeline(id)
			if !ok {
				continue
			}
			n++
			for kind, st := range tl.LayerStats() {
				ch <- prometheus.MustNewConstMetric(layersDesc, prometheus.GaugeValue, float64(st.Count), tid.String(), id.String(), kind)
				ch <- prometheus.MustNewConstMetric(layerBytesDesc, prometheus.GaugeValue, float64(st.Bytes), tid.String(), id.String(), kind)
			}
		}
	}
	ch <- prometheus.MustNewConstMetric(timelinesDesc, prometheus.GaugeValue, float64(n))
}
