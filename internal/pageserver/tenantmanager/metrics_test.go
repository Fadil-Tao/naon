package tenantmanager

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Fadil-Tao/naon/internal/ids"
)

func TestCollector(t *testing.T) {
	m := open(t, t.TempDir(), testConfig(newFakeSafekeeper(t), nil))
	tid := ids.NewTenantID()
	if _, err := m.CreateTenant(context.Background(), tid); err != nil {
		t.Fatal(err)
	}
	if _, err := m.CreateTimeline(tid, ids.NewTimelineID(), 0x100); err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(m.Collector())
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	for _, f := range families {
		got[f.GetName()] = len(f.GetMetric())
		if f.GetName() == "naon_ps_timelines" && f.GetMetric()[0].GetGauge().GetValue() != 1 {
			t.Fatalf("timelines = %v, want 1", f.GetMetric()[0].GetGauge().GetValue())
		}
	}
	if got["naon_ps_layers"] != 3 || got["naon_ps_layer_bytes"] != 3 || got["naon_ps_timelines"] != 1 {
		t.Fatalf("series = %v, want 3 layer kinds for the one timeline", got)
	}
}
