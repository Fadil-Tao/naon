package controlplane

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"

	"github.com/Fadil-Tao/naon/internal/metrics"
)

func gather(t *testing.T, c prometheus.Collector) map[string][]*dto.Metric {
	t.Helper()
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(c)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]*dto.Metric{}
	for _, f := range families {
		out[f.GetName()] = f.GetMetric()
	}
	return out
}

func value(ms []*dto.Metric, labels ...string) (float64, bool) {
next:
	for _, m := range ms {
		for i := 0; i+1 < len(labels); i += 2 {
			found := false
			for _, l := range m.GetLabel() {
				if l.GetName() == labels[i] && l.GetValue() == labels[i+1] {
					found = true
				}
			}
			if !found {
				continue next
			}
		}
		return m.GetGauge().GetValue(), true
	}
	return 0, false
}

func TestCommitMetrics(t *testing.T) {
	cp := newCluster(t).controlPlane(t)
	if _, _, err := cp.CreateDatabase(context.Background(), "shop"); err != nil {
		t.Fatal(err)
	}
	beforeCommits := testutil.ToFloat64(commits.WithLabelValues("shop", "main"))
	beforeBytes := testutil.ToFloat64(walBytes.WithLabelValues("shop", "main"))
	beforeSeconds := metrics.SampleCount(commitSeconds.WithLabelValues("shop"))
	w := writer(t, cp, "shop", "main")
	exec(t, w, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (2)")
	if n := testutil.ToFloat64(commits.WithLabelValues("shop", "main")) - beforeCommits; n != 3 {
		t.Fatalf("commits went up by %v, want 3", n)
	}
	if b := testutil.ToFloat64(walBytes.WithLabelValues("shop", "main")) - beforeBytes; b < 100 {
		t.Fatalf("WAL bytes went up by %v", b)
	}
	if n := metrics.SampleCount(commitSeconds.WithLabelValues("shop")) - beforeSeconds; n != 3 {
		t.Fatalf("commit latency has %d new samples, want 3", n)
	}

	waits := metrics.SampleCount(writerWaitSeconds.WithLabelValues("shop"))
	a, err := w.DB.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if _, err := a.ExecContext(context.Background(), "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(50 * time.Millisecond)
		a.ExecContext(context.Background(), "COMMIT")
	}()
	exec(t, w, "INSERT INTO t VALUES (3)")
	if n := metrics.SampleCount(writerWaitSeconds.WithLabelValues("shop")) - waits; n != 1 {
		t.Fatalf("writer waits recorded: %d, want 1", n)
	}
}

func TestCollector(t *testing.T) {
	cp := newCluster(t).controlPlane(t)
	computes := NewComputes(cp)
	t.Cleanup(func() { computes.Close() })
	ctx := context.Background()
	d, _, err := cp.CreateDatabase(ctx, "shop")
	if err != nil {
		t.Fatal(err)
	}
	s, err := computes.Writer("shop", "main")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB.Exec("CREATE TABLE t(x); INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	if _, err := cp.Branch(ctx, "shop", "dev", "main", 0); err != nil {
		t.Fatal(err)
	}

	got := gather(t, NewCollector(cp, computes))
	check := func(name string, want func(float64) bool, labels ...string) {
		t.Helper()
		v, ok := value(got[name], labels...)
		if !ok || !want(v) {
			t.Fatalf("%s%v = %v (present %v)", name, labels, v, ok)
		}
	}
	eq := func(x float64) func(float64) bool { return func(v float64) bool { return v == x } }
	pos := func(v float64) bool { return v > 0 }
	zeroOrMore := func(v float64) bool { return v >= 0 }
	check("naon_databases", eq(1))
	check("naon_computes", eq(1))
	check("naon_safekeepers", eq(3))
	check("naon_branch_info", eq(1), "db", "shop", "branch", "main", "tenant", d.Tenant)
	check("naon_branch_info", eq(1), "db", "shop", "branch", "dev")
	check("naon_branch_safekeepers_up", eq(3), "db", "shop", "branch", "main")
	check("naon_branch_status_error", eq(0), "db", "shop", "branch", "main")
	for _, stage := range []string{"ingest", "disk", "s3"} {
		check("naon_branch_lag_bytes", zeroOrMore, "db", "shop", "branch", "main", "stage", stage)
	}
	check("naon_compute_conns", zeroOrMore, "db", "shop", "branch", "main", "state", "idle")
	check("naon_compute_cache_bytes", pos, "db", "shop", "branch", "main")
	if v, ok := value(got["naon_branch_lag_bytes"], "db", "shop", "branch", "main", "stage", "disk"); !ok || v == 0 {
		t.Logf("disk lag %v: nothing flushed yet, as expected", v)
	}
}

func TestBehind(t *testing.T) {
	if behind(100, 40) != 60 || behind(40, 100) != 0 || behind(5, 5) != 0 {
		t.Fatal("behind is wrong")
	}
	if parse("junk") != 0 || parse("0/10") != 0x10 {
		t.Fatal("parse is wrong")
	}
}
