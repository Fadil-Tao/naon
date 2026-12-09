package controlplane

import (
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/Fadil-Tao/naon/internal/compute/pagestore"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/metrics"
)

var (
	commits = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "naon_compute_commits_total", Help: "Transactions committed to the safekeepers.",
	}, []string{"db", "branch"})
	walBytes = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "naon_compute_wal_bytes_total", Help: "WAL bytes written by commits.",
	}, []string{"db", "branch"})
	commitSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "naon_compute_commit_seconds", Help: "Time to write a commit to a safekeeper quorum.", Buckets: metrics.Seconds,
	}, []string{"db"})
	writerWaitSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "naon_compute_writer_wait_seconds", Help: "Time a connection waited for another writer.", Buckets: metrics.Seconds,
	}, []string{"db"})
)

func observer(db, branch string) pagestore.Observer {
	return pagestore.Observer{
		Commit: func(n int64, took time.Duration) {
			commits.WithLabelValues(db, branch).Inc()
			walBytes.WithLabelValues(db, branch).Add(float64(n))
			commitSeconds.WithLabelValues(db).Observe(took.Seconds())
		},
		WriterWait: func(took time.Duration) {
			writerWaitSeconds.WithLabelValues(db).Observe(took.Seconds())
		},
	}
}

var (
	connsDesc    = prometheus.NewDesc("naon_compute_conns", "Connections of a branch's compute.", []string{"db", "branch", "state"}, nil)
	cacheDesc    = prometheus.NewDesc("naon_compute_cache_bytes", "Memory a compute holds in page versions and pages read.", []string{"db", "branch"}, nil)
	computesDesc = prometheus.NewDesc("naon_computes", "Open computes.", nil, nil)
	lagDesc      = prometheus.NewDesc("naon_branch_lag_bytes", "WAL bytes a branch's pageserver is behind: ingest (committed, not ingested), disk (ingested, not flushed), s3 (flushed, not uploaded).", []string{"db", "branch", "stage"}, nil)
	skUpDesc     = prometheus.NewDesc("naon_branch_safekeepers_up", "Safekeepers that answered for a branch.", []string{"db", "branch"}, nil)
	skDesc       = prometheus.NewDesc("naon_safekeepers", "Configured safekeepers.", nil, nil)
	infoDesc     = prometheus.NewDesc("naon_branch_info", "Maps a branch to its pageserver tenant and timeline IDs.", []string{"db", "branch", "tenant", "timeline"}, nil)
	dbsDesc      = prometheus.NewDesc("naon_databases", "Databases.", nil, nil)
	errorDesc    = prometheus.NewDesc("naon_branch_status_error", "1 when the pageserver or safekeepers couldn't report on a branch.", []string{"db", "branch"}, nil)
)

// Collector reports, at scrape time, what the control plane knows about every
// branch: its compute, and how far the pageserver and S3 are behind.
type Collector struct {
	cp       *ControlPlane
	computes *Computes
	timeout  time.Duration
}

func NewCollector(cp *ControlPlane, computes *Computes) *Collector {
	return &Collector{cp: cp, computes: computes, timeout: 10 * time.Second}
}

func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{connsDesc, cacheDesc, computesDesc, lagDesc, skUpDesc, skDesc, infoDesc, dbsDesc, errorDesc} {
		ch <- d
	}
}

func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	n := 0
	for key, s := range c.computes.snapshot() {
		db, branch, _ := strings.Cut(key, "/")
		st := s.DB.Stats()
		ch <- prometheus.MustNewConstMetric(connsDesc, prometheus.GaugeValue, float64(st.InUse), db, branch, "in_use")
		ch <- prometheus.MustNewConstMetric(connsDesc, prometheus.GaugeValue, float64(st.Idle), db, branch, "idle")
		if s.cacheBytes != nil {
			ch <- prometheus.MustNewConstMetric(cacheDesc, prometheus.GaugeValue, float64(s.cacheBytes()), db, branch)
		}
		n++
	}
	ch <- prometheus.MustNewConstMetric(computesDesc, prometheus.GaugeValue, float64(n))
	ch <- prometheus.MustNewConstMetric(skDesc, prometheus.GaugeValue, float64(len(c.cp.Config().Safekeepers)))

	dbs := c.cp.Databases()
	ch <- prometheus.MustNewConstMetric(dbsDesc, prometheus.GaugeValue, float64(len(dbs)))
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	for _, name := range slices.Sorted(maps.Keys(dbs)) {
		d := dbs[name]
		sts, err := c.cp.Status(ctx, name)
		if err != nil {
			continue
		}
		for _, st := range sts {
			ch <- prometheus.MustNewConstMetric(infoDesc, prometheus.GaugeValue, 1, name, st.Name, d.Tenant, st.Timeline)
			ch <- prometheus.MustNewConstMetric(skUpDesc, prometheus.GaugeValue, float64(st.SafekeepersUp), name, st.Name)
			failed := 0.0
			if st.Err != nil {
				failed = 1
			}
			ch <- prometheus.MustNewConstMetric(errorDesc, prometheus.GaugeValue, failed, name, st.Name)
			commit, last, disk, remote := parse(st.CommitLsn), parse(st.LastRecordLsn), parse(st.DiskConsistentLsn), parse(st.RemoteConsistentLsn)
			if st.Err == nil && st.LastRecordLsn != "" {
				ch <- prometheus.MustNewConstMetric(lagDesc, prometheus.GaugeValue, behind(commit, last), name, st.Name, "ingest")
				ch <- prometheus.MustNewConstMetric(lagDesc, prometheus.GaugeValue, behind(last, disk), name, st.Name, "disk")
				ch <- prometheus.MustNewConstMetric(lagDesc, prometheus.GaugeValue, behind(disk, remote), name, st.Name, "s3")
			}
		}
	}
}

func parse(s string) lsn.Lsn {
	l, _ := lsn.Parse(s)
	return l
}

func behind(ahead, back lsn.Lsn) float64 {
	if ahead <= back {
		return 0
	}
	return float64(ahead - back)
}
