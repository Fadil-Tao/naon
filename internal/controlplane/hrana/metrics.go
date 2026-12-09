package hrana

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/Fadil-Tao/naon/internal/metrics"
)

var (
	requests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "naon_hrana_requests_total", Help: "Hrana pipeline requests by HTTP status.",
	}, []string{"db", "branch", "status"})
	requestSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "naon_hrana_request_seconds", Help: "Time to serve a Hrana pipeline request.", Buckets: metrics.Seconds,
	}, []string{"db"})
	stmtErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "naon_hrana_errors_total", Help: "Failed Hrana requests inside a pipeline, by error code.",
	}, []string{"db", "code"})
)

const unknown = "(unknown)"

// Collectors reports open streams and open transactions.
func (s *Server) Collectors() []prometheus.Collector {
	return []prometheus.Collector{
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "naon_hrana_streams_open", Help: "Hrana streams waiting for their next request."},
			func() float64 { return float64(s.Streams()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "naon_hrana_tx_open", Help: "Hrana streams holding an open transaction."},
			func() float64 { return float64(s.OpenTransactions()) }),
	}
}

// labels names db and branch only when they exist, so random hostnames
// can't grow the number of series without bound.
func (s *Server) labels(db, branch string) (string, string) {
	knownDB, knownBranch := s.cp.Known(db, branch)
	if !knownDB {
		return unknown, unknown
	}
	if !knownBranch {
		return db, unknown
	}
	return db, branch
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (s *Server) observe(db, branch string, w http.ResponseWriter, serve func(http.ResponseWriter)) {
	start := time.Now()
	sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
	serve(sw)
	db, branch = s.labels(db, branch)
	requests.WithLabelValues(db, branch, strconv.Itoa(sw.status)).Inc()
	requestSeconds.WithLabelValues(db).Observe(time.Since(start).Seconds())
}

func countErrors(db string, results []StreamResult) {
	for _, r := range results {
		if r.Type == "error" && r.Error != nil {
			code := r.Error.Code
			if code == "" {
				code = "UNKNOWN"
			}
			stmtErrors.WithLabelValues(db, code).Inc()
		}
	}
}
