package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Fadil-Tao/naon/internal/metrics"
	"github.com/Fadil-Tao/naon/internal/safekeeper/httpapi"
	"github.com/Fadil-Tao/naon/internal/safekeeper/server"
)

func main() {
	dir := flag.String("dir", "", "data directory")
	listen := flag.String("listen", ":5454", "WAL service address")
	httpAddr := flag.String("http", ":7676", "HTTP API address")
	every := flag.Duration("checkpoint", 10*time.Second, "checkpoint and trim interval")
	flag.Parse()
	if *dir == "" {
		log.Fatal("safekeeper: -dir is required")
	}
	if err := run(*dir, *listen, *httpAddr, *every); err != nil {
		log.Fatal(err)
	}
}

func run(dir, listen, httpAddr string, every time.Duration) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	hln, err := net.Listen("tcp", httpAddr)
	if err != nil {
		ln.Close()
		return err
	}
	srv := server.New(dir, every)
	prometheus.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "naon_sk_timelines", Help: "Timelines this safekeeper holds."},
		func() float64 { return float64(srv.Timelines()) }))
	metrics.RegisterDiskFree(dir)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics.Handler())
	mux.Handle("/", httpapi.Handler(srv))
	hs := &http.Server{Handler: mux}
	errc := make(chan error, 2)
	go func() { errc <- srv.Serve(ln) }()
	go func() { errc <- hs.Serve(hln) }()
	log.Printf("safekeeper: wal on %s, http on %s, dir %s", ln.Addr(), hln.Addr(), dir)

	select {
	case <-ctx.Done():
	case err = <-errc:
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return errors.Join(err, hs.Shutdown(shutdown), srv.Close())
}
