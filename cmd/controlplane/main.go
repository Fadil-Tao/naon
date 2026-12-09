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
	"path/filepath"
	"syscall"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/Fadil-Tao/naon/internal/controlplane"
	"github.com/Fadil-Tao/naon/internal/controlplane/hrana"
	"github.com/Fadil-Tao/naon/internal/controlplane/httpapi"
	"github.com/Fadil-Tao/naon/internal/metrics"
)

func main() {
	workdir := flag.String("D", "", "working directory, holds controlplane.toml and state.toml")
	flag.Parse()
	if *workdir == "" {
		log.Fatal("controlplane: -D is required")
	}
	cfg, err := loadConfig(filepath.Join(*workdir, configFileName))
	if err != nil {
		log.Fatal(err)
	}
	if v := os.Getenv("NAON_ADMIN_TOKEN"); v != "" {
		cfg.AdminToken = v
	}
	switch cfg.AdminToken {
	case "":
		log.Print("controlplane: WARNING: AUTH DISABLED, anyone who reaches this port can read and change every database; set admin_token or NAON_ADMIN_TOKEN")
	case controlplane.DevToken:
		log.Printf("controlplane: WARNING: using the public dev admin token %q; set NAON_ADMIN_TOKEN to a secret before exposing this", controlplane.DevToken)
	}
	cp, err := controlplane.Open(*workdir, cfg.controlPlane())
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ln, err := net.Listen("tcp", cfg.ListenHTTPAddr)
	if err != nil {
		log.Fatal(err)
	}
	computes := controlplane.NewComputes(cp)
	hranaServer := hrana.New(cp, computes, cfg.hrana())
	api := &http.Server{Handler: hranaServer.Wrap(httpapi.Handler(cp, computes))}
	errc := make(chan error, 2)
	go func() { errc <- api.Serve(ln) }()
	if cfg.ListenMetricsAddr != "" {
		prometheus.MustRegister(controlplane.NewCollector(cp, computes))
		prometheus.MustRegister(hranaServer.Collectors()...)
		metrics.RegisterDiskFree(*workdir)
		mln, err := net.Listen("tcp", cfg.ListenMetricsAddr)
		if err != nil {
			log.Fatal(err)
		}
		go func() { errc <- http.Serve(mln, metrics.Handler()) }()
		log.Printf("controlplane: metrics on %s", mln.Addr())
	}
	log.Printf("controlplane: http on %s, hrana on *.%v, workdir %s, pageserver %s, %d safekeepers",
		ln.Addr(), cfg.HranaDomains, *workdir, cfg.Pageserver.Addr, len(cfg.Safekeepers))

	select {
	case <-ctx.Done():
	case err = <-errc:
	}
	shutdown, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	shutdownErr := api.Shutdown(shutdown)
	hranaServer.Close()
	if err := errors.Join(err, shutdownErr, computes.Close()); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
