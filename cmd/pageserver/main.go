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

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/metrics"
	"github.com/Fadil-Tao/naon/internal/pageserver/httpapi"
	"github.com/Fadil-Tao/naon/internal/pageserver/pageservice"
	"github.com/Fadil-Tao/naon/internal/pageserver/remote"
	"github.com/Fadil-Tao/naon/internal/pageserver/tenantmanager"
	"github.com/Fadil-Tao/naon/internal/pageserver/timeline"
	"github.com/Fadil-Tao/naon/internal/pageserver/waldecode"
	"github.com/Fadil-Tao/naon/internal/pageserver/walreceiver"
	"github.com/Fadil-Tao/naon/internal/pageserver/walredo"
)

func main() {
	workdir := flag.String("D", "", "working directory, holds pageserver.toml and tenants/")
	flag.Parse()
	if *workdir == "" {
		log.Fatal("pageserver: -D is required")
	}
	cfg, err := loadConfig(filepath.Join(*workdir, configFileName))
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dependencies := timeline.Dependencies{Redo: walredo.Patch{}, KeySpace: waldecode.SQLiteKeySpace, RetentionLsn: waldecode.RetentionLsn}
	if rs := cfg.RemoteStorage; rs != nil {
		s3, err := remote.NewS3(remote.S3Config{
			Endpoint: rs.Endpoint,
			Bucket:   rs.BucketName,
			Region:   rs.BucketRegion,
			Prefix:   rs.PrefixInBucket,
			UseSSL:   rs.UseSSL,
		})
		if err != nil {
			log.Fatal(err)
		}
		dependencies.Remote = s3
	}
	safekeepers := make([]walreceiver.Safekeeper, len(cfg.Safekeepers))
	for i, sk := range cfg.Safekeepers {
		safekeepers[i] = walreceiver.Safekeeper{Addr: sk.Addr, HTTP: sk.HTTP}
	}

	pageListener, err := net.Listen("tcp", cfg.ListenPgAddr)
	if err != nil {
		log.Fatal(err)
	}
	httpListener, err := net.Listen("tcp", cfg.ListenHTTPAddr)
	if err != nil {
		log.Fatal(err)
	}
	tcfg := timeline.DefaultConfig()
	tcfg.CheckpointDistance, tcfg.CheckpointTimeout = cfg.CheckpointDistance, cfg.CheckpointTimeout
	tcfg.GCHorizon, tcfg.GCPeriod, tcfg.GCRetention = cfg.GCHorizon, cfg.GCPeriod, cfg.GCRetention
	manager, err := tenantmanager.Open(ctx, *workdir, tenantmanager.Config{
		Timeline:     tcfg,
		Dependencies: dependencies,
		Receiver:     walreceiver.DefaultConfig(safekeepers),
	})
	if err != nil {
		log.Fatal(err)
	}

	pages := pageservice.New(func(t ids.TenantID, tl ids.TimelineID) (pageservice.Reader, bool) {
		found, ok := manager.Timeline(t, tl)
		if !ok {
			return nil, false
		}
		return found, true
	}, cfg.WaitLsnTimeout)
	prometheus.MustRegister(manager.Collector())
	metrics.RegisterDiskFree(*workdir)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics.Handler())
	mux.Handle("/", httpapi.Handler(manager))
	api := &http.Server{Handler: mux}
	errc := make(chan error, 2)
	go func() { errc <- pages.Serve(pageListener) }()
	go func() { errc <- api.Serve(httpListener) }()
	log.Printf("pageserver: pages on %s, http on %s, workdir %s, %d safekeepers", pageListener.Addr(), httpListener.Addr(), *workdir, len(safekeepers))

	select {
	case <-ctx.Done():
	case err = <-errc:
	}
	shutdown, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	pagesErr := pages.Close()
	managerErr := manager.Shutdown(shutdown)
	if err := errors.Join(err, pagesErr, managerErr, api.Shutdown(shutdown)); err != nil {
		log.Fatal(err)
	}
}
