package main

import (
	"fmt"
	"time"

	"github.com/BurntSushi/toml"

	"github.com/Fadil-Tao/naon/internal/controlplane"
	"github.com/Fadil-Tao/naon/internal/controlplane/hrana"
)

const configFileName = "controlplane.toml"

type Config struct {
	ListenHTTPAddr    string                 `toml:"listen_http_addr"`
	ListenMetricsAddr string                 `toml:"listen_metrics_addr"`
	ShutdownTimeout   time.Duration          `toml:"shutdown_timeout"`
	SegmentSize       uint64                 `toml:"segment_size"`
	AdminToken        string                 `toml:"admin_token"`
	HranaDomains      []string               `toml:"hrana_domains"`
	HranaTxTimeout    time.Duration          `toml:"hrana_tx_timeout"`
	HranaIdleTimeout  time.Duration          `toml:"hrana_idle_timeout"`
	Pageserver        controlplane.Service   `toml:"pageserver"`
	Safekeepers       []controlplane.Service `toml:"safekeepers"`
}

func defaultConfig() Config {
	h := hrana.DefaultConfig()
	return Config{
		ListenHTTPAddr:   "127.0.0.1:8080",
		ShutdownTimeout:  30 * time.Second,
		SegmentSize:      controlplane.DefaultSegmentSize,
		HranaDomains:     h.Domains,
		HranaTxTimeout:   h.TxTimeout,
		HranaIdleTimeout: h.IdleTimeout,
	}
}

func loadConfig(path string) (Config, error) {
	cfg := defaultConfig()
	md, err := toml.DecodeFile(path, &cfg)
	if err != nil {
		return Config{}, fmt.Errorf("controlplane: %s: %w", path, err)
	}
	if keys := md.Undecoded(); len(keys) > 0 {
		return Config{}, fmt.Errorf("controlplane: %s: unknown keys %v", path, keys)
	}
	return cfg, nil
}

func (c Config) hrana() hrana.Config {
	return hrana.Config{Domains: c.HranaDomains, TxTimeout: c.HranaTxTimeout, IdleTimeout: c.HranaIdleTimeout}
}

func (c Config) controlPlane() controlplane.Config {
	return controlplane.Config{SegmentSize: c.SegmentSize, Pageserver: c.Pageserver, Safekeepers: c.Safekeepers, AdminToken: c.AdminToken}
}
