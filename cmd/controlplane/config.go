package main

import (
	"fmt"
	"time"

	"github.com/BurntSushi/toml"

	"github.com/Fadil-Tao/naon/internal/controlplane"
)

const configFileName = "controlplane.toml"

type Config struct {
	ListenHTTPAddr  string                 `toml:"listen_http_addr"`
	ShutdownTimeout time.Duration          `toml:"shutdown_timeout"`
	SegmentSize     uint64                 `toml:"segment_size"`
	Pageserver      controlplane.Service   `toml:"pageserver"`
	Safekeepers     []controlplane.Service `toml:"safekeepers"`
}

func defaultConfig() Config {
	return Config{
		ListenHTTPAddr:  "127.0.0.1:8080",
		ShutdownTimeout: 30 * time.Second,
		SegmentSize:     controlplane.DefaultSegmentSize,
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

func (c Config) controlPlane() controlplane.Config {
	return controlplane.Config{SegmentSize: c.SegmentSize, Pageserver: c.Pageserver, Safekeepers: c.Safekeepers}
}
