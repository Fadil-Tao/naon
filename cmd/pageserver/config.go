package main

import (
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/BurntSushi/toml"

	"github.com/Fadil-Tao/naon/internal/pageserver/timeline"
)

const configFileName = "pageserver.toml"

type Config struct {
	ListenPgAddr       string         `toml:"listen_pg_addr"`
	ListenHTTPAddr     string         `toml:"listen_http_addr"`
	WaitLsnTimeout     time.Duration  `toml:"wait_lsn_timeout"`
	ShutdownTimeout    time.Duration  `toml:"shutdown_timeout"`
	CheckpointDistance uint64         `toml:"checkpoint_distance"`
	CheckpointTimeout  time.Duration  `toml:"checkpoint_timeout"`
	GCHorizon          uint64         `toml:"gc_horizon"`
	GCRetention        time.Duration  `toml:"gc_retention"`
	GCPeriod           time.Duration  `toml:"gc_period"`
	Safekeepers        []Safekeeper   `toml:"safekeepers"`
	RemoteStorage      *RemoteStorage `toml:"remote_storage"`
}

type Safekeeper struct {
	Addr string `toml:"addr"`
	HTTP string `toml:"http"`
}

type RemoteStorage struct {
	Endpoint       string `toml:"endpoint"`
	BucketName     string `toml:"bucket_name"`
	BucketRegion   string `toml:"bucket_region"`
	PrefixInBucket string `toml:"prefix_in_bucket"`
	UseSSL         bool   `toml:"use_ssl"`
}

func defaultConfig() Config {
	return Config{
		ListenPgAddr:       "127.0.0.1:64000",
		ListenHTTPAddr:     "127.0.0.1:9898",
		WaitLsnTimeout:     30 * time.Second,
		ShutdownTimeout:    60 * time.Second,
		CheckpointDistance: timeline.DefaultConfig().CheckpointDistance,
		CheckpointTimeout:  timeline.DefaultConfig().CheckpointTimeout,
		GCHorizon:          timeline.DefaultConfig().GCHorizon,
		GCRetention:        24 * time.Hour,
		GCPeriod:           timeline.DefaultConfig().GCPeriod,
	}
}

func loadConfig(path string) (Config, error) {
	cfg := defaultConfig()
	md, err := toml.DecodeFile(path, &cfg)
	if errors.Is(err, fs.ErrNotExist) {
		return cfg, nil
	}
	if err != nil {
		return Config{}, fmt.Errorf("pageserver: %s: %w", path, err)
	}
	if keys := md.Undecoded(); len(keys) > 0 {
		return Config{}, fmt.Errorf("pageserver: %s: unknown keys %v", path, keys)
	}
	if cfg.CheckpointDistance == 0 || cfg.CheckpointTimeout <= 0 {
		return Config{}, fmt.Errorf("pageserver: %s: checkpoint_distance and checkpoint_timeout must be positive", path)
	}
	for i, sk := range cfg.Safekeepers {
		if sk.Addr == "" || sk.HTTP == "" {
			return Config{}, fmt.Errorf("pageserver: %s: safekeepers[%d] needs addr and http", path, i)
		}
	}
	if rs := cfg.RemoteStorage; rs != nil && (rs.Endpoint == "" || rs.BucketName == "") {
		return Config{}, fmt.Errorf("pageserver: %s: remote_storage needs endpoint and bucket_name", path)
	}
	return cfg, nil
}
