package main

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), configFileName)
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadConfigMissingFileUsesDefaults(t *testing.T) {
	cfg, err := loadConfig(filepath.Join(t.TempDir(), configFileName))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cfg, defaultConfig()) {
		t.Fatalf("config = %+v, want defaults %+v", cfg, defaultConfig())
	}
	want := Config{ListenPgAddr: "127.0.0.1:64000", ListenHTTPAddr: "127.0.0.1:9898", WaitLsnTimeout: 30 * time.Second, ShutdownTimeout: 60 * time.Second,
		CheckpointDistance: 256 << 20, CheckpointTimeout: 10 * time.Minute, GCHorizon: 64 << 20, GCRetention: 24 * time.Hour, GCPeriod: time.Hour}
	if !reflect.DeepEqual(cfg, want) {
		t.Fatalf("defaults = %+v, want %+v", cfg, want)
	}
}

func TestLoadConfigFull(t *testing.T) {
	path := writeConfig(t, `
listen_pg_addr = "0.0.0.0:7000"
wait_lsn_timeout = "5s"
checkpoint_distance = 1048576
checkpoint_timeout = "30s"
gc_horizon = 0
gc_retention = "10m"
gc_period = "10m"
safekeepers = [
  { addr = "sk1:5454", http = "http://sk1:7676" },
  { addr = "sk2:5454", http = "http://sk2:7676" },
]
remote_storage = { endpoint = "minio:9000", bucket_name = "naon", bucket_region = "eu", prefix_in_bucket = "ps", use_ssl = true }
`)
	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	want := Config{
		ListenPgAddr:       "0.0.0.0:7000",
		ListenHTTPAddr:     "127.0.0.1:9898",
		WaitLsnTimeout:     5 * time.Second,
		ShutdownTimeout:    60 * time.Second,
		CheckpointDistance: 1 << 20,
		CheckpointTimeout:  30 * time.Second,
		GCHorizon:          0,
		GCRetention:        10 * time.Minute,
		GCPeriod:           10 * time.Minute,
		Safekeepers:        []Safekeeper{{Addr: "sk1:5454", HTTP: "http://sk1:7676"}, {Addr: "sk2:5454", HTTP: "http://sk2:7676"}},
		RemoteStorage:      &RemoteStorage{Endpoint: "minio:9000", BucketName: "naon", BucketRegion: "eu", PrefixInBucket: "ps", UseSSL: true},
	}
	if !reflect.DeepEqual(cfg, want) {
		t.Fatalf("config = %+v\nwant %+v", cfg, want)
	}
}

func TestLoadConfigWithoutRemote(t *testing.T) {
	cfg, err := loadConfig(writeConfig(t, `listen_http_addr = "127.0.0.1:9999"`))
	if err != nil {
		t.Fatal(err)
	}
	want := defaultConfig()
	want.ListenHTTPAddr = "127.0.0.1:9999"
	if !reflect.DeepEqual(cfg, want) {
		t.Fatalf("config = %+v, want %+v", cfg, want)
	}
}

func TestLoadConfigErrors(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{"unknown key", `listen_pg_adr = "x"`, "unknown keys [listen_pg_adr]"},
		{"unknown nested key", `remote_storage = { endpoint = "m", bucket_name = "b", access_key = "k" }`, "unknown keys [remote_storage.access_key]"},
		{"bad duration", `wait_lsn_timeout = "abc"`, "invalid duration"},
		{"bad toml", `listen_pg_addr = `, "pageserver.toml"},
		{"safekeeper without http", `safekeepers = [{ addr = "sk1:5454" }]`, "safekeepers[0] needs addr and http"},
		{"safekeeper without addr", `safekeepers = [{ addr = "sk1:5454", http = "h" }, { http = "h" }]`, "safekeepers[1] needs addr and http"},
		{"remote without endpoint", `remote_storage = { bucket_name = "b" }`, "remote_storage needs endpoint and bucket_name"},
		{"remote without bucket", `remote_storage = { endpoint = "m" }`, "remote_storage needs endpoint and bucket_name"},
		{"zero checkpoint distance", `checkpoint_distance = 0`, "checkpoint_distance and checkpoint_timeout must be positive"},
		{"zero checkpoint timeout", `checkpoint_timeout = "0s"`, "checkpoint_distance and checkpoint_timeout must be positive"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := loadConfig(writeConfig(t, c.body))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want containing %q", err, c.want)
			}
		})
	}
}
