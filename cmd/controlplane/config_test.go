package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/controlplane"
)

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), configFileName)
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadConfig(t *testing.T) {
	cfg, err := loadConfig(writeConfig(t, `
listen_http_addr = "0.0.0.0:8080"
pageserver = { addr = "ps:64000", http = "http://ps:9898" }
safekeepers = [
  { addr = "sk1:5454", http = "http://sk1:7676" },
  { addr = "sk2:5454", http = "http://sk2:7676" },
]
`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ListenHTTPAddr != "0.0.0.0:8080" || cfg.ShutdownTimeout != 30*time.Second || cfg.SegmentSize != controlplane.DefaultSegmentSize {
		t.Fatalf("config = %+v", cfg)
	}
	cp := cfg.controlPlane()
	if cp.Pageserver.HTTP != "http://ps:9898" || len(cp.Safekeepers) != 2 || cp.Safekeepers[1].Addr != "sk2:5454" {
		t.Fatalf("control plane config = %+v", cp)
	}
	if _, err := controlplane.Open(t.TempDir(), cp); err != nil {
		t.Fatalf("open with loaded config: %v", err)
	}
}

func TestLoadConfigErrors(t *testing.T) {
	if _, err := loadConfig(filepath.Join(t.TempDir(), "missing.toml")); err == nil {
		t.Fatal("missing file loaded")
	}
	if _, err := loadConfig(writeConfig(t, "bogus = 1\n")); err == nil || !strings.Contains(err.Error(), "unknown keys") {
		t.Fatalf("unknown key: %v", err)
	}
	if _, err := loadConfig(writeConfig(t, "listen_http_addr = \n")); err == nil {
		t.Fatal("broken toml loaded")
	}
}
