package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"flag"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/Fadil-Tao/naon/internal/controlplane"
	"github.com/Fadil-Tao/naon/internal/lsn"
)

func memoryDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	return db
}

func runShell(t *testing.T, db *sql.DB, input string, interactive bool) (string, error) {
	t.Helper()
	var out bytes.Buffer
	err := shell(strings.NewReader(input), &out, db, func() lsn.Lsn { return 0x4170 }, interactive)
	return out.String(), err
}

func TestSplitStatements(t *testing.T) {
	cases := []struct {
		in    string
		stmts []string
		rest  string
	}{
		{"SELECT 1;", []string{"SELECT 1"}, ""},
		{"SELECT 1; SELECT 2;\n", []string{"SELECT 1", "SELECT 2"}, ""},
		{"SELECT 1; SELECT", []string{"SELECT 1"}, " SELECT"},
		{"INSERT INTO t VALUES ('a;b');", []string{"INSERT INTO t VALUES ('a;b')"}, ""},
		{"SELECT 'it''s; fine';", []string{"SELECT 'it''s; fine'"}, ""},
		{`SELECT "a;b", [c;d], ` + "`e;f`;", []string{`SELECT "a;b", [c;d], ` + "`e;f`"}, ""},
		{"SELECT 1 -- note; here\n;", []string{"SELECT 1 -- note; here"}, ""},
		{"SELECT /* a; b */ 1;", []string{"SELECT /* a; b */ 1"}, ""},
		{"SELECT 'open;", nil, "SELECT 'open;"},
		{"SELECT 1 -- open;", nil, "SELECT 1 -- open;"},
		{"SELECT /* open;", nil, "SELECT /* open;"},
		{";;  ;\n", nil, ""},
	}
	for _, c := range cases {
		stmts, rest := splitStatements(c.in)
		if !slices.Equal(stmts, c.stmts) || rest != c.rest {
			t.Errorf("split(%q) = %q, %q; want %q, %q", c.in, stmts, rest, c.stmts, c.rest)
		}
	}
}

func TestShellPrintsRows(t *testing.T) {
	db := memoryDB(t)
	out, err := runShell(t, db, "CREATE TABLE t(x, y);\nINSERT INTO t VALUES (1, 'one'),\n (2, NULL);\nSELECT x, y FROM t ORDER BY x;\nSELECT x'6869'", false)
	if err != nil {
		t.Fatal(err)
	}
	want := "x | y\n1 | one\n2 | NULL\nx'6869'\nhi\n"
	if out != want {
		t.Fatalf("output:\n%s\nwant:\n%s", out, want)
	}
}

func TestShellErrors(t *testing.T) {
	db := memoryDB(t)
	out, err := runShell(t, db, "SELEC 1;\nSELECT 2;\n", false)
	if err == nil || !strings.Contains(err.Error(), "syntax error") || out != "" {
		t.Fatalf("script mode = %q, %v; want stop at first error", out, err)
	}
	out, err = runShell(t, db, "SELEC 1;\nSELECT 2;\n", true)
	if err != nil || !strings.Contains(out, "error:") || !strings.Contains(out, "2\n2\n") {
		t.Fatalf("interactive = %q, %v; want error printed then continue", out, err)
	}
}

func TestShellMetaCommands(t *testing.T) {
	db := memoryDB(t)
	out, err := runShell(t, db, ".lsn\n.help\n.what\n.quit\nSELECT 1;\n", false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(out, "0/4170\n") || !strings.Contains(out, ".quit") || !strings.Contains(out, "unknown command .what") || strings.Contains(out, "\n1\n") {
		t.Fatalf("output = %q", out)
	}
	out, _ = runShell(t, db, "SELECT\n1;\n", true)
	if !strings.Contains(out, "naon> ") || !strings.Contains(out, "  ...> ") {
		t.Fatalf("prompts missing: %q", out)
	}
	out, _ = runShell(t, db, "SELECT 1;\n.lsn\nSELECT 'x\n.lsn';\n", false)
	if strings.Count(out, "0/4170") != 1 || !strings.Contains(out, "x\n.lsn") {
		t.Fatalf("meta command inside a statement: %q", out)
	}
}

func TestPositional(t *testing.T) {
	fs := flag.NewFlagSet("branch", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	from := fs.String("from", "main", "")
	pos, err := positional(fs, []string{"shop", "-from", "dev", "feature"}, 2)
	if err != nil || !slices.Equal(pos, []string{"shop", "feature"}) || *from != "dev" {
		t.Fatalf("interleaved = %v, %q, %v", pos, *from, err)
	}
	if _, err := positional(fs, []string{"shop"}, 2); !errors.Is(err, errUsage) {
		t.Fatalf("too few: %v", err)
	}
	if _, err := positional(fs, []string{"-nope"}, 0); !errors.Is(err, errUsage) {
		t.Fatalf("unknown flag: %v", err)
	}
}

func TestParseService(t *testing.T) {
	s, err := parseService("sk1:5454=http://sk1:7676/")
	if err != nil || s.Addr != "sk1:5454" || s.HTTP != "http://sk1:7676" {
		t.Fatalf("parse = %+v, %v", s, err)
	}
	for _, bad := range []string{"sk1:5454", "=http://x", "sk1:5454="} {
		if _, err := parseService(bad); err == nil {
			t.Fatalf("%q parsed", bad)
		}
	}
}

func TestConfigFromEnv(t *testing.T) {
	config := filepath.Join(t.TempDir(), "naon.toml")
	var out bytes.Buffer
	t.Setenv("NAON_PAGESERVER", "ps:64000=http://ps:9898")
	t.Setenv("NAON_SAFEKEEPERS", "sk1:5454=http://sk1:7676, sk2:5454=http://sk2:7676,")
	if err := run(context.Background(), []string{"-config", config, "db", "list"}, nil, &out); err != nil {
		t.Fatalf("db list with env config: %v", err)
	}
	cp, err := controlplane.Load(config)
	if err != nil {
		t.Fatalf("config not written: %v", err)
	}
	cfg := cp.Config()
	want := []controlplane.Service{{Addr: "sk1:5454", HTTP: "http://sk1:7676"}, {Addr: "sk2:5454", HTTP: "http://sk2:7676"}}
	if cfg.Pageserver.Addr != "ps:64000" || cfg.Pageserver.HTTP != "http://ps:9898" || !slices.Equal(cfg.Safekeepers, want) {
		t.Fatalf("config = %+v", cfg)
	}

	t.Setenv("NAON_PAGESERVER", "ps:1=http://elsewhere:1")
	if err := run(context.Background(), []string{"-config", config, "db", "list"}, nil, &out); err != nil {
		t.Fatal(err)
	}
	if cp, _ := controlplane.Load(config); cp.Config().Pageserver.Addr != "ps:64000" {
		t.Fatal("existing config was overwritten from env")
	}

	for name, env := range map[string][2]string{
		"bad pageserver": {"nonsense", "sk:1=http://sk:2"},
		"bad safekeeper": {"ps:1=http://ps:2", "nonsense"},
		"no safekeepers": {"ps:1=http://ps:2", ""},
	} {
		t.Setenv("NAON_PAGESERVER", env[0])
		t.Setenv("NAON_SAFEKEEPERS", env[1])
		fresh := filepath.Join(t.TempDir(), "naon.toml")
		if err := run(context.Background(), []string{"-config", fresh, "db", "list"}, nil, &out); err == nil {
			t.Fatalf("%s: config created", name)
		}
	}
}

func TestRunUsage(t *testing.T) {
	config := filepath.Join(t.TempDir(), "naon.toml")
	var out bytes.Buffer
	for _, args := range [][]string{nil, {"db"}, {"db", "drop", "x"}, {"what"}, {"-bad"}, {"-config", config, "init", "extra"}} {
		if err := run(context.Background(), args, nil, &out); !errors.Is(err, errUsage) && !errors.Is(err, controlplane.ErrNoConfig) {
			t.Fatalf("run %v: %v, want usage error", args, err)
		}
	}
	if err := run(context.Background(), []string{"-config", config, "db", "list"}, nil, &out); !errors.Is(err, controlplane.ErrNoConfig) {
		t.Fatalf("db list without init: %v", err)
	}
	err := run(context.Background(), []string{"-config", config, "init", "-pageserver", "ps:1=http://ps:2", "-safekeeper", "sk:1=http://sk:2"}, nil, &out)
	if err != nil || !strings.Contains(out.String(), "1 safekeepers") {
		t.Fatalf("init = %v, %q", err, out.String())
	}
	out.Reset()
	if err := run(context.Background(), []string{"-config", config, "db", "list"}, nil, &out); err != nil || out.Len() != 0 {
		t.Fatalf("db list = %q, %v", out.String(), err)
	}
	if err := run(context.Background(), []string{"-config", config, "db", "shell", "shop", "-at", "zz"}, nil, &out); !errors.Is(err, errUsage) {
		t.Fatalf("bad -at: %v", err)
	}
	if err := run(context.Background(), []string{"-config", config, "db", "show", "shop"}, nil, &out); !errors.Is(err, controlplane.ErrNoDatabase) {
		t.Fatalf("show unknown: %v", err)
	}
}
