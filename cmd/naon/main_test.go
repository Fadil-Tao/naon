package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"io"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/Fadil-Tao/naon/internal/controlplane"
	"github.com/Fadil-Tao/naon/internal/controlplane/cptest"
	"github.com/Fadil-Tao/naon/internal/controlplane/httpapi"
)

func server(t *testing.T) string {
	t.Helper()
	c := cptest.New(t)
	cfg := controlplane.Config{Pageserver: controlplane.Service{Addr: c.Pageserver.Addr, HTTP: c.Pageserver.HTTP}}
	for _, sk := range c.Safekeepers {
		cfg.Safekeepers = append(cfg.Safekeepers, controlplane.Service{Addr: sk.Addr, HTTP: sk.HTTP})
	}
	cp, err := controlplane.Open(t.TempDir(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	computes := controlplane.NewComputes(cp)
	srv := httptest.NewServer(httpapi.Handler(cp, computes))
	t.Cleanup(func() {
		srv.Close()
		computes.Close()
	})
	return srv.URL
}

func naon(t *testing.T, host, stdin string, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	err := run(context.Background(), append([]string{"-host", host}, args...), strings.NewReader(stdin), &out)
	return out.String(), err
}

func shellSession(t *testing.T) *session {
	t.Helper()
	host := server(t)
	if _, err := naon(t, host, "", "db", "create", "shop"); err != nil {
		t.Fatal(err)
	}
	s, err := openSession(context.Background(), httpapi.NewClient(host), "shop", "main", "")
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func runShell(t *testing.T, s *session, input string, interactive bool) (string, error) {
	t.Helper()
	var out bytes.Buffer
	err := shell(context.Background(), strings.NewReader(input), &out, s, interactive)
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
	s := shellSession(t)
	out, err := runShell(t, s, "CREATE TABLE t(x, y);\nINSERT INTO t VALUES (1, 'one'),\n (2, NULL);\nSELECT x, y FROM t ORDER BY x;\nSELECT x'6869'", false)
	if err != nil {
		t.Fatal(err)
	}
	want := "x | y\n1 | one\n2 | NULL\nx'6869'\nhi\n"
	if out != want {
		t.Fatalf("output:\n%s\nwant:\n%s", out, want)
	}
}

func TestShellErrors(t *testing.T) {
	s := shellSession(t)
	out, err := runShell(t, s, "SELEC 1;\nSELECT 2;\n", false)
	if err == nil || !strings.Contains(err.Error(), "syntax error") || out != "" {
		t.Fatalf("script mode = %q, %v; want stop at first error", out, err)
	}
	out, err = runShell(t, s, "SELEC 1;\nSELECT 2;\n", true)
	if err != nil || !strings.Contains(out, "error:") || !strings.Contains(out, "2\n2\n") {
		t.Fatalf("interactive = %q, %v; want error printed then continue", out, err)
	}
	out, err = runShell(t, s, "BEGIN;\n", true)
	if err != nil || !strings.Contains(out, "error:") {
		t.Fatalf("BEGIN = %q, %v; want an error", out, err)
	}
}

func TestShellMetaCommands(t *testing.T) {
	s := shellSession(t)
	start := s.lsn
	out, err := runShell(t, s, ".lsn\n.help\n.what\n.quit\nSELECT 1;\n", false)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(out, start+"\n") || !strings.Contains(out, ".quit") || !strings.Contains(out, "unknown command .what") || strings.Contains(out, "\n1\n") {
		t.Fatalf("output = %q", out)
	}
	out, _ = runShell(t, s, "SELECT\n1;\n", true)
	if !strings.Contains(out, "naon> ") || !strings.Contains(out, "  ...> ") {
		t.Fatalf("prompts missing: %q", out)
	}
	out, _ = runShell(t, s, "CREATE TABLE t(x);\n.lsn\nSELECT 'x\n.lsn';\n", false)
	if s.lsn == start || strings.Count(out, s.lsn) != 1 || !strings.Contains(out, "x\n.lsn") {
		t.Fatalf("meta command inside a statement: %q (lsn %s, was %s)", out, s.lsn, start)
	}
}

func TestCommands(t *testing.T) {
	host := server(t)
	out, err := naon(t, host, "", "db", "create", "shop")
	if err != nil || !strings.HasPrefix(out, "created shop (tenant ") || !strings.HasSuffix(out, "branch main at 0/100\n") {
		t.Fatalf("create = %q, %v", out, err)
	}
	if _, err := naon(t, host, "CREATE TABLE t(x);\nINSERT INTO t VALUES (1);\n", "db", "shell", "shop"); err != nil {
		t.Fatal(err)
	}
	out, err = naon(t, host, "", "db", "branch", "shop", "dev")
	if err != nil || !strings.HasPrefix(out, "created branch dev from main at ") {
		t.Fatalf("branch = %q, %v", out, err)
	}
	at := strings.TrimSpace(strings.TrimPrefix(out, "created branch dev from main at "))
	if _, err := naon(t, host, "INSERT INTO t VALUES (2);\n", "db", "shell", "shop"); err != nil {
		t.Fatal(err)
	}

	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"db", "shell", "shop", "-branch", "dev"}, "x\n1\n"},
		{[]string{"db", "shell", "shop"}, "x\n1\n2\n"},
		{[]string{"db", "shell", "shop", "-at", at}, "x\n1\n"},
	} {
		if out, err := naon(t, host, "SELECT x FROM t ORDER BY x;\n", c.args...); err != nil || out != c.want {
			t.Fatalf("%v = %q, %v; want %q", c.args, out, err, c.want)
		}
	}

	out, err = naon(t, host, "", "db", "list")
	if err != nil || out != "shop\tdev, main\n" {
		t.Fatalf("list = %q, %v", out, err)
	}
	out, err = naon(t, host, "", "db", "show", "shop")
	if err != nil || !strings.Contains(out, "BRANCH") || !strings.Contains(out, "dev     main") || strings.Count(out, "3/3") != 2 {
		t.Fatalf("show = %q, %v", out, err)
	}
	out, err = naon(t, host, "", "db", "url", "shop", "-branch", "dev")
	if err != nil || out != host+"/v1/databases/shop/branches/dev\n" {
		t.Fatalf("url = %q, %v", out, err)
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

func TestRunUsage(t *testing.T) {
	host := server(t)
	for _, args := range [][]string{nil, {"db"}, {"db", "drop", "x"}, {"what", "x"}, {"-bad"}, {"db", "create"},
		{"db", "shell", "shop", "-at", "zz"}, {"db", "branch", "shop", "dev", "-at", "zz"}} {
		if _, err := naon(t, host, "", args...); !errors.Is(err, errUsage) {
			t.Fatalf("run %v: %v, want usage error", args, err)
		}
	}
	for _, args := range [][]string{{"db", "show", "shop"}, {"db", "shell", "shop"}} {
		if _, err := naon(t, host, "", args...); err == nil || !strings.Contains(err.Error(), "unknown database") {
			t.Fatalf("%v on unknown db: %v", args, err)
		}
	}
	if _, err := naon(t, "http://127.0.0.1:1", "", "db", "list"); err == nil {
		t.Fatal("list against a dead host succeeded")
	}
	t.Setenv("NAON_HOST", host)
	var out bytes.Buffer
	if err := run(context.Background(), []string{"db", "list"}, nil, &out); err != nil || out.Len() != 0 {
		t.Fatalf("list via NAON_HOST = %q, %v", out.String(), err)
	}
}
