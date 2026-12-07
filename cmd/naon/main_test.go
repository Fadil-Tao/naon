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
	"time"

	"github.com/Fadil-Tao/naon/internal/controlplane"
	"github.com/Fadil-Tao/naon/internal/controlplane/cptest"
	"github.com/Fadil-Tao/naon/internal/controlplane/hrana"
	"github.com/Fadil-Tao/naon/internal/controlplane/httpapi"
)

func server(t *testing.T) string { return authServer(t, "") }

func authServer(t *testing.T, admin string) string {
	t.Helper()
	c := cptest.New(t)
	cfg := controlplane.Config{Pageserver: controlplane.Service{Addr: c.Pageserver.Addr, HTTP: c.Pageserver.HTTP}, AdminToken: admin}
	for _, sk := range c.Safekeepers {
		cfg.Safekeepers = append(cfg.Safekeepers, controlplane.Service{Addr: sk.Addr, HTTP: sk.HTTP})
	}
	cp, err := controlplane.Open(t.TempDir(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	computes := controlplane.NewComputes(cp)
	sql := hrana.New(cp, computes, hrana.DefaultConfig())
	srv := httptest.NewServer(sql.Wrap(httpapi.Handler(cp, computes)))
	t.Cleanup(func() {
		srv.Close()
		sql.Close()
		computes.Close()
	})
	return strings.Replace(srv.URL, "127.0.0.1", "localhost", 1)
}

func naon(t *testing.T, host, stdin string, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	err := run(context.Background(), append([]string{"-host", host}, args...), strings.NewReader(stdin), &out)
	return out.String(), err
}

func shellSession(t *testing.T) *hrana.Client {
	t.Helper()
	host := server(t)
	if _, err := naon(t, host, "", "db", "create", "shop"); err != nil {
		t.Fatal(err)
	}
	u, err := databaseURL(host, "shop", "main")
	if err != nil {
		t.Fatal(err)
	}
	s, err := openSession(context.Background(), u, "", "")
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func runShell(t *testing.T, s *hrana.Client, input string, interactive bool) (string, error) {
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
}

func TestShellTransaction(t *testing.T) {
	s := shellSession(t)
	out, err := runShell(t, s, "CREATE TABLE t(x);\nBEGIN;\nINSERT INTO t VALUES (1);\nSELECT count(*) AS n FROM t;\nROLLBACK;\nSELECT count(*) AS n FROM t;\n", true)
	if err != nil || !strings.Contains(out, "n\n1\n") || !strings.Contains(out, "n\n0\n") || !strings.Contains(out, "naon*> ") {
		t.Fatalf("rollback session = %q, %v", out, err)
	}
	out, err = runShell(t, s, "BEGIN;\nINSERT INTO t VALUES (2);\nCOMMIT;\nSELECT x FROM t;\n", false)
	if err != nil || out != "x\n2\n" {
		t.Fatalf("commit session = %q, %v", out, err)
	}
}

func TestShellMetaCommands(t *testing.T) {
	s := shellSession(t)
	start := s.Lsn()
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
	if s.Lsn() == start || strings.Count(out, s.Lsn()) != 1 || !strings.Contains(out, "x\n.lsn") {
		t.Fatalf("meta command inside a statement: %q (lsn %s, was %s)", out, s.Lsn(), start)
	}
}

func TestCommands(t *testing.T) {
	host := server(t)
	out, err := naon(t, host, "", "db", "create", "shop")
	if err != nil || !strings.HasPrefix(out, "created shop (tenant ") || !strings.Contains(out, "branch main at 0/100\ntoken: naon_") {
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
	want := strings.Replace(host, "localhost", "dev--shop.localhost", 1)
	if err != nil || out != want+"\n" {
		t.Fatalf("url = %q, %v; want %s", out, err, want)
	}
	if out, err := naon(t, host, "SELECT x FROM t ORDER BY x;\n", "shell", want); err != nil || out != "x\n1\n" {
		t.Fatalf("shell <url> = %q, %v", out, err)
	}
	if out, _ := naon(t, host, "", "db", "url", "shop"); out != strings.Replace(host, "localhost", "shop.localhost", 1)+"\n" {
		t.Fatalf("main url = %q", out)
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
	for _, args := range [][]string{nil, {"db"}, {"db", "nuke", "x"}, {"db", "drop"}, {"what", "x"}, {"-bad"}, {"db", "create"},
		{"db", "shell", "shop", "-at", "zz"}, {"db", "branch", "shop", "dev", "-at", "zz"}, {"shell"}, {"shell", "a", "b"},
		{"-host", "http://10.0.0.5:8080", "db", "url", "shop"}, {"-host", "http://10.0.0.5:8080", "db", "shell", "shop"}} {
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

func TestBranchDeleteAndGC(t *testing.T) {
	host := server(t)
	if _, err := naon(t, host, "", "db", "create", "shop"); err != nil {
		t.Fatal(err)
	}
	if _, err := naon(t, host, "", "db", "branch", "shop", "dev"); err != nil {
		t.Fatal(err)
	}
	if out, err := naon(t, host, "", "db", "branch", "shop", "dev", "-delete"); err != nil || out != "deleted branch dev of shop\n" {
		t.Fatalf("delete = %q, %v", out, err)
	}
	if out, err := naon(t, host, "", "db", "list"); err != nil || out != "shop\tmain\n" {
		t.Fatalf("list after delete = %q, %v", out, err)
	}
	if _, err := naon(t, host, "", "db", "branch", "shop", "main", "-delete"); err == nil || !strings.Contains(err.Error(), "drop the database") {
		t.Fatalf("delete main: %v", err)
	}
	if out, err := naon(t, host, "", "db", "gc", "shop", "-horizon", "0"); err != nil || !strings.HasPrefix(out, "gc cutoff ") {
		t.Fatalf("gc = %q, %v", out, err)
	}
	if _, err := naon(t, host, "", "db", "gc", "shop", "-branch", "dev"); err == nil || !strings.Contains(err.Error(), "unknown branch") {
		t.Fatalf("gc deleted branch: %v", err)
	}
}

func TestAuthFlow(t *testing.T) {
	host := authServer(t, "admin-secret")
	if _, err := naon(t, host, "", "db", "list"); err == nil || !strings.Contains(err.Error(), "admin token required") {
		t.Fatalf("list without a token: %v", err)
	}
	out, err := naon(t, host, "", "-token", "admin-secret", "db", "create", "shop")
	if err != nil {
		t.Fatal(err)
	}
	_, rest, _ := strings.Cut(out, "token: ")
	dbToken, _, _ := strings.Cut(rest, " ")
	if !strings.HasPrefix(dbToken, "naon_") {
		t.Fatalf("no token in %q", out)
	}
	if _, err := naon(t, host, "", "-token", dbToken, "db", "list"); err == nil {
		t.Fatal("database token reached the management API")
	}
	if out, err := naon(t, host, "SELECT 41 + 1 AS n;\n", "-token", dbToken, "db", "shell", "shop"); err != nil || out != "n\n42\n" {
		t.Fatalf("shell with the database token = %q, %v", out, err)
	}
	if _, err := naon(t, host, "SELECT 1;\n", "db", "shell", "shop"); err == nil || !strings.Contains(err.Error(), "UNAUTHORIZED") {
		t.Fatalf("shell without a token: %v", err)
	}

	t.Setenv("NAON_TOKEN", "admin-secret")
	out, err = naon(t, host, "", "db", "token", "shop")
	if err != nil || !strings.HasPrefix(out, "token: naon_") {
		t.Fatalf("rotate via NAON_TOKEN = %q, %v", out, err)
	}
	newToken, _, _ := strings.Cut(strings.TrimPrefix(out, "token: "), " ")
	if _, err := naon(t, host, "SELECT 1;\n", "-token", dbToken, "db", "shell", "shop"); err == nil {
		t.Fatal("old database token still works after rotation")
	}
	if _, err := naon(t, host, "SELECT 1;\n", "-token", newToken, "db", "shell", "shop"); err != nil {
		t.Fatalf("new database token: %v", err)
	}
}

func TestDrop(t *testing.T) {
	host := server(t)
	for _, name := range []string{"shop", "tmp"} {
		if _, err := naon(t, host, "", "db", "create", name); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := naon(t, host, "nope\n", "db", "drop", "shop"); err == nil || !strings.Contains(err.Error(), "not confirmed") {
		t.Fatalf("drop with the wrong name: %v", err)
	}
	if _, err := naon(t, host, "", "db", "drop", "shop"); err == nil || !strings.Contains(err.Error(), "not confirmed") {
		t.Fatalf("drop with no answer: %v", err)
	}
	if out, err := naon(t, host, "", "db", "list"); err != nil || out != "shop\tmain\ntmp\tmain\n" {
		t.Fatalf("list after unconfirmed drops = %q, %v", out, err)
	}
	if out, err := naon(t, host, "shop\n", "db", "drop", "shop"); err != nil || !strings.HasSuffix(out, "type the name to confirm: dropped shop\n") {
		t.Fatalf("confirmed drop = %q, %v", out, err)
	}
	if out, err := naon(t, host, "", "db", "drop", "tmp", "-yes"); err != nil || out != "dropped tmp\n" {
		t.Fatalf("drop -yes = %q, %v", out, err)
	}
	if out, err := naon(t, host, "", "db", "list"); err != nil || out != "" {
		t.Fatalf("list after drops = %q, %v", out, err)
	}
	if _, err := naon(t, host, "", "db", "drop", "shop", "-yes"); err == nil || !strings.Contains(err.Error(), "unknown database") {
		t.Fatalf("drop again: %v", err)
	}
}

func TestParseAt(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	local := func(s string) string {
		tm, err := time.ParseInLocation("2006-01-02 15:04:05", s, time.Local)
		if err != nil {
			t.Fatal(err)
		}
		return tm.UTC().Format(time.RFC3339Nano)
	}
	for in, want := range map[string]string{
		"":                          "",
		"0/4220":                    "0/4220",
		"15m ago":                   "2026-12-07T11:45:00Z",
		" 2h30m ago ":               "2026-12-07T09:30:00Z",
		"2026-12-07T10:30:00+07:00": "2026-12-07T03:30:00Z",
		"2026-12-07T10:30:00.5Z":    "2026-12-07T10:30:00.5Z",
		"2026-12-07 10:30":          local("2026-12-07 10:30:00"),
		"2026-12-07 10:30:05":       local("2026-12-07 10:30:05"),
	} {
		if got, err := parseAt(in, now); err != nil || got != want {
			t.Errorf("parseAt(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	for _, in := range []string{"yesterday", "15 ago", "-5m ago", "2026-13-40 10:30", "0/xyz"} {
		if _, err := parseAt(in, now); !errors.Is(err, errUsage) {
			t.Errorf("parseAt(%q): %v, want usage error", in, err)
		}
	}
}

func TestAtTime(t *testing.T) {
	host := server(t)
	if _, err := naon(t, host, "", "db", "create", "shop"); err != nil {
		t.Fatal(err)
	}
	if _, err := naon(t, host, "CREATE TABLE t(x);\nINSERT INTO t VALUES (1);\n", "db", "shell", "shop"); err != nil {
		t.Fatal(err)
	}
	good := time.Now().UTC().Format(time.RFC3339Nano)
	time.Sleep(20 * time.Millisecond)
	if _, err := naon(t, host, "INSERT INTO t VALUES (2);\n", "db", "shell", "shop"); err != nil {
		t.Fatal(err)
	}
	if out, err := naon(t, host, "SELECT count(*) AS n FROM t;\n", "db", "shell", "shop", "-at", good); err != nil || out != "n\n1\n" {
		t.Fatalf("shell -at %s = %q, %v", good, out, err)
	}
	if out, err := naon(t, host, "SELECT count(*) AS n FROM t;\n", "db", "shell", "shop", "-at", "1h ago"); err == nil || !strings.Contains(err.Error(), "no history") {
		t.Fatalf("shell -at 1h ago = %q, %v; want no history", out, err)
	}
	out, err := naon(t, host, "", "db", "branch", "shop", "past", "-at", good)
	if err != nil || !strings.Contains(out, "(last commit at or before ") {
		t.Fatalf("branch -at time = %q, %v", out, err)
	}
	if out, err := naon(t, host, "SELECT count(*) AS n FROM t;\n", "db", "shell", "shop", "-branch", "past"); err != nil || out != "n\n1\n" {
		t.Fatalf("past branch = %q, %v", out, err)
	}
	out, err = naon(t, host, "", "db", "show", "shop")
	if err != nil || !strings.Contains(out, "HISTORY FROM") || !strings.Contains(out, time.Now().Format("2006-01-02")) {
		t.Fatalf("show = %q, %v", out, err)
	}
}
