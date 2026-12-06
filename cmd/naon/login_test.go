package main

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "naon-cli-test")
	if err != nil {
		panic(err)
	}
	os.Setenv("XDG_CONFIG_HOME", dir)
	os.Setenv("HOME", dir)
	os.Unsetenv("NAON_HOST")
	os.Unsetenv("NAON_TOKEN")
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

func logout(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		p, _ := loginPath()
		os.Remove(p)
	})
}

func TestLogin(t *testing.T) {
	logout(t)
	host := authServer(t, "admin-secret")
	p, err := loginPath()
	if err != nil {
		t.Fatal(err)
	}

	if _, err := naon(t, host, "wrong\n", "login"); err == nil || !strings.Contains(err.Error(), "admin token required") {
		t.Fatalf("login with a wrong token: %v", err)
	}
	if _, err := naon(t, host, "\n", "login"); err == nil || !strings.Contains(err.Error(), "no token given") {
		t.Fatalf("login with no token: %v", err)
	}
	if _, err := os.Stat(p); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("failed login left %s: %v", p, err)
	}

	out, err := naon(t, host, "admin-secret\n", "login")
	if err != nil || out != "admin token for "+host+": logged in to "+host+"\n" {
		t.Fatalf("login = %q, %v", out, err)
	}
	for path, want := range map[string]fs.FileMode{p: 0o600, filepath.Dir(p): 0o700} {
		if st, err := os.Stat(path); err != nil || st.Mode().Perm() != want {
			t.Fatalf("%s mode = %v, %v; want %v", path, st.Mode().Perm(), err, want)
		}
	}
	if l, err := loadLogin(); err != nil || l != (savedLogin{Host: host, Token: "admin-secret"}) {
		t.Fatalf("saved login = %+v, %v", l, err)
	}

	var buf bytes.Buffer
	if err := run(context.Background(), []string{"db", "create", "shop"}, strings.NewReader(""), &buf); err != nil {
		t.Fatalf("create with the saved login: %v", err)
	}
	if out, err := naon(t, host, "SELECT 41 + 1 AS n;\n", "db", "shell", "shop"); err != nil || out != "n\n42\n" {
		t.Fatalf("db shell with the saved login = %q, %v", out, err)
	}
	u, err := databaseURL(host, "shop", "main")
	if err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	if err := run(context.Background(), []string{"shell", u}, strings.NewReader("SELECT 1 AS n;\n"), &buf); err != nil || buf.String() != "n\n1\n" {
		t.Fatalf("shell %s with the saved login = %q, %v", u, buf.String(), err)
	}

	if out, err := naon(t, host, "", "-token", "admin-secret", "login"); err != nil || !strings.HasPrefix(out, "logged in to ") {
		t.Fatalf("login with -token = %q, %v", out, err)
	}
}

func TestLoginTokenStaysOnHost(t *testing.T) {
	logout(t)
	a, b := authServer(t, "same-secret"), authServer(t, "same-secret")
	if _, err := naon(t, a, "same-secret\n", "login"); err != nil {
		t.Fatal(err)
	}
	if _, err := naon(t, b, "", "db", "list"); err == nil || !strings.Contains(err.Error(), "admin token required") {
		t.Fatalf("saved token for %s was sent to %s: %v", a, b, err)
	}
	if _, err := naon(t, b, "", "-token", "same-secret", "db", "create", "shop"); err != nil {
		t.Fatal(err)
	}
	u, err := databaseURL(b, "shop", "main")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := run(context.Background(), []string{"shell", u}, strings.NewReader("SELECT 1;\n"), &buf); err == nil || !strings.Contains(err.Error(), "UNAUTHORIZED") {
		t.Fatalf("saved token for %s was sent to %s: %v", a, u, err)
	}
}

func TestTokenFor(t *testing.T) {
	l := savedLogin{Host: "http://localhost:8080", Token: "tok"}
	for target, want := range map[string]string{
		"http://localhost:8080":               "tok",
		"http://preview--shop.localhost:8080": "tok",
		"http://localhost:8081":               "",
		"https://localhost:8080":              "",
		"http://notlocalhost:8080":            "",
		"http://localhost.evil.com:8080":      "",
		"::bad":                               "",
	} {
		if got := l.tokenFor(target); got != want {
			t.Errorf("tokenFor(%q) = %q, want %q", target, got, want)
		}
	}
	if got := (savedLogin{Host: "http://localhost:8080"}).tokenFor("http://localhost:8080"); got != "" {
		t.Errorf("no saved token gave %q", got)
	}
}

func TestLogout(t *testing.T) {
	logout(t)
	host := authServer(t, "admin-secret")
	if out, err := naon(t, host, "", "logout"); err != nil || out != "not logged in\n" {
		t.Fatalf("logout without login = %q, %v", out, err)
	}
	if _, err := naon(t, host, "admin-secret\n", "login"); err != nil {
		t.Fatal(err)
	}
	if out, err := naon(t, host, "", "logout"); err != nil || out != "logged out\n" {
		t.Fatalf("logout = %q, %v", out, err)
	}
	if l, err := loadLogin(); err != nil || l != (savedLogin{}) {
		t.Fatalf("login after logout = %+v, %v", l, err)
	}
	if _, err := naon(t, host, "", "db", "list"); err == nil {
		t.Fatal("list worked after logout")
	}
	if _, err := naon(t, host, "", "logout", "x"); !errors.Is(err, errUsage) {
		t.Fatalf("logout x: %v", err)
	}
}

func TestLoginURLArg(t *testing.T) {
	logout(t)
	host := authServer(t, "admin-secret")
	login := func(stdin string, args ...string) (string, error) {
		var buf bytes.Buffer
		err := run(context.Background(), append([]string{"login"}, args...), strings.NewReader(stdin), &buf)
		return buf.String(), err
	}
	for _, args := range [][]string{{"localhost:8080"}, {"ftp://localhost"}, {"http://"}, {host, "extra"}} {
		if _, err := login("admin-secret\n", args...); !errors.Is(err, errUsage) {
			t.Fatalf("login %v: %v, want usage error", args, err)
		}
	}
	out, err := login("admin-secret\n", host+"/")
	if err != nil || out != "admin token for "+host+": logged in to "+host+"\n" {
		t.Fatalf("login %s = %q, %v", host, out, err)
	}
	if l, err := loadLogin(); err != nil || l.Host != host {
		t.Fatalf("saved host = %q, %v", l.Host, err)
	}
	var buf bytes.Buffer
	if err := run(context.Background(), []string{"db", "list"}, strings.NewReader(""), &buf); err != nil {
		t.Fatalf("list after login %s: %v", host, err)
	}
}
