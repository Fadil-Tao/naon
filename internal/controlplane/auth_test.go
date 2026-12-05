package controlplane

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestTokens(t *testing.T) {
	c := newCluster(t)
	c.cfg.AdminToken = "admin-secret"
	cp := c.controlPlane(t)
	ctx := context.Background()

	_, t1, err := cp.CreateDatabase(ctx, "shop")
	if err != nil || !strings.HasPrefix(t1, tokenPrefix) || len(t1) != len(tokenPrefix)+64 {
		t.Fatalf("create = token %q, %v", t1, err)
	}
	if _, again, err := cp.CreateDatabase(ctx, "shop"); !errors.Is(err, ErrExists) || again != "" {
		t.Fatalf("create twice = %q, %v; want ErrExists and no token", again, err)
	}
	stateFile := func() string {
		b, err := os.ReadFile(filepath.Join(cp.dir, StateFileName))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	if s := stateFile(); strings.Contains(s, t1) || !strings.Contains(s, "token_hash = \""+hashToken(t1)+"\"") {
		t.Fatalf("state.toml must hold the hash, not the token:\n%s", s)
	}

	for _, c := range []struct {
		db, token string
		want      bool
	}{
		{"shop", t1, true},
		{"shop", "admin-secret", true},
		{"other", "admin-secret", true},
		{"other", t1, false},
		{"shop", "", false},
		{"shop", "wrong", false},
		{"shop", t1[:len(t1)-1], false},
	} {
		if got := cp.CanQuery(c.db, c.token); got != c.want {
			t.Errorf("CanQuery(%s, %.12q) = %v, want %v", c.db, c.token, got, c.want)
		}
	}
	if !cp.IsAdmin("admin-secret") || cp.IsAdmin(t1) || cp.IsAdmin("") || !cp.AuthEnabled() {
		t.Fatal("admin checks wrong")
	}

	t2, err := cp.RotateToken("shop")
	if err != nil || t2 == t1 {
		t.Fatalf("rotate = %q, %v", t2, err)
	}
	if cp.CanQuery("shop", t1) || !cp.CanQuery("shop", t2) || strings.Contains(stateFile(), t2) {
		t.Fatal("rotation did not replace the old token, or stored the new one in plain text")
	}
	if _, err := cp.RotateToken("nope"); !errors.Is(err, ErrNoDatabase) {
		t.Fatalf("rotate unknown: %v, want ErrNoDatabase", err)
	}
	reloaded, err := Open(cp.dir, cp.cfg)
	if err != nil || !reloaded.CanQuery("shop", t2) {
		t.Fatalf("token lost on reload: %v", err)
	}

	c.Safekeepers[0].Down.Store(true)
	if _, tok, err := cp.CreateDatabase(ctx, "half"); !errors.Is(err, ErrService) || tok != "" {
		t.Fatalf("failing create = %q, %v; want ErrService and no token", tok, err)
	}
	c.Safekeepers[0].Down.Store(false)
	_, resumed, err := cp.CreateDatabase(ctx, "half")
	if err != nil || resumed == "" || !cp.CanQuery("half", resumed) {
		t.Fatalf("resumed create = %q, %v; want a fresh working token", resumed, err)
	}
}

func TestAuthDisabled(t *testing.T) {
	cp := newCluster(t).controlPlane(t)
	if cp.AuthEnabled() || !cp.IsAdmin("") || !cp.CanQuery("anything", "") {
		t.Fatal("empty admin token must turn auth off")
	}
}

func TestBearer(t *testing.T) {
	for header, want := range map[string]string{
		"Bearer abc":   "abc",
		"Bearer  abc ": "abc",
		"Basic abc":    "",
		"bearer abc":   "",
		"":             "",
	} {
		r, _ := http.NewRequest(http.MethodGet, "http://x", nil)
		if header != "" {
			r.Header.Set("Authorization", header)
		}
		if got := Bearer(r); got != want {
			t.Errorf("Bearer(%q) = %q, want %q", header, got, want)
		}
	}
}
