package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/controlplane"
	"github.com/Fadil-Tao/naon/internal/controlplane/cptest"
)

type fixture struct {
	client   *Client
	cp       *controlplane.ControlPlane
	computes *controlplane.Computes
	url      string
}

func newFixture(t *testing.T) *fixture { return newAuthFixture(t, "") }

func newAuthFixture(t *testing.T, admin string) *fixture {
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
	srv := httptest.NewServer(Handler(cp, computes))
	t.Cleanup(func() {
		srv.Close()
		computes.Close()
	})
	return &fixture{client: NewClient(srv.URL, admin), cp: cp, computes: computes, url: srv.URL}
}

func (f *fixture) create(t *testing.T, db string) {
	t.Helper()
	if _, err := f.client.CreateDatabase(context.Background(), db); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) exec(t *testing.T, db, branch, sql string) {
	t.Helper()
	s, err := f.computes.Writer(db, branch)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB.Exec(sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func (f *fixture) ints(t *testing.T, db, branch, sql string) []int {
	t.Helper()
	s, err := f.computes.Writer(db, branch)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := s.DB.Query(sql)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	defer rows.Close()
	var out []int
	for rows.Next() {
		var x int
		if err := rows.Scan(&x); err != nil {
			t.Fatal(err)
		}
		out = append(out, x)
	}
	return out
}

func status(err error) int {
	var e *Error
	if errors.As(err, &e) {
		return e.Status
	}
	return 0
}

func TestDatabasesAndBranches(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	info, err := f.client.CreateDatabase(ctx, "shop")
	if err != nil || info.Name != "shop" || len(info.Branches) != 1 || info.Branches[0].Name != "main" || info.Tenant == "" {
		t.Fatalf("create = %+v, %v", info, err)
	}
	if _, err := f.client.CreateDatabase(ctx, "shop"); status(err) != http.StatusConflict {
		t.Fatalf("create twice: %v, want 409", err)
	}
	if _, err := f.client.CreateDatabase(ctx, "bad name"); status(err) != http.StatusBadRequest {
		t.Fatalf("bad name: %v, want 400", err)
	}

	f.exec(t, "shop", "main", "CREATE TABLE t(x)")
	f.exec(t, "shop", "main", "INSERT INTO t VALUES (1)")
	b, err := f.client.CreateBranch(ctx, "shop", CreateBranchRequest{Name: "dev"})
	if err != nil || b.Parent != "main" || b.Lsn == "" {
		t.Fatalf("branch = %+v, %v", b, err)
	}
	f.exec(t, "shop", "dev", "INSERT INTO t VALUES (2)")
	if got := f.ints(t, "shop", "main", "SELECT x FROM t ORDER BY x"); !slices.Equal(got, []int{1}) {
		t.Fatalf("main = %v, want [1]", got)
	}
	if got := f.ints(t, "shop", "dev", "SELECT x FROM t ORDER BY x"); !slices.Equal(got, []int{1, 2}) {
		t.Fatalf("dev = %v, want [1 2]", got)
	}

	for name, req := range map[string]CreateBranchRequest{
		"unknown parent": {Name: "x", From: "nope"},
		"bad lsn":        {Name: "x", At: "zz"},
		"unaligned":      {Name: "x", At: "0/103"},
		"bad name":       {Name: "a/b"},
		"exists":         {Name: "dev"},
	} {
		want := map[string]int{"unknown parent": 404, "exists": 409}[name]
		if want == 0 {
			want = http.StatusBadRequest
		}
		if _, err := f.client.CreateBranch(ctx, "shop", req); status(err) != want {
			t.Fatalf("%s: %v, want %d", name, err, want)
		}
	}

	list, err := f.client.Databases(ctx)
	if err != nil || len(list) != 1 || len(list[0].Branches) != 2 || list[0].Branches[0].Name != "dev" {
		t.Fatalf("list = %+v, %v", list, err)
	}
	sts, err := f.client.Status(ctx, "shop")
	if err != nil || len(sts) != 2 {
		t.Fatalf("status = %+v, %v", sts, err)
	}
	for _, st := range sts {
		if st.Error != "" || st.SafekeepersUp != 3 || st.Safekeepers != 3 || st.CommitLsn == "" {
			t.Fatalf("status %s = %+v", st.Name, st)
		}
	}
	if _, err := f.client.Status(ctx, "nope"); status(err) != http.StatusNotFound {
		t.Fatalf("status of unknown: %v, want 404", err)
	}
}

func TestDeleteBranchAndGC(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.create(t, "shop")
	f.exec(t, "shop", "main", "CREATE TABLE t(x)")
	for _, b := range []CreateBranchRequest{{Name: "dev"}, {Name: "feature", From: "dev"}} {
		if _, err := f.client.CreateBranch(ctx, "shop", b); err != nil {
			t.Fatal(err)
		}
	}
	f.exec(t, "shop", "feature", "INSERT INTO t VALUES (1)")

	for name, want := range map[string]int{"main": http.StatusBadRequest, "dev": http.StatusConflict, "nope": http.StatusNotFound} {
		if err := f.client.DeleteBranch(ctx, "shop", name); status(err) != want {
			t.Fatalf("delete %s: %v, want %d", name, err, want)
		}
	}
	if err := f.client.DeleteBranch(ctx, "shop", "feature"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.computes.Writer("shop", "feature"); !errors.Is(err, controlplane.ErrNoBranch) {
		t.Fatalf("compute for a deleted branch: %v, want ErrNoBranch", err)
	}
	list, err := f.client.Databases(ctx)
	if err != nil || len(list[0].Branches) != 2 {
		t.Fatalf("branches after delete = %+v, %v", list, err)
	}

	zero := uint64(0)
	res, err := f.client.GC(ctx, "shop", "main", &zero)
	if err != nil || res.Cutoff == "" || res.Removed == nil {
		t.Fatalf("gc = %+v, %v", res, err)
	}
	if _, err := f.client.GC(ctx, "shop", "feature", nil); status(err) != http.StatusNotFound {
		t.Fatalf("gc a deleted branch: %v, want 404", err)
	}
}

func TestAdminAuth(t *testing.T) {
	f := newAuthFixture(t, "admin-secret")
	ctx := context.Background()
	info, err := f.client.CreateDatabase(ctx, "shop")
	if err != nil || !strings.HasPrefix(info.Token, "naon_") {
		t.Fatalf("create = %+v, %v; want a database token", info, err)
	}
	for name, token := range map[string]string{"none": "", "wrong": "nope", "database token": info.Token} {
		if _, err := NewClient(f.url, token).Databases(ctx); status(err) != http.StatusUnauthorized {
			t.Fatalf("list with %s: %v, want 401", name, err)
		}
	}
	resp, err := http.Get(f.url + "/v1/databases")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized || resp.Header.Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("raw request = %d %q", resp.StatusCode, resp.Header.Get("WWW-Authenticate"))
	}
	if list, err := f.client.Databases(ctx); err != nil || len(list) != 1 || list[0].Token != "" {
		t.Fatalf("admin list = %+v, %v; tokens must never be listed", list, err)
	}
	fresh, err := f.client.RotateToken(ctx, "shop")
	if err != nil || fresh == info.Token || !f.cp.CanQuery("shop", fresh) || f.cp.CanQuery("shop", info.Token) {
		t.Fatalf("rotate = %q, %v", fresh, err)
	}
	if _, err := f.client.RotateToken(ctx, "nope"); status(err) != http.StatusNotFound {
		t.Fatalf("rotate unknown: %v, want 404", err)
	}
}

func TestDropDatabase(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.create(t, "shop")
	f.create(t, "other")
	f.exec(t, "shop", "main", "CREATE TABLE t(x)")
	if _, err := f.client.CreateBranch(ctx, "shop", CreateBranchRequest{Name: "dev"}); err != nil {
		t.Fatal(err)
	}
	if err := f.client.DropDatabase(ctx, "nope"); status(err) != http.StatusNotFound {
		t.Fatalf("drop unknown: %v, want 404", err)
	}
	if err := f.client.DropDatabase(ctx, "shop"); err != nil {
		t.Fatal(err)
	}
	for _, b := range []string{"main", "dev"} {
		if _, err := f.computes.Writer("shop", b); !errors.Is(err, controlplane.ErrNoDatabase) {
			t.Fatalf("compute for dropped %s: %v, want ErrNoDatabase", b, err)
		}
	}
	list, err := f.client.Databases(ctx)
	if err != nil || len(list) != 1 || list[0].Name != "other" {
		t.Fatalf("databases after drop = %+v, %v", list, err)
	}
	if err := f.client.DropDatabase(ctx, "shop"); status(err) != http.StatusNotFound {
		t.Fatalf("second drop: %v, want 404", err)
	}
}

func TestDropNeedsAdmin(t *testing.T) {
	f := newAuthFixture(t, "admin-secret")
	ctx := context.Background()
	info, err := f.client.CreateDatabase(ctx, "shop")
	if err != nil {
		t.Fatal(err)
	}
	for name, token := range map[string]string{"none": "", "database token": info.Token} {
		if err := NewClient(f.url, token).DropDatabase(ctx, "shop"); status(err) != http.StatusUnauthorized {
			t.Fatalf("drop with %s: %v, want 401", name, err)
		}
	}
	if err := f.client.DropDatabase(ctx, "shop"); err != nil {
		t.Fatal(err)
	}
	if f.cp.CanQuery("shop", info.Token) {
		t.Fatal("token of a dropped database still works")
	}
}

func TestBranchAtTime(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.create(t, "shop")
	f.exec(t, "shop", "main", "CREATE TABLE t(x)")
	f.exec(t, "shop", "main", "INSERT INTO t VALUES (1)")
	good := time.Now().UTC().Format(time.RFC3339Nano)
	time.Sleep(20 * time.Millisecond)
	f.exec(t, "shop", "main", "INSERT INTO t VALUES (2)")

	b, err := f.client.CreateBranch(ctx, "shop", CreateBranchRequest{Name: "past", At: good})
	if err != nil {
		t.Fatal(err)
	}
	if got := f.ints(t, "shop", "past", "SELECT x FROM t"); !slices.Equal(got, []int{1}) {
		t.Fatalf("branch at %s (%s) rows = %v, want [1]", good, b.Lsn, got)
	}
	var e *Error
	if _, err := f.client.CreateBranch(ctx, "shop", CreateBranchRequest{Name: "x", At: "yesterday"}); !errors.As(err, &e) || e.Status != 400 {
		t.Fatalf("at junk: %v, want 400", err)
	}
	if _, err := f.client.CreateBranch(ctx, "shop", CreateBranchRequest{Name: "x", At: "2000-01-01T00:00:00Z"}); !errors.As(err, &e) || e.Status != 404 {
		t.Fatalf("at before any history: %v, want 404", err)
	}
	sts, err := f.client.Status(ctx, "shop")
	if err != nil || sts[0].OldestCommitTime == "" || sts[0].LastCommitTime == "" {
		t.Fatalf("status = %+v, %v; want commit times", sts, err)
	}
}
