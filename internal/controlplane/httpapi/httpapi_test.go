package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/Fadil-Tao/naon/internal/controlplane"
	"github.com/Fadil-Tao/naon/internal/controlplane/cptest"
)

type fixture struct {
	client *Client
	cp     *controlplane.ControlPlane
	url    string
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
	return &fixture{client: NewClient(srv.URL, admin), cp: cp, url: srv.URL}
}

func (f *fixture) create(t *testing.T, db string) {
	t.Helper()
	if _, err := f.client.CreateDatabase(context.Background(), db); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) query(t *testing.T, db, branch, at, sql string, args ...any) QueryResponse {
	t.Helper()
	res, err := f.client.Query(context.Background(), db, branch, at, Statement{SQL: sql, Args: args})
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return res
}

func (f *fixture) ints(t *testing.T, db, branch, at, sql string) []string {
	t.Helper()
	var out []string
	for _, row := range f.query(t, db, branch, at, sql).Rows {
		out = append(out, row[0].(json.Number).String())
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

	f.query(t, "shop", "main", "", "CREATE TABLE t(x)")
	f.query(t, "shop", "main", "", "INSERT INTO t VALUES (1)")
	b, err := f.client.CreateBranch(ctx, "shop", CreateBranchRequest{Name: "dev"})
	if err != nil || b.Parent != "main" || b.Lsn == "" {
		t.Fatalf("branch = %+v, %v", b, err)
	}
	f.query(t, "shop", "dev", "", "INSERT INTO t VALUES (2)")
	if got := f.ints(t, "shop", "main", "", "SELECT x FROM t ORDER BY x"); !slices.Equal(got, []string{"1"}) {
		t.Fatalf("main = %v, want [1]", got)
	}
	if got := f.ints(t, "shop", "dev", "", "SELECT x FROM t ORDER BY x"); !slices.Equal(got, []string{"1", "2"}) {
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
	if _, err := f.client.Query(ctx, "nope", "main", "", Statement{SQL: "SELECT 1"}); status(err) != http.StatusNotFound {
		t.Fatalf("query unknown db: %v, want 404", err)
	}
	if _, err := f.client.Query(ctx, "shop", "nope", "", Statement{SQL: "SELECT 1"}); status(err) != http.StatusNotFound {
		t.Fatalf("query unknown branch: %v, want 404", err)
	}
}

func TestQueryValues(t *testing.T) {
	f := newFixture(t)
	f.create(t, "shop")
	f.query(t, "shop", "main", "", "CREATE TABLE v(i, f, s, n, b, blob)")
	f.query(t, "shop", "main", "", "INSERT INTO v VALUES (?, ?, ?, ?, ?, ?)",
		int64(1)<<62+1, 1.5, "it's", nil, true, map[string]any{"base64": "aGk="})
	res := f.query(t, "shop", "main", "", "SELECT i, f, s, n, b, blob FROM v")
	if !slices.Equal(res.Columns, []string{"i", "f", "s", "n", "b", "blob"}) || len(res.Rows) != 1 {
		t.Fatalf("result = %+v", res)
	}
	row := res.Rows[0]
	want := []any{json.Number("4611686018427387905"), json.Number("1.5"), "it's", nil, json.Number("1"), Blob("hi")}
	for i := range want {
		if b, ok := want[i].(Blob); ok {
			if got, ok := row[i].(Blob); !ok || string(got) != string(b) {
				t.Fatalf("col %d = %#v, want %#v", i, row[i], b)
			}
			continue
		}
		if row[i] != want[i] {
			t.Fatalf("col %d = %#v, want %#v", i, row[i], want[i])
		}
	}
	if res := f.query(t, "shop", "main", "", "SELECT 1 WHERE 0"); res.Rows == nil || len(res.Rows) != 0 {
		t.Fatalf("empty result rows = %#v, want []", res.Rows)
	}

	for name, st := range map[string]Statement{
		"syntax":         {SQL: "SELEC 1"},
		"two statements": {SQL: "SELECT 1; SELECT 2"},
		"empty":          {SQL: ""},
		"array arg":      {SQL: "SELECT ?", Args: []any{[]any{1}}},
		"object arg":     {SQL: "SELECT ?", Args: []any{map[string]any{"x": 1}}},
		"bad base64":     {SQL: "SELECT ?", Args: []any{map[string]any{"base64": "!!"}}},
	} {
		if _, err := f.client.Query(context.Background(), "shop", "main", "", st); status(err) != http.StatusBadRequest {
			t.Fatalf("%s: %v, want 400", name, err)
		}
	}
	resp, err := http.Post(f.url+"/v1/databases/shop/branches/main/query", "application/json", strings.NewReader("{"))
	if err != nil || resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad json: %v %v", resp.StatusCode, err)
	}
	resp.Body.Close()
}

func TestTransactions(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.create(t, "shop")
	f.query(t, "shop", "main", "", "CREATE TABLE t(x)")

	_, err := f.client.Batch(ctx, "shop", "main", "", []Statement{
		{SQL: "INSERT INTO t VALUES (1)"},
		{SQL: "INSERT INTO nope VALUES (2)"},
	})
	if status(err) != http.StatusBadRequest || !strings.Contains(err.Error(), "statement 2") {
		t.Fatalf("failing batch: %v, want 400 naming statement 2", err)
	}
	if got := f.ints(t, "shop", "main", "", "SELECT count(*) FROM t"); !slices.Equal(got, []string{"0"}) {
		t.Fatalf("rows after failed batch = %v, want 0", got)
	}
	res, err := f.client.Batch(ctx, "shop", "main", "", []Statement{
		{SQL: "INSERT INTO t VALUES (?)", Args: []any{1}},
		{SQL: "INSERT INTO t VALUES (2) RETURNING x"},
		{SQL: "SELECT count(*) FROM t"},
	})
	if err != nil || len(res.Results) != 3 || res.Results[1].Rows[0][0] != json.Number("2") || res.Results[2].Rows[0][0] != json.Number("2") {
		t.Fatalf("batch = %+v, %v", res, err)
	}
	if _, err := f.client.Batch(ctx, "shop", "main", "", nil); status(err) != http.StatusBadRequest {
		t.Fatalf("empty batch: %v, want 400", err)
	}

	if _, err := f.client.Query(ctx, "shop", "main", "", Statement{SQL: "BEGIN"}); status(err) != http.StatusBadRequest {
		t.Fatalf("BEGIN: %v, want 400", err)
	}
	after := f.query(t, "shop", "main", "", "INSERT INTO t VALUES (3)")
	if got := f.ints(t, "shop", "main", after.Lsn, "SELECT x FROM t ORDER BY x"); !slices.Equal(got, []string{"1", "2", "3"}) {
		t.Fatalf("insert after BEGIN not committed: %v", got)
	}
}

func TestReadAtLsn(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.create(t, "shop")
	f.query(t, "shop", "main", "", "CREATE TABLE t(x)")
	first := f.query(t, "shop", "main", "", "INSERT INTO t VALUES (1)")
	f.query(t, "shop", "main", "", "INSERT INTO t VALUES (2)")

	past := f.query(t, "shop", "main", first.Lsn, "SELECT x FROM t ORDER BY x")
	if past.Lsn != first.Lsn || len(past.Rows) != 1 {
		t.Fatalf("at %s = %+v", first.Lsn, past)
	}
	if _, err := f.client.Query(ctx, "shop", "main", first.Lsn, Statement{SQL: "INSERT INTO t VALUES (9)"}); status(err) != http.StatusBadRequest {
		t.Fatalf("write at an LSN: %v, want 400", err)
	}
	if _, err := f.client.Query(ctx, "shop", "main", "zz", Statement{SQL: "SELECT 1"}); status(err) != http.StatusBadRequest {
		t.Fatalf("bad at: %v, want 400", err)
	}
}

func TestComputeRestartsAfterFencing(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.create(t, "shop")
	f.query(t, "shop", "main", "", "CREATE TABLE t(x)")

	other, err := f.cp.OpenWriter("shop", "main")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.DB.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	other.Close()

	if _, err := f.client.Query(ctx, "shop", "main", "", Statement{SQL: "INSERT INTO t VALUES (2)"}); status(err) != http.StatusServiceUnavailable {
		t.Fatalf("query on fenced compute: %v, want 503", err)
	}
	f.query(t, "shop", "main", "", "INSERT INTO t VALUES (3)")
	if got := f.ints(t, "shop", "main", "", "SELECT x FROM t ORDER BY x"); !slices.Equal(got, []string{"1", "3"}) {
		t.Fatalf("rows = %v, want [1 3]", got)
	}
}

func TestDeleteBranchAndGC(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	f.create(t, "shop")
	f.query(t, "shop", "main", "", "CREATE TABLE t(x)")
	for _, b := range []CreateBranchRequest{{Name: "dev"}, {Name: "feature", From: "dev"}} {
		if _, err := f.client.CreateBranch(ctx, "shop", b); err != nil {
			t.Fatal(err)
		}
	}
	f.query(t, "shop", "feature", "", "INSERT INTO t VALUES (1)")

	for name, want := range map[string]int{"main": http.StatusBadRequest, "dev": http.StatusConflict, "nope": http.StatusNotFound} {
		if err := f.client.DeleteBranch(ctx, "shop", name); status(err) != want {
			t.Fatalf("delete %s: %v, want %d", name, err, want)
		}
	}
	if err := f.client.DeleteBranch(ctx, "shop", "feature"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.client.Query(ctx, "shop", "feature", "", Statement{SQL: "SELECT 1"}); status(err) != http.StatusNotFound {
		t.Fatalf("query a deleted branch: %v, want 404", err)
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
	f.query(t, "shop", "main", "", "CREATE TABLE t(x)")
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
		if _, err := f.client.Query(ctx, "shop", b, "", Statement{SQL: "SELECT 1"}); status(err) != http.StatusNotFound {
			t.Fatalf("query dropped %s: %v, want 404", b, err)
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
