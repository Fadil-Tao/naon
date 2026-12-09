package hrana

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ncruces/go-sqlite3"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/Fadil-Tao/naon/internal/controlplane"
	"github.com/Fadil-Tao/naon/internal/controlplane/cptest"
	"github.com/Fadil-Tao/naon/internal/controlplane/httpapi"
	"github.com/Fadil-Tao/naon/internal/metrics"
)

type fixture struct {
	url    string
	server *Server
	cp     *controlplane.ControlPlane
	token  string
}

func newFixture(t *testing.T, cfg Config) *fixture { return newAuthFixture(t, cfg, "") }

func newAuthFixture(t *testing.T, cfg Config, admin string) *fixture {
	t.Helper()
	c := cptest.New(t)
	ccfg := controlplane.Config{Pageserver: controlplane.Service{Addr: c.Pageserver.Addr, HTTP: c.Pageserver.HTTP}, AdminToken: admin}
	for _, sk := range c.Safekeepers {
		ccfg.Safekeepers = append(ccfg.Safekeepers, controlplane.Service{Addr: sk.Addr, HTTP: sk.HTTP})
	}
	cp, err := controlplane.Open(t.TempDir(), ccfg)
	if err != nil {
		t.Fatal(err)
	}
	_, token, err := cp.CreateDatabase(context.Background(), "demo")
	if err != nil {
		t.Fatal(err)
	}
	computes := controlplane.NewComputes(cp)
	s := New(cp, computes, cfg)
	srv := httptest.NewServer(s.Wrap(httpapi.Handler(cp, computes)))
	t.Cleanup(func() {
		srv.Close()
		s.Close()
		computes.Close()
	})
	return &fixture{url: srv.URL, server: s, cp: cp, token: token}
}

type result struct {
	Type     string `json:"type"`
	Response struct {
		Type         string          `json:"type"`
		Result       json.RawMessage `json:"result"`
		IsAutocommit *bool           `json:"is_autocommit"`
	} `json:"response"`
	Error *Error `json:"error"`
}

type reply struct {
	Status     int
	Lsn        string
	CommitTime string
	Baton      *string  `json:"baton"`
	Results    []result `json:"results"`
	Message    string   `json:"message"`
	Code       string   `json:"code"`
}

func (f *fixture) send(t *testing.T, host string, baton *string, header map[string]string, reqs ...StreamRequest) reply {
	t.Helper()
	body, err := json.Marshal(PipelineRequest{Baton: baton, Requests: reqs})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, f.url+"/v2/pipeline", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Host = host
	req.Header.Set("Content-Type", "application/json")
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var r reply
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		t.Fatalf("decode reply (status %d): %v", resp.StatusCode, err)
	}
	r.Status, r.Lsn, r.CommitTime = resp.StatusCode, resp.Header.Get(LsnHeader), resp.Header.Get(CommitTimeHeader)
	return r
}

func str(s string) *string { return &s }

func exec(sql string, args ...Value) StreamRequest {
	return StreamRequest{Type: "execute", Stmt: &Stmt{SQL: str(sql), Args: args}}
}

func closeReq() StreamRequest { return StreamRequest{Type: "close"} }

func stmtResult(t *testing.T, r result) StmtResult {
	t.Helper()
	if r.Type != "ok" {
		t.Fatalf("result = %+v, want ok", r.Error)
	}
	var sr StmtResult
	if err := json.Unmarshal(r.Response.Result, &sr); err != nil {
		t.Fatal(err)
	}
	return sr
}

func goValues(t *testing.T, row []Value) []any {
	t.Helper()
	out := make([]any, len(row))
	for i, v := range row {
		x, err := v.Go()
		if err != nil {
			t.Fatal(err)
		}
		out[i] = x
	}
	return out
}

func (f *fixture) count(t *testing.T, host string) int64 {
	t.Helper()
	r := f.send(t, host, nil, nil, exec("SELECT count(*) FROM t"), closeReq())
	n, _ := stmtResult(t, r.Results[0]).Rows[0][0].Go()
	return n.(int64)
}

func TestRoute(t *testing.T) {
	domains := []string{"localhost", "naon.internal"}
	cases := []struct {
		host, db, branch string
		ok               bool
	}{
		{"demo.localhost:8080", "demo", "main", true},
		{"preview--demo.localhost", "demo", "preview", true},
		{"Preview--Demo.NAON.internal.", "demo", "preview", true},
		{"my-app--my-db.naon.internal:80", "my-db", "my-app", true},
		{"localhost:8080", "", "", false},
		{"naon.internal", "", "", false},
		{"a.b.localhost", "", "", false},
		{"--demo.localhost", "", "", false},
		{"demo.example.com", "", "", false},
		{"10.0.0.5:8080", "", "", false},
	}
	for _, c := range cases {
		db, branch, ok := Route(c.host, domains)
		if db != c.db || branch != c.branch || ok != c.ok {
			t.Errorf("Route(%q) = %q, %q, %v; want %q, %q, %v", c.host, db, branch, ok, c.db, c.branch, c.ok)
		}
	}
}

func TestExecuteValues(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	r := f.send(t, "demo.localhost", nil, nil,
		exec("CREATE TABLE t(i INTEGER, f REAL, s TEXT, b BLOB, n)"),
		exec("INSERT INTO t VALUES (?, ?, ?, ?, ?)", Integer(1<<62+1), Float(1.5), Text("it's"), Blob([]byte("hi")), Null()),
		StreamRequest{Type: "execute", Stmt: &Stmt{SQL: str("INSERT INTO t(i, s) VALUES (:i, @s)"),
			NamedArgs: []NamedArg{{Name: "i", Value: Integer(2)}, {Name: "@s", Value: Text("two")}}}},
		exec("SELECT i, f, s, b, n FROM t ORDER BY i DESC"),
		StreamRequest{Type: "execute", Stmt: &Stmt{SQL: str("SELECT 1"), WantRows: new(bool)}},
		closeReq(),
	)
	if r.Status != http.StatusOK || r.Baton != nil || len(r.Results) != 6 || r.Lsn == "" {
		t.Fatalf("reply = %+v", r)
	}
	if res := stmtResult(t, r.Results[1]); res.AffectedRowCount != 1 || res.LastInsertRowid == nil || *res.LastInsertRowid != "1" {
		t.Fatalf("insert = %+v", res)
	}
	if res := stmtResult(t, r.Results[2]); res.LastInsertRowid == nil || *res.LastInsertRowid != "2" {
		t.Fatalf("named insert = %+v", res)
	}
	sel := stmtResult(t, r.Results[3])
	if sel.AffectedRowCount != 0 || sel.LastInsertRowid != nil || len(sel.Rows) != 2 {
		t.Fatalf("select = %+v", sel)
	}
	wantTypes := []string{"INTEGER", "REAL", "TEXT", "BLOB", ""}
	for i, c := range sel.Cols {
		got := ""
		if c.Decltype != nil {
			got = *c.Decltype
		}
		if got != wantTypes[i] {
			t.Fatalf("col %d decltype = %q, want %q", i, got, wantTypes[i])
		}
	}
	row := goValues(t, sel.Rows[0])
	if row[0] != int64(1<<62+1) || row[1] != 1.5 || row[2] != "it's" || string(row[3].([]byte)) != "hi" || row[4] != nil {
		t.Fatalf("row = %#v", row)
	}
	if sel.Rows[0][0].Type != "integer" || string(sel.Rows[0][0].Value) != `"4611686018427387905"` {
		t.Fatalf("integer wire form = %+v", sel.Rows[0][0])
	}
	if row := goValues(t, sel.Rows[1]); row[0] != int64(2) || row[2] != "two" {
		t.Fatalf("named row = %#v", row)
	}
	if res := stmtResult(t, r.Results[4]); len(res.Rows) != 0 || len(res.Cols) != 1 {
		t.Fatalf("want_rows false = %+v", res)
	}
}

func TestErrors(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	r := f.send(t, "demo.localhost", nil, nil,
		exec("CREATE TABLE t(x UNIQUE)"),
		exec("SELEC 1"),
		exec("INSERT INTO t VALUES (1)"),
		exec("INSERT INTO t VALUES (1)"),
		exec("SELECT 1; SELECT 2"),
		exec("SELECT 1; -- trailing comment"),
		exec("   "),
		StreamRequest{Type: "execute", Stmt: &Stmt{SQL: str("SELECT :nope"), NamedArgs: []NamedArg{{Name: "x", Value: Null()}}}},
		StreamRequest{Type: "teleport"},
		StreamRequest{Type: "execute", Stmt: &Stmt{SQLID: new(int32)}},
		closeReq(),
		exec("SELECT 1"),
	)
	want := []string{"", "SQLITE_ERROR", "", "SQLITE_CONSTRAINT", "SQL_MANY_STATEMENTS", "", "SQL_NO_STATEMENT",
		"ARGS_INVALID", "REQUEST_UNKNOWN", "SQL_ID_UNKNOWN", "", "STREAM_CLOSED"}
	for i, code := range want {
		got := r.Results[i]
		if code == "" && got.Type != "ok" || code != "" && (got.Error == nil || got.Error.Code != code) {
			t.Fatalf("result %d = %s %+v, want code %q", i, got.Type, got.Error, code)
		}
	}
	if !strings.Contains(r.Results[3].Error.Message, "UNIQUE constraint failed") {
		t.Fatalf("constraint message = %q", r.Results[3].Error.Message)
	}

	r = f.send(t, "nope.localhost", nil, nil, exec("SELECT 1"))
	if r.Status != http.StatusNotFound || !strings.Contains(r.Message, "unknown database") {
		t.Fatalf("unknown database = %+v", r)
	}
	r = f.send(t, "dev--demo.localhost", nil, nil, exec("SELECT 1"))
	if r.Status != http.StatusNotFound || !strings.Contains(r.Message, "unknown branch") {
		t.Fatalf("unknown branch = %+v", r)
	}
	r = f.send(t, "demo.localhost", str("made-up"), nil, exec("SELECT 1"))
	if r.Status != http.StatusBadRequest || r.Code != "STREAM_EXPIRED" {
		t.Fatalf("unknown baton = %+v", r)
	}
	resp, err := http.Get(f.url + "/v1/databases")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("management API on the bare host: %v %v", resp.StatusCode, err)
	}
	resp.Body.Close()
}

func TestTransactionAcrossRequests(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	host := "demo.localhost"
	f.send(t, host, nil, nil, exec("CREATE TABLE t(x)"), closeReq())

	r := f.send(t, host, nil, nil, exec("BEGIN"))
	if r.Baton == nil || f.server.Streams() != 1 {
		t.Fatalf("BEGIN = %+v", r)
	}
	first := *r.Baton
	r = f.send(t, host, r.Baton, nil, exec("INSERT INTO t VALUES (1)"), StreamRequest{Type: "get_autocommit"})
	if r.Baton == nil || *r.Baton == first || r.Results[1].Response.IsAutocommit == nil || *r.Results[1].Response.IsAutocommit {
		t.Fatalf("insert in tx = %+v", r)
	}
	second := *r.Baton
	if r := f.send(t, host, &first, nil, exec("SELECT 1")); r.Code != "STREAM_EXPIRED" {
		t.Fatalf("old baton reused: %+v", r)
	}

	// another stream reads beside the open transaction, and sees only what
	// is committed
	start := time.Now()
	other := f.send(t, host, nil, nil, exec("SELECT count(*) FROM t"), closeReq())
	if took := time.Since(start); took > time.Second {
		t.Fatalf("other stream waited %s for the open transaction", took)
	}
	if n, _ := stmtResult(t, other.Results[0]).Rows[0][0].Go(); n != int64(0) {
		t.Fatalf("other stream saw %v rows, want 0 (the insert is uncommitted)", n)
	}

	r = f.send(t, host, &second, nil, exec("COMMIT"), closeReq())
	if r.Baton != nil || r.Results[0].Type != "ok" {
		t.Fatalf("COMMIT = %+v", r)
	}
	if n := f.count(t, host); n != 1 {
		t.Fatalf("after COMMIT: %d rows, want 1", n)
	}
	if f.server.Streams() != 0 {
		t.Fatalf("%d streams left", f.server.Streams())
	}

	r = f.send(t, host, nil, nil, exec("BEGIN"), exec("INSERT INTO t VALUES (2)"), closeReq())
	if r.Baton != nil || f.count(t, host) != 1 {
		t.Fatalf("close inside a transaction must roll back: %+v, count %d", r, f.count(t, host))
	}
}

func TestIdleTransactionRollsBack(t *testing.T) {
	cfg := DefaultConfig()
	cfg.TxTimeout = 100 * time.Millisecond
	f := newFixture(t, cfg)
	host := "demo.localhost"
	f.send(t, host, nil, nil, exec("CREATE TABLE t(x)"), closeReq())
	r := f.send(t, host, nil, nil, exec("BEGIN"), exec("INSERT INTO t VALUES (1)"))
	time.Sleep(300 * time.Millisecond)
	if r := f.send(t, host, r.Baton, nil, exec("COMMIT")); r.Code != "STREAM_EXPIRED" {
		t.Fatalf("expired baton = %+v", r)
	}
	if n := f.count(t, host); n != 0 {
		t.Fatalf("abandoned transaction kept %d rows", n)
	}

	r = f.send(t, host, nil, nil, exec("SELECT 1"))
	time.Sleep(300 * time.Millisecond)
	if r := f.send(t, host, r.Baton, nil, exec("SELECT 2"), closeReq()); r.Status != http.StatusOK {
		t.Fatalf("stream outside a transaction must outlive the tx timeout: %+v", r)
	}
}

func TestBatchConditions(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	host := "demo.localhost"
	f.send(t, host, nil, nil, exec("CREATE TABLE t(x UNIQUE)"), closeReq())
	step := func(i int) *int { return &i }
	ok := func(i int) *BatchCond { return &BatchCond{Type: "ok", Step: step(i)} }
	not := func(c *BatchCond) *BatchCond { return &BatchCond{Type: "not", Cond: c} }
	txBatch := func(stmts ...string) StreamRequest {
		steps := []BatchStep{{Stmt: Stmt{SQL: str("BEGIN DEFERRED")}}}
		for i, s := range stmts {
			steps = append(steps, BatchStep{Condition: ok(i), Stmt: Stmt{SQL: str(s)}})
		}
		last := len(stmts)
		steps = append(steps,
			BatchStep{Condition: &BatchCond{Type: "and", Conds: []BatchCond{*ok(last), *not(&BatchCond{Type: "is_autocommit"})}}, Stmt: Stmt{SQL: str("COMMIT")}},
			BatchStep{Condition: not(ok(last + 1)), Stmt: Stmt{SQL: str("ROLLBACK")}})
		return StreamRequest{Type: "batch", Batch: &Batch{Steps: steps}}
	}
	batchResult := func(r result) BatchResult {
		var br BatchResult
		if err := json.Unmarshal(r.Response.Result, &br); err != nil {
			t.Fatal(err)
		}
		return br
	}

	r := f.send(t, host, nil, nil, txBatch("INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (3)"), closeReq())
	br := batchResult(r.Results[0])
	if br.StepErrors[2] == nil || br.StepErrors[2].Code != "SQLITE_CONSTRAINT" || br.StepResults[3] != nil || br.StepErrors[3] != nil ||
		br.StepResults[4] != nil || br.StepResults[5] == nil {
		t.Fatalf("failing batch = %+v", br)
	}
	if n := f.count(t, host); n != 0 {
		t.Fatalf("failed batch left %d rows", n)
	}

	r = f.send(t, host, nil, nil,
		StreamRequest{Type: "store_sql", SQLID: new(int32), SQL: str("INSERT INTO t VALUES (?)")},
		StreamRequest{Type: "batch", Batch: &Batch{Steps: []BatchStep{
			{Stmt: Stmt{SQLID: new(int32), Args: []Value{Integer(1)}}},
			{Condition: ok(0), Stmt: Stmt{SQLID: new(int32), Args: []Value{Integer(2)}}},
			{Condition: ok(5), Stmt: Stmt{SQL: str("SELECT 1")}},
		}}},
		closeReq())
	if r.Results[1].Type != "error" || r.Results[1].Error.Code != "BATCH_COND_INVALID" {
		t.Fatalf("forward condition = %+v", r.Results[1])
	}
	r = f.send(t, host, nil, nil, txBatch("INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (2)"), closeReq())
	if br := batchResult(r.Results[0]); br.StepResults[3] == nil || br.StepResults[4] != nil || f.count(t, host) != 2 {
		t.Fatalf("good batch = %+v, count %d", br, f.count(t, host))
	}
}

func TestSequenceDescribeReadonly(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	host := "demo.localhost"
	r := f.send(t, host, nil, nil,
		StreamRequest{Type: "sequence", SQL: str("CREATE TABLE t(x INTEGER); INSERT INTO t VALUES (1); INSERT INTO t VALUES (2);")},
		StreamRequest{Type: "describe", SQL: str("SELECT x FROM t WHERE x > :min")},
		exec("BEGIN TRANSACTION READONLY"),
		exec("SELECT count(*) FROM t"),
		exec("COMMIT"),
		closeReq())
	for i, res := range r.Results {
		if res.Type != "ok" {
			t.Fatalf("result %d = %+v", i, res.Error)
		}
	}
	var d DescribeResult
	if err := json.Unmarshal(r.Results[1].Response.Result, &d); err != nil {
		t.Fatal(err)
	}
	if !d.IsReadonly || len(d.Params) != 1 || *d.Params[0].Name != ":min" || len(d.Cols) != 1 || d.Cols[0].Name != "x" || *d.Cols[0].Decltype != "INTEGER" {
		t.Fatalf("describe = %+v", d)
	}
	if n, _ := stmtResult(t, r.Results[3]).Rows[0][0].Go(); n != int64(2) {
		t.Fatalf("count = %v", n)
	}
}

func TestReadAtLsn(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	host := "demo.localhost"
	first := f.send(t, host, nil, nil, exec("CREATE TABLE t(x)"), exec("INSERT INTO t VALUES (1)"), closeReq()).Lsn
	f.send(t, host, nil, nil, exec("INSERT INTO t VALUES (2)"), closeReq())

	r := f.send(t, host, nil, map[string]string{AtLsnHeader: first}, exec("SELECT count(*) FROM t"), exec("INSERT INTO t VALUES (9)"))
	if n, _ := stmtResult(t, r.Results[0]).Rows[0][0].Go(); n != int64(1) || r.Lsn != first || r.Baton != nil {
		t.Fatalf("read at %s = %+v", first, r)
	}
	if r.Results[1].Type != "error" {
		t.Fatal("write at an LSN succeeded")
	}
	if r := f.send(t, host, str("x"), map[string]string{AtLsnHeader: first}, exec("SELECT 1")); r.Status != http.StatusBadRequest {
		t.Fatalf("baton with %s = %+v", AtLsnHeader, r)
	}
	if r := f.send(t, host, nil, map[string]string{AtLsnHeader: "zz"}, exec("SELECT 1")); r.Status != http.StatusBadRequest {
		t.Fatalf("bad lsn = %+v", r)
	}
}

func TestTokenAuth(t *testing.T) {
	f := newAuthFixture(t, DefaultConfig(), "admin-secret")
	ctx := context.Background()
	if _, _, err := f.cp.CreateDatabase(ctx, "other"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.cp.Branch(ctx, "demo", "dev", "main", 0); err != nil {
		t.Fatal(err)
	}
	bearer := func(tok string) map[string]string { return map[string]string{"Authorization": "Bearer " + tok} }
	for _, c := range []struct {
		host   string
		header map[string]string
		want   int
	}{
		{"demo.localhost", nil, http.StatusUnauthorized},
		{"demo.localhost", bearer("wrong"), http.StatusUnauthorized},
		{"demo.localhost", bearer(f.token), http.StatusOK},
		{"dev--demo.localhost", bearer(f.token), http.StatusOK},
		{"other.localhost", bearer(f.token), http.StatusUnauthorized},
		{"other.localhost", bearer("admin-secret"), http.StatusOK},
	} {
		r := f.send(t, c.host, nil, c.header, exec("SELECT 1"), closeReq())
		if r.Status != c.want {
			t.Fatalf("%s with %v = %d %+v, want %d", c.host, c.header, r.Status, r, c.want)
		}
		if c.want == http.StatusUnauthorized && r.Code != "UNAUTHORIZED" {
			t.Fatalf("401 code = %q, want UNAUTHORIZED", r.Code)
		}
	}
	req, _ := http.NewRequest(http.MethodGet, f.url+"/v2", nil)
	req.Host = "demo.localhost"
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("version probe without a token: %v %v", resp.StatusCode, err)
	}
	resp.Body.Close()

	c, err := NewClient("http://demo.localhost"+strings.TrimPrefix(f.url, "http://127.0.0.1"), "", f.token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Execute(ctx, "SELECT 1"); err != nil {
		t.Fatalf("Go client with the database token: %v", err)
	}
}

func TestComputeRestartsAfterFencing(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	host := "demo.localhost"
	f.send(t, host, nil, nil, exec("CREATE TABLE t(x)"), closeReq())

	other, err := f.cp.OpenWriter("demo", "main")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.DB.Exec("INSERT INTO t VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	other.Close()

	r := f.send(t, host, nil, nil, exec("INSERT INTO t VALUES (2)"), closeReq())
	if r.Status == http.StatusOK && r.Results[0].Type == "ok" {
		t.Fatalf("write on a fenced compute succeeded: %+v", r)
	}
	r = f.send(t, host, nil, nil, exec("INSERT INTO t VALUES (3)"), exec("SELECT group_concat(x) FROM t"), closeReq())
	if r.Status != http.StatusOK {
		t.Fatalf("after fencing = %+v", r)
	}
	if got, _ := stmtResult(t, r.Results[1]).Rows[0][0].Go(); got != "1,3" {
		t.Fatalf("rows = %v, want 1,3", got)
	}
}

func TestReadAtTime(t *testing.T) {
	f := newAuthFixture(t, DefaultConfig(), "admin")
	host := "demo.localhost"
	token, err := f.cp.RotateToken("demo")
	if err != nil {
		t.Fatal(err)
	}
	auth := map[string]string{"Authorization": "Bearer " + token}
	with := func(k, v string) map[string]string {
		return map[string]string{"Authorization": auth["Authorization"], k: v}
	}
	f.send(t, host, nil, auth, exec("CREATE TABLE t(x)"), exec("INSERT INTO t VALUES (1)"), closeReq())
	good := time.Now().UTC()
	time.Sleep(20 * time.Millisecond)
	f.send(t, host, nil, auth, exec("INSERT INTO t VALUES (2)"), closeReq())

	r := f.send(t, host, nil, with(AtTimeHeader, good.Format(time.RFC3339Nano)), exec("SELECT count(*) FROM t"))
	if r.Status != http.StatusOK || r.Lsn == "" || r.CommitTime == "" {
		t.Fatalf("read at time = %+v", r)
	}
	if n, _ := stmtResult(t, r.Results[0]).Rows[0][0].Go(); n != int64(1) {
		t.Fatalf("count at %s = %v, want 1", good.Format(time.StampMicro), n)
	}
	if ct, err := time.Parse(time.RFC3339Nano, r.CommitTime); err != nil || ct.After(good) {
		t.Fatalf("commit time %q is after the asked time %s", r.CommitTime, good)
	}
	if r := f.send(t, host, nil, with(AtTimeHeader, "2000-01-01T00:00:00Z"), exec("SELECT 1")); r.Status != http.StatusNotFound {
		t.Fatalf("time before any history = %+v, want 404", r)
	}
	if r := f.send(t, host, nil, with(AtTimeHeader, "yesterday"), exec("SELECT 1")); r.Status != http.StatusBadRequest {
		t.Fatalf("bad time = %+v, want 400", r)
	}
	both := with(AtTimeHeader, good.Format(time.RFC3339Nano))
	both[AtLsnHeader] = r.Lsn
	if r := f.send(t, host, nil, both, exec("SELECT 1")); r.Status != http.StatusBadRequest {
		t.Fatalf("both headers = %+v, want 400", r)
	}

	c, err := NewClient(f.url, good.Format(time.RFC3339Nano), token)
	if err != nil {
		t.Fatal(err)
	}
	c.url = strings.Replace(c.url, "127.0.0.1", "demo.localhost", 1)
	res, err := c.Execute(context.Background(), "SELECT count(*) FROM t")
	if err != nil {
		t.Fatal(err)
	}
	if n, _ := res.Rows[0][0].Go(); n != int64(1) || c.CommitTime() == "" || c.Lsn() != r.Lsn {
		t.Fatalf("client at time: count %v, commit %q, lsn %s; want 1 at %s", n, c.CommitTime(), c.Lsn(), r.Lsn)
	}
	if c.at != r.Lsn || c.atTime != "" {
		t.Fatalf("client did not pin the resolved LSN: at %q atTime %q", c.at, c.atTime)
	}
}

func TestReadOnlyBatch(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	host := "demo.localhost"
	f.send(t, host, nil, nil, exec("CREATE TABLE t(x)"), closeReq())
	step := func(i int) *int { return &i }
	readBatch := func(sql string) StreamRequest {
		return StreamRequest{Type: "batch", Batch: &Batch{Steps: []BatchStep{
			{Stmt: Stmt{SQL: str("BEGIN TRANSACTION READONLY")}},
			{Condition: &BatchCond{Type: "ok", Step: step(0)}, Stmt: Stmt{SQL: str(sql)}},
			{Condition: &BatchCond{Type: "ok", Step: step(1)}, Stmt: Stmt{SQL: str("COMMIT")}},
			{Condition: &BatchCond{Type: "not", Cond: &BatchCond{Type: "ok", Step: step(2)}}, Stmt: Stmt{SQL: str("ROLLBACK")}},
		}}}
	}
	r := f.send(t, host, nil, nil, readBatch("INSERT INTO t VALUES (1)"), exec("INSERT INTO t VALUES (2)"), closeReq())
	var br BatchResult
	if err := json.Unmarshal(r.Results[0].Response.Result, &br); err != nil {
		t.Fatal(err)
	}
	if br.StepErrors[1] == nil || br.StepErrors[1].Code != "SQLITE_READONLY" {
		t.Fatalf("write in a read batch: %+v, want SQLITE_READONLY", br.StepErrors[1])
	}
	if r.Results[1].Type != "ok" {
		t.Fatalf("write after the read batch, same request: %+v", r.Results[1])
	}
	r = f.send(t, host, nil, nil, readBatch("SELECT count(*) FROM t"), exec("INSERT INTO t VALUES (3)"), closeReq())
	if r.Results[0].Type != "ok" || r.Results[1].Type != "ok" {
		t.Fatalf("read batch then write: %+v", r.Results)
	}
	if n := f.count(t, host); n != 2 {
		t.Fatalf("rows = %d, want 2 (only the writes outside the read batch)", n)
	}
	r = f.send(t, host, nil, nil, exec("PRAGMA journal_mode = WAL"), closeReq())
	if r.Results[0].Type != "error" || r.Results[0].Error.Code != "SQLITE_AUTH" {
		t.Fatalf("journal_mode = WAL: %+v, want SQLITE_AUTH", r.Results[0])
	}
}

func TestPooledConnectionsDontLeak(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	host := "demo.localhost"
	value := func(req StreamRequest) any {
		r := f.send(t, host, nil, nil, req, closeReq())
		if r.Results[0].Type != "ok" {
			t.Fatalf("%+v", r.Results[0])
		}
		v, _ := stmtResult(t, r.Results[0]).Rows[0][0].Go()
		return v
	}
	def := value(exec("PRAGMA foreign_keys"))
	flip := map[any]string{int64(0): "ON", int64(1): "OFF"}[def]
	for range 3 {
		f.send(t, host, nil, nil, exec("PRAGMA foreign_keys = "+flip), exec("CREATE TEMP TABLE scratch(a)"), closeReq())
		if v := value(exec("PRAGMA foreign_keys")); v != def {
			t.Fatalf("foreign_keys leaked to the next request: %v, default %v", v, def)
		}
		f.send(t, host, nil, nil, exec("PRAGMA foreign_keys = "+flip), closeReq())
		if v := value(exec("PRAGMA foreign_keys")); v != def {
			t.Fatalf("foreign_keys leaked through a reused connection: %v, default %v", v, def)
		}
		if v := value(exec("SELECT count(*) FROM temp.sqlite_master")); v != int64(0) {
			t.Fatalf("temp table leaked to the next request: %v objects", v)
		}
	}
}

func TestAbandonedTransactionBlocksNoReader(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	host := "demo.localhost"
	f.send(t, host, nil, nil, exec("CREATE TABLE t(x)"), closeReq())
	r := f.send(t, host, nil, nil, exec("BEGIN IMMEDIATE"), exec("INSERT INTO t VALUES (1)"))
	if r.Baton == nil {
		t.Fatalf("BEGIN = %+v", r)
	}
	// the client vanishes with its transaction open
	start := time.Now()
	if n := f.count(t, host); n != 0 {
		t.Fatalf("reader saw %d rows of an uncommitted transaction", n)
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("reader waited %s behind an abandoned transaction", took)
	}
}

func TestNotFoundCode(t *testing.T) {
	f := newFixture(t, DefaultConfig())
	for _, host := range []string{"nosuch.localhost", "nobranch--demo.localhost"} {
		r := f.send(t, host, nil, nil, exec("SELECT 1"), closeReq())
		if r.Status != http.StatusNotFound || r.Code != "NAMESPACE_NOT_FOUND" {
			t.Fatalf("%s: %d %q %q, want 404 NAMESPACE_NOT_FOUND", host, r.Status, r.Code, r.Message)
		}
	}
}

func TestErrorCodes(t *testing.T) {
	for err, want := range map[error]string{
		sqlite3.CANTOPEN:                        "SQLITE_CANTOPEN",
		sqlite3.READONLY_DBMOVED:                "SQLITE_READONLY",
		fmt.Errorf("wrapped: %w", sqlite3.BUSY): "SQLITE_BUSY",
	} {
		if got := errorOf(err).Code; got != want {
			t.Errorf("errorOf(%v).Code = %q, want %q", err, got, want)
		}
	}
}

func TestHranaMetrics(t *testing.T) {
	f := newAuthFixture(t, DefaultConfig(), "admin")
	host := "demo.localhost"
	token, err := f.cp.RotateToken("demo")
	if err != nil {
		t.Fatal(err)
	}
	auth := map[string]string{"Authorization": "Bearer " + token}
	ok := requests.WithLabelValues("demo", "main", "200")
	denied := requests.WithLabelValues("demo", "main", "401")
	unknownReqs := requests.WithLabelValues("(unknown)", "(unknown)", "401")
	errs := stmtErrors.WithLabelValues("demo", "SQLITE_ERROR")
	before := []float64{testutil.ToFloat64(ok), testutil.ToFloat64(denied), testutil.ToFloat64(unknownReqs), testutil.ToFloat64(errs)}
	latency := metrics.SampleCount(requestSeconds.WithLabelValues("demo"))

	f.send(t, host, nil, auth, exec("SELECT 1"), exec("SELEC oops"), closeReq())
	f.send(t, host, nil, nil, exec("SELECT 1"), closeReq())
	f.send(t, "random1234.localhost", nil, auth, exec("SELECT 1"), closeReq())

	after := []float64{testutil.ToFloat64(ok), testutil.ToFloat64(denied), testutil.ToFloat64(unknownReqs), testutil.ToFloat64(errs)}
	for i, name := range []string{"200", "401", "unknown db 401", "SQLITE_ERROR"} {
		if after[i]-before[i] != 1 {
			t.Errorf("%s went up by %v, want 1", name, after[i]-before[i])
		}
	}
	if n := metrics.SampleCount(requestSeconds.WithLabelValues("demo")) - latency; n != 2 {
		t.Errorf("latency samples for demo: %d, want 2", n)
	}
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(requests)
	families, _ := reg.Gather()
	for _, fam := range families {
		for _, m := range fam.GetMetric() {
			for _, l := range m.GetLabel() {
				if strings.Contains(l.GetValue(), "random1234") {
					t.Fatalf("an unknown hostname became a label: %v", l)
				}
			}
		}
	}

	idle := f.send(t, host, nil, auth, exec("SELECT 1"))
	if idle.Baton == nil || f.server.Streams() != 1 || f.server.OpenTransactions() != 0 {
		t.Fatalf("idle stream: streams %d, open transactions %d, want 1 and 0", f.server.Streams(), f.server.OpenTransactions())
	}
	r := f.send(t, host, nil, auth, exec("BEGIN"), exec("SELECT 1"))
	if f.server.OpenTransactions() != 1 || r.Baton == nil {
		t.Fatalf("open transactions = %d, want 1", f.server.OpenTransactions())
	}
	f.send(t, host, idle.Baton, auth, closeReq())
	f.send(t, host, r.Baton, auth, exec("COMMIT"), closeReq())
	if f.server.OpenTransactions() != 0 {
		t.Fatalf("open transactions after COMMIT = %d", f.server.OpenTransactions())
	}
	if len(f.server.Collectors()) != 2 {
		t.Fatal("want streams and tx gauges")
	}
}

func TestNoMetricsOnPublicPort(t *testing.T) {
	f := newAuthFixture(t, DefaultConfig(), "admin")
	for _, host := range []string{"", "demo.localhost"} {
		req, _ := http.NewRequest(http.MethodGet, f.url+"/metrics", nil)
		if host != "" {
			req.Host = host
		}
		req.Header.Set("Authorization", "Bearer admin")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body := make([]byte, 4096)
		n, _ := resp.Body.Read(body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK || strings.Contains(string(body[:n]), "naon_") {
			t.Fatalf("host %q: /metrics served on the public port (%d)", host, resp.StatusCode)
		}
	}
}
