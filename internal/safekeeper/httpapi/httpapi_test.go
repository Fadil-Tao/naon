package httpapi

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/client"
	"github.com/Fadil-Tao/naon/internal/safekeeper/protocol"
	"github.com/Fadil-Tao/naon/internal/safekeeper/server"
	"github.com/Fadil-Tao/naon/internal/walrecord"
)

type fixture struct {
	srv  *server.Server
	http *httptest.Server
	wal  string
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	srv := server.New(t.TempDir(), time.Hour)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(ln)
	hs := httptest.NewServer(Handler(srv))
	t.Cleanup(func() {
		hs.Close()
		srv.Close()
	})
	return &fixture{srv: srv, http: hs, wal: ln.Addr().String()}
}

func (f *fixture) do(t *testing.T, method, path, body string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(method, f.http.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content type %q", ct)
	}
	var out map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, out
}

func path(tenant ids.TenantID, tl ids.TimelineID) string {
	return "/v1/tenant/" + tenant.String() + "/timeline/" + tl.String()
}

const create = `{"start_lsn":"0/100","segment_size":65536}`

func TestCreateAndStatus(t *testing.T) {
	f := newFixture(t)
	tenant, tl := ids.NewTenantID(), ids.NewTimelineID()
	code, body := f.do(t, "POST", path(tenant, tl), create)
	want := map[string]any{
		"tenant_id":             tenant.String(),
		"timeline_id":           tl.String(),
		"term":                  float64(0),
		"flush_lsn":             "0/100",
		"commit_lsn":            "0/100",
		"remote_consistent_lsn": "0/100",
		"local_start_lsn":       "0/100",
		"timeline_start_lsn":    "0/100",
		"term_history":          []any{},
	}
	if code != http.StatusCreated || !reflect.DeepEqual(body, want) {
		t.Fatalf("create %d %v", code, body)
	}

	c := client.New(f.wal, 5*time.Second)
	defer c.Close()
	if _, err := c.Greeting(protocol.Greeting{Tenant: tenant, Timeline: tl}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Vote(protocol.VoteRequest{Term: 2}); err != nil {
		t.Fatal(err)
	}
	if err := c.Elected(protocol.ProposerElected{Term: 2, StartLsn: 0x100, TermHistory: protocol.TermHistory{{Term: 2, Lsn: 0x100}}}); err != nil {
		t.Fatal(err)
	}
	var data []byte
	for i := range 3 {
		var err error
		if data, err = walrecord.Append(data, walrecord.Commit{TxnID: uint64(i + 1)}); err != nil {
			t.Fatal(err)
		}
	}
	end := lsn.Lsn(0x100 + len(data))
	commit := lsn.Lsn(0x100 + len(data)/3)
	if _, err := c.Append(protocol.AppendRequest{Term: 2, BeginLsn: 0x100, CommitLsn: commit, Data: data}); err != nil {
		t.Fatal(err)
	}
	s, err := client.OpenStream(f.wal, 5*time.Second, tenant, tl, 0x100)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.SendFeedback(protocol.Feedback{RemoteConsistentLsn: 0x110}); err != nil {
		t.Fatal(err)
	}
	want["term"] = float64(2)
	want["flush_lsn"] = end.String()
	want["commit_lsn"] = commit.String()
	want["remote_consistent_lsn"] = "0/110"
	want["term_history"] = []any{map[string]any{"term": float64(2), "lsn": "0/100"}}
	deadline := time.Now().Add(5 * time.Second)
	for {
		code, body = f.do(t, "GET", path(tenant, tl), "")
		if code == http.StatusOK && reflect.DeepEqual(body, want) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("status %d %v\nwant %v", code, body, want)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestErrors(t *testing.T) {
	f := newFixture(t)
	tenant, tl := ids.NewTenantID(), ids.NewTimelineID()
	if code, _ := f.do(t, "POST", path(tenant, tl), create); code != http.StatusCreated {
		t.Fatalf("create %d", code)
	}
	cases := []struct {
		name, method, path, body string
		code                     int
	}{
		{"exists", "POST", path(tenant, tl), create, http.StatusConflict},
		{"bad json", "POST", path(tenant, ids.NewTimelineID()), `{`, http.StatusBadRequest},
		{"bad lsn", "POST", path(tenant, ids.NewTimelineID()), `{"start_lsn":"zz","segment_size":65536}`, http.StatusBadRequest},
		{"bad segment size", "POST", path(tenant, ids.NewTimelineID()), `{"start_lsn":"0/100","segment_size":1000}`, http.StatusBadRequest},
		{"bad tenant", "GET", "/v1/tenant/zz/timeline/" + tl.String(), "", http.StatusBadRequest},
		{"bad timeline", "GET", "/v1/tenant/" + tenant.String() + "/timeline/zz", "", http.StatusBadRequest},
		{"unknown", "GET", path(tenant, ids.NewTimelineID()), "", http.StatusNotFound},
	}
	for _, c := range cases {
		code, body := f.do(t, c.method, c.path, c.body)
		if code != c.code || body["msg"] == "" || body["msg"] == nil {
			t.Errorf("%s: %d %v, want %d with msg", c.name, code, body, c.code)
		}
	}
}

func TestClosedServer(t *testing.T) {
	f := newFixture(t)
	tenant, tl := ids.NewTenantID(), ids.NewTimelineID()
	f.srv.Close()
	if code, _ := f.do(t, "POST", path(tenant, tl), create); code != http.StatusServiceUnavailable {
		t.Fatalf("create after close: %d", code)
	}
	if code, _ := f.do(t, "GET", path(tenant, tl), ""); code != http.StatusServiceUnavailable {
		t.Fatalf("status after close: %d", code)
	}
}

func TestDelete(t *testing.T) {
	f := newFixture(t)
	tenant, tl := ids.NewTenantID(), ids.NewTimelineID()
	if code, body := f.do(t, "POST", path(tenant, tl), create); code != http.StatusCreated {
		t.Fatalf("create %d %v", code, body)
	}
	c := client.New(f.wal, 5*time.Second)
	defer c.Close()
	if _, err := c.Greeting(protocol.Greeting{Tenant: tenant, Timeline: tl}); err != nil {
		t.Fatal(err)
	}

	if code, body := f.do(t, "DELETE", path(tenant, tl), ""); code != http.StatusOK {
		t.Fatalf("delete %d %v", code, body)
	}
	if _, err := c.Vote(protocol.VoteRequest{Term: 2}); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("vote on a deleted timeline: %v", err)
	}
	if code, _ := f.do(t, "GET", path(tenant, tl), ""); code != http.StatusNotFound {
		t.Fatalf("status after delete = %d, want 404", code)
	}
	if code, _ := f.do(t, "DELETE", path(tenant, tl), ""); code != http.StatusNotFound {
		t.Fatalf("second delete = %d, want 404", code)
	}
	if code, body := f.do(t, "POST", path(tenant, tl), create); code != http.StatusCreated {
		t.Fatalf("recreate after delete %d %v", code, body)
	}

	other := ids.NewTimelineID()
	if code, _ := f.do(t, "POST", path(tenant, other), create); code != http.StatusCreated {
		t.Fatal("create other")
	}
	if code, _ := f.do(t, "DELETE", path(tenant, ids.NewTimelineID()), ""); code != http.StatusNotFound {
		t.Fatalf("delete never-created = %d, want 404", code)
	}
	if code, _ := f.do(t, "GET", path(tenant, other), ""); code != http.StatusOK {
		t.Fatal("unrelated timeline affected")
	}
}

func TestDeleteTenant(t *testing.T) {
	f := newFixture(t)
	tenant, a, b := ids.NewTenantID(), ids.NewTimelineID(), ids.NewTimelineID()
	other, otherTl := ids.NewTenantID(), ids.NewTimelineID()
	for _, p := range []string{path(tenant, a), path(tenant, b), path(other, otherTl)} {
		if code, body := f.do(t, "POST", p, create); code != http.StatusCreated {
			t.Fatalf("create %s: %d %v", p, code, body)
		}
	}
	c := client.New(f.wal, 5*time.Second)
	defer c.Close()
	if _, err := c.Greeting(protocol.Greeting{Tenant: tenant, Timeline: a}); err != nil {
		t.Fatal(err)
	}

	if code, body := f.do(t, "DELETE", "/v1/tenant/"+tenant.String(), ""); code != http.StatusOK {
		t.Fatalf("delete tenant %d %v", code, body)
	}
	if _, err := c.Vote(protocol.VoteRequest{Term: 2}); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("vote on a deleted tenant's timeline: %v", err)
	}
	for _, tl := range []ids.TimelineID{a, b} {
		if code, _ := f.do(t, "GET", path(tenant, tl), ""); code != http.StatusNotFound {
			t.Fatalf("status of %s after delete = %d, want 404", tl, code)
		}
	}
	if code, _ := f.do(t, "DELETE", "/v1/tenant/"+tenant.String(), ""); code != http.StatusNotFound {
		t.Fatalf("second delete = %d, want 404", code)
	}
	if code, _ := f.do(t, "DELETE", "/v1/tenant/xyz", ""); code != http.StatusBadRequest {
		t.Fatalf("bad id = %d, want 400", code)
	}
	if code, _ := f.do(t, "GET", path(other, otherTl), ""); code != http.StatusOK {
		t.Fatal("other tenant affected")
	}
	if code, body := f.do(t, "POST", path(tenant, a), create); code != http.StatusCreated {
		t.Fatalf("recreate after delete %d %v", code, body)
	}
}
