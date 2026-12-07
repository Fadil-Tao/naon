package httpapi

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/tenantmanager"
	"github.com/Fadil-Tao/naon/internal/pageserver/timeline"
	"github.com/Fadil-Tao/naon/internal/pageserver/waldecode"
	"github.com/Fadil-Tao/naon/internal/pageserver/walreceiver"
	"github.com/Fadil-Tao/naon/internal/pageserver/walredo"
	"github.com/Fadil-Tao/naon/internal/walrecord"
)

type fixture struct {
	srv     *httptest.Server
	manager *tenantmanager.Manager
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	m, err := tenantmanager.Open(context.Background(), t.TempDir(), tenantmanager.Config{
		Timeline:     timeline.DefaultConfig(),
		Dependencies: timeline.Dependencies{Redo: walredo.Patch{}},
		Receiver:     walreceiver.DefaultConfig(nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(Handler(m))
	t.Cleanup(func() {
		srv.Close()
		m.Shutdown(context.Background())
	})
	return &fixture{srv: srv, manager: m}
}

func (f *fixture) do(t *testing.T, method, path, body string, out any) int {
	t.Helper()
	req, err := http.NewRequest(method, f.srv.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("%s %s: content type %q", method, path, ct)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode >= 400 {
		var e struct {
			Msg string `json:"msg"`
		}
		if err := json.Unmarshal(data, &e); err != nil || e.Msg == "" {
			t.Fatalf("%s %s: %d with body %q, want {\"msg\": ...}", method, path, resp.StatusCode, data)
		}
	}
	if out != nil && resp.StatusCode < 400 {
		if err := json.Unmarshal(data, out); err != nil {
			t.Fatalf("%s %s: decode %q: %v", method, path, data, err)
		}
	}
	return resp.StatusCode
}

func timelineBody(id, start, ancestor, ancestorStart string) string {
	b, _ := json.Marshal(TimelineCreateRequest{NewTimelineID: id, StartLsn: start, AncestorTimelineID: ancestor, AncestorStartLsn: ancestorStart})
	return string(b)
}

func TestTenants(t *testing.T) {
	f := newFixture(t)
	var list []TenantInfo
	if code := f.do(t, "GET", "/v1/tenant", "", &list); code != 200 || list == nil || len(list) != 0 {
		t.Fatalf("empty list: %d %v", code, list)
	}

	b, a := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	for _, id := range []string{b, a} {
		var got TenantInfo
		if code := f.do(t, "POST", "/v1/tenant/"+id, "", &got); code != 201 || got.ID != id {
			t.Fatalf("create %s: %d %+v", id, code, got)
		}
	}
	if code := f.do(t, "POST", "/v1/tenant/"+a, "", nil); code != 409 {
		t.Fatalf("duplicate tenant: %d, want 409", code)
	}
	if code := f.do(t, "POST", "/v1/tenant/xyz", "", nil); code != 400 {
		t.Fatalf("bad tenant id: %d, want 400", code)
	}
	if code := f.do(t, "GET", "/v1/tenant", "", &list); code != 200 || len(list) != 2 || list[0].ID != a || list[1].ID != b {
		t.Fatalf("list: %d %v", code, list)
	}
}

func TestTimelines(t *testing.T) {
	f := newFixture(t)
	tid := ids.NewTenantID().String()
	root, branch := ids.NewTimelineID().String(), ids.NewTimelineID().String()
	if code := f.do(t, "POST", "/v1/tenant/"+tid, "", nil); code != 201 {
		t.Fatalf("create tenant: %d", code)
	}

	var got TimelineInfo
	if code := f.do(t, "POST", "/v1/tenant/"+tid+"/timeline", timelineBody(root, "0/100", "", ""), &got); code != 201 {
		t.Fatalf("create root: %d", code)
	}
	want := TimelineInfo{TenantID: tid, TimelineID: root, LastRecordLsn: "0/100", DiskConsistentLsn: "0/100", RemoteConsistentLsn: "0/0"}
	if got != want {
		t.Fatalf("root = %+v, want %+v", got, want)
	}

	got = TimelineInfo{}
	if code := f.do(t, "POST", "/v1/tenant/"+tid+"/timeline", timelineBody(branch, "", root, "0/100"), &got); code != 201 {
		t.Fatalf("create branch: %d", code)
	}
	want = TimelineInfo{TenantID: tid, TimelineID: branch, AncestorTimelineID: root, AncestorLsn: "0/100", LastRecordLsn: "0/100", DiskConsistentLsn: "0/100", RemoteConsistentLsn: "0/0"}
	if got != want {
		t.Fatalf("branch = %+v, want %+v", got, want)
	}

	got = TimelineInfo{}
	if code := f.do(t, "GET", "/v1/tenant/"+tid+"/timeline/"+branch, "", &got); code != 200 || got != want {
		t.Fatalf("get branch: %d %+v, want %+v", code, got, want)
	}
	if _, ok := f.manager.Timeline(mustTenant(t, tid), mustTimeline(t, branch)); !ok {
		t.Fatal("branch missing from manager")
	}
}

func TestCreateTimelineErrors(t *testing.T) {
	f := newFixture(t)
	tid := ids.NewTenantID().String()
	root := ids.NewTimelineID().String()
	fresh := func() string { return ids.NewTimelineID().String() }
	if code := f.do(t, "POST", "/v1/tenant/"+tid, "", nil); code != 201 {
		t.Fatalf("create tenant: %d", code)
	}
	if code := f.do(t, "POST", "/v1/tenant/"+tid+"/timeline", timelineBody(root, "0/100", "", ""), nil); code != 201 {
		t.Fatalf("create root: %d", code)
	}

	cases := []struct {
		name   string
		tenant string
		body   string
		want   int
	}{
		{"bad json", tid, "{", 400},
		{"bad tenant id", "xyz", timelineBody(fresh(), "0/100", "", ""), 400},
		{"bad timeline id", tid, timelineBody("xyz", "0/100", "", ""), 400},
		{"missing start lsn", tid, timelineBody(fresh(), "", "", ""), 400},
		{"bad start lsn", tid, timelineBody(fresh(), "zz", "", ""), 400},
		{"start and ancestor", tid, timelineBody(fresh(), "0/100", root, "0/100"), 400},
		{"ancestor lsn without ancestor", tid, timelineBody(fresh(), "0/100", "", "0/100"), 400},
		{"bad ancestor id", tid, timelineBody(fresh(), "", "xyz", "0/100"), 400},
		{"bad ancestor lsn", tid, timelineBody(fresh(), "", root, "zz"), 400},
		{"branch below start", tid, timelineBody(fresh(), "", root, "0/80"), 400},
		{"unknown tenant", ids.NewTenantID().String(), timelineBody(fresh(), "0/100", "", ""), 404},
		{"unknown ancestor", tid, timelineBody(fresh(), "", fresh(), "0/100"), 404},
		{"duplicate timeline", tid, timelineBody(root, "0/100", "", ""), 409},
		{"second root", tid, timelineBody(fresh(), "0/100", "", ""), 409},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if code := f.do(t, "POST", "/v1/tenant/"+c.tenant+"/timeline", c.body, nil); code != c.want {
				t.Fatalf("status %d, want %d", code, c.want)
			}
		})
	}
}

func TestGetTimelineErrors(t *testing.T) {
	f := newFixture(t)
	tid := ids.NewTenantID().String()
	if code := f.do(t, "POST", "/v1/tenant/"+tid, "", nil); code != 201 {
		t.Fatalf("create tenant: %d", code)
	}
	cases := []struct {
		name string
		path string
		want int
	}{
		{"bad tenant id", "/v1/tenant/xyz/timeline/" + ids.NewTimelineID().String(), 400},
		{"bad timeline id", "/v1/tenant/" + tid + "/timeline/xyz", 400},
		{"unknown tenant", "/v1/tenant/" + ids.NewTenantID().String() + "/timeline/" + ids.NewTimelineID().String(), 404},
		{"unknown timeline", "/v1/tenant/" + tid + "/timeline/" + ids.NewTimelineID().String(), 404},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if code := f.do(t, "GET", c.path, "", nil); code != c.want {
				t.Fatalf("status %d, want %d", code, c.want)
			}
		})
	}
}

func TestStopped(t *testing.T) {
	f := newFixture(t)
	tid := ids.NewTenantID().String()
	root := ids.NewTimelineID().String()
	if code := f.do(t, "POST", "/v1/tenant/"+tid, "", nil); code != 201 {
		t.Fatalf("create tenant: %d", code)
	}
	if code := f.do(t, "POST", "/v1/tenant/"+tid+"/timeline", timelineBody(root, "0/100", "", ""), nil); code != 201 {
		t.Fatalf("create root: %d", code)
	}
	if err := f.manager.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if code := f.do(t, "POST", "/v1/tenant/"+ids.NewTenantID().String(), "", nil); code != 503 {
		t.Fatalf("create tenant after shutdown: %d, want 503", code)
	}
	if code := f.do(t, "POST", "/v1/tenant/"+tid+"/timeline", timelineBody(ids.NewTimelineID().String(), "", root, "0/100"), nil); code != 503 {
		t.Fatalf("create timeline after shutdown: %d, want 503", code)
	}
	if code := f.do(t, "GET", "/v1/tenant/"+tid+"/timeline/"+root, "", nil); code != 503 {
		t.Fatalf("get timeline after shutdown: %d, want 503", code)
	}
}

func TestTenantStopped(t *testing.T) {
	f := newFixture(t)
	tid := ids.NewTenantID().String()
	if code := f.do(t, "POST", "/v1/tenant/"+tid, "", nil); code != 201 {
		t.Fatalf("create tenant: %d", code)
	}
	tn, err := f.manager.Tenant(mustTenant(t, tid))
	if err != nil {
		t.Fatal(err)
	}
	tn.Stop()
	if code := f.do(t, "POST", "/v1/tenant/"+tid+"/timeline", timelineBody(ids.NewTimelineID().String(), "0/100", "", ""), nil); code != 503 {
		t.Fatalf("create timeline on stopped tenant: %d, want 503", code)
	}
}

func mustTenant(t *testing.T, s string) ids.TenantID {
	t.Helper()
	id, err := ids.ParseTenantID(s)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func mustTimeline(t *testing.T, s string) ids.TimelineID {
	t.Helper()
	id, err := ids.ParseTimelineID(s)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestDeleteTenant(t *testing.T) {
	f := newFixture(t)
	tid := ids.NewTenantID().String()
	if code := f.do(t, "POST", "/v1/tenant/"+tid, "", nil); code != 201 {
		t.Fatalf("create tenant: %d", code)
	}
	if code := f.do(t, "POST", "/v1/tenant/"+tid+"/timeline", timelineBody(ids.NewTimelineID().String(), "0/100", "", ""), nil); code != 201 {
		t.Fatalf("create timeline: %d", code)
	}
	if code := f.do(t, "DELETE", "/v1/tenant/"+tid, "", nil); code != 200 {
		t.Fatalf("delete: %d, want 200", code)
	}
	var list []TenantInfo
	if code := f.do(t, "GET", "/v1/tenant", "", &list); code != 200 || len(list) != 0 {
		t.Fatalf("list after delete: %d %v", code, list)
	}
	if code := f.do(t, "DELETE", "/v1/tenant/"+tid, "", nil); code != 404 {
		t.Fatalf("second delete: %d, want 404", code)
	}
	if code := f.do(t, "DELETE", "/v1/tenant/xyz", "", nil); code != 400 {
		t.Fatalf("bad id: %d, want 400", code)
	}
	if code := f.do(t, "POST", "/v1/tenant/"+tid, "", nil); code != 201 {
		t.Fatalf("recreate after delete: %d", code)
	}
}

func TestLsnByTimestamp(t *testing.T) {
	f := newFixture(t)
	tid, root := ids.NewTenantID().String(), ids.NewTimelineID().String()
	if code := f.do(t, "POST", "/v1/tenant/"+tid, "", nil); code != 201 {
		t.Fatalf("create tenant: %d", code)
	}
	if code := f.do(t, "POST", "/v1/tenant/"+tid+"/timeline", timelineBody(root, "0/100", "", ""), nil); code != 201 {
		t.Fatalf("create timeline: %d", code)
	}
	tl, _ := f.manager.Timeline(mustTenant(t, tid), mustTimeline(t, root))
	t0 := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	d, err := waldecode.NewSQLite(tl.LastRecordLsn())
	if err != nil {
		t.Fatal(err)
	}
	var ends []lsn.Lsn
	for i := range 3 {
		var rec []byte
		rec, _ = walrecord.Append(rec, walrecord.TxnPart{Images: []walrecord.PageImage{{Page: 1, Data: []byte("x")}}})
		rec, _ = walrecord.Append(rec, walrecord.Commit{TxnID: uint64(i + 1), Timestamp: t0.Add(time.Duration(i) * time.Minute).UnixNano()})
		d.Feed(rec)
		b, ok, err := d.Next()
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
		if err := tl.PutBatch(b.Puts, b.EndLsn); err != nil {
			t.Fatal(err)
		}
		ends = append(ends, b.EndLsn)
	}
	path := "/v1/tenant/" + tid + "/timeline/" + root + "/lsn_by_timestamp?timestamp="

	var got LsnByTimestampResponse
	if code := f.do(t, "GET", path+"2026-12-07T10:01:30Z", "", &got); code != 200 || !got.Found || got.Lsn != ends[1].String() || got.CommitTime != "2026-12-07T10:01:00Z" {
		t.Fatalf("10:01:30 = %d %+v, want commit 2 at %s", code, got, ends[1])
	}
	got = LsnByTimestampResponse{}
	if code := f.do(t, "GET", path+"2026-12-07T09:00:00Z", "", &got); code != 200 || got.Found || !strings.Contains(got.Msg, "no commit") {
		t.Fatalf("09:00 = %d %+v, want not found", code, got)
	}
	if code := f.do(t, "GET", path+"yesterday", "", nil); code != 400 {
		t.Fatalf("bad timestamp: %d, want 400", code)
	}
	if code := f.do(t, "GET", "/v1/tenant/"+tid+"/timeline/"+ids.NewTimelineID().String()+"/lsn_by_timestamp?timestamp=2026-12-07T10:00:00Z", "", nil); code != 404 {
		t.Fatalf("unknown timeline: %d, want 404", code)
	}

	var info TimelineInfo
	if code := f.do(t, "GET", "/v1/tenant/"+tid+"/timeline/"+root, "", &info); code != 200 ||
		info.OldestCommitTime != "2026-12-07T10:00:00Z" || info.LastCommitTime != "2026-12-07T10:02:00Z" {
		t.Fatalf("timeline info = %d %+v", code, info)
	}
}
