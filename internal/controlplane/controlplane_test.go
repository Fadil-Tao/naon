package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	pshttp "github.com/Fadil-Tao/naon/internal/pageserver/httpapi"
	"github.com/Fadil-Tao/naon/internal/pageserver/pageservice"
	"github.com/Fadil-Tao/naon/internal/pageserver/tenantmanager"
	"github.com/Fadil-Tao/naon/internal/pageserver/timeline"
	"github.com/Fadil-Tao/naon/internal/pageserver/waldecode"
	"github.com/Fadil-Tao/naon/internal/pageserver/walreceiver"
	"github.com/Fadil-Tao/naon/internal/pageserver/walredo"
	skhttp "github.com/Fadil-Tao/naon/internal/safekeeper/httpapi"
	"github.com/Fadil-Tao/naon/internal/safekeeper/server"
)

type safekeeperNode struct {
	srv  *server.Server
	api  *httptest.Server
	addr string
	down atomic.Bool
}

func (n *safekeeperNode) stop() {
	n.api.Close()
	n.srv.Close()
}

type cluster struct {
	cfg Config
	sks []*safekeeperNode
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	c := &cluster{cfg: Config{SegmentSize: DefaultSegmentSize}}
	var receivers []walreceiver.Safekeeper
	for range 3 {
		n := &safekeeperNode{srv: server.New(t.TempDir(), 50*time.Millisecond)}
		ln := listen(t)
		n.addr = ln.Addr().String()
		go n.srv.Serve(ln)
		handler := skhttp.Handler(n.srv)
		n.api = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if n.down.Load() {
				http.Error(w, `{"msg":"down"}`, http.StatusServiceUnavailable)
				return
			}
			handler.ServeHTTP(w, r)
		}))
		t.Cleanup(n.stop)
		c.sks = append(c.sks, n)
		c.cfg.Safekeepers = append(c.cfg.Safekeepers, Service{Addr: n.addr, HTTP: n.api.URL})
		receivers = append(receivers, walreceiver.Safekeeper{Addr: n.addr, HTTP: n.api.URL})
	}

	rc := walreceiver.DefaultConfig(receivers)
	rc.Backoff = 20 * time.Millisecond
	manager, err := tenantmanager.Open(context.Background(), t.TempDir(), tenantmanager.Config{
		Timeline:     timeline.DefaultConfig(),
		Dependencies: timeline.Dependencies{Redo: walredo.Patch{}, KeySpace: waldecode.SQLiteKeySpace},
		Receiver:     rc,
	})
	if err != nil {
		t.Fatal(err)
	}
	pages := pageservice.New(func(tenant ids.TenantID, tl ids.TimelineID) (pageservice.Reader, bool) {
		found, ok := manager.Timeline(tenant, tl)
		if !ok {
			return nil, false
		}
		return found, true
	}, 30*time.Second)
	ln := listen(t)
	go pages.Serve(ln)
	api := httptest.NewServer(pshttp.Handler(manager))
	t.Cleanup(func() {
		pages.Close()
		manager.Shutdown(context.Background())
		api.Close()
	})
	c.cfg.Pageserver = Service{Addr: ln.Addr().String(), HTTP: api.URL}
	return c
}

func (c *cluster) controlPlane(t *testing.T) *ControlPlane {
	t.Helper()
	path := filepath.Join(t.TempDir(), "naon.toml")
	if err := Init(path, c.cfg); err != nil {
		t.Fatal(err)
	}
	cp, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	return cp
}

func exec(t *testing.T, s *Session, statements ...string) {
	t.Helper()
	for _, q := range statements {
		if _, err := s.DB.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

func ints(t *testing.T, s *Session, query string) []int {
	t.Helper()
	rows, err := s.DB.Query(query)
	if err != nil {
		t.Fatal(err)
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
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func writer(t *testing.T, cp *ControlPlane, db, branch string) *Session {
	t.Helper()
	s, err := cp.OpenWriter(db, branch)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func reader(t *testing.T, cp *ControlPlane, db, branch string, at lsn.Lsn) *Session {
	t.Helper()
	s, err := cp.OpenReader(db, branch, at)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestCreateWriteBranchTimeTravel(t *testing.T) {
	cp := newCluster(t).controlPlane(t)
	ctx := context.Background()
	if _, err := cp.CreateDatabase(ctx, "shop"); err != nil {
		t.Fatal(err)
	}
	if _, err := cp.CreateDatabase(ctx, "shop"); !errors.Is(err, ErrExists) {
		t.Fatalf("second create: %v, want ErrExists", err)
	}

	main := writer(t, cp, "shop", "main")
	exec(t, main, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1), (2)")
	written := main.Lsn()
	if written <= StartLsn || main.ReadOnly {
		t.Fatalf("writer at %s read-only=%v", written, main.ReadOnly)
	}
	main.Close()

	b, err := cp.Branch(ctx, "shop", "dev", "main", 0)
	if err != nil {
		t.Fatal(err)
	}
	if b.Lsn != written.String() || b.Parent != "main" {
		t.Fatalf("branch = %+v, want from main at %s", b, written)
	}
	dev := writer(t, cp, "shop", "dev")
	exec(t, dev, "INSERT INTO t VALUES (99)")
	if got := ints(t, dev, "SELECT x FROM t ORDER BY x"); !slices.Equal(got, []int{1, 2, 99}) {
		t.Fatalf("dev = %v, want [1 2 99]", got)
	}
	dev.Close()

	main = writer(t, cp, "shop", "main")
	if got := ints(t, main, "SELECT x FROM t ORDER BY x"); !slices.Equal(got, []int{1, 2}) {
		t.Fatalf("main = %v, want [1 2]", got)
	}
	exec(t, main, "INSERT INTO t VALUES (3)")
	main.Close()

	past := reader(t, cp, "shop", "main", written)
	if got := ints(t, past, "SELECT x FROM t ORDER BY x"); !slices.Equal(got, []int{1, 2}) || !past.ReadOnly || past.Lsn() != written {
		t.Fatalf("main at %s = %v", written, got)
	}
	if _, err := past.DB.Exec("INSERT INTO t VALUES (4)"); err == nil {
		t.Fatal("write through a reader succeeded")
	}
	empty := reader(t, cp, "shop", "main", StartLsn)
	if got := ints(t, empty, "SELECT count(*) FROM sqlite_schema"); !slices.Equal(got, []int{0}) {
		t.Fatalf("schema at start = %v, want [0]", got)
	}

	sts, err := cp.Status(ctx, "shop")
	if err != nil {
		t.Fatal(err)
	}
	if len(sts) != 2 || sts[0].Name != "dev" || sts[0].Parent != "main" || sts[1].Name != "main" {
		t.Fatalf("status = %+v", sts)
	}
	for _, st := range sts {
		if st.Err != nil || st.SafekeepersUp != 3 || st.CommitLsn == "" || st.LastRecordLsn == "" {
			t.Fatalf("status %s = %+v", st.Name, st)
		}
	}
	if got := cp.Config().DatabaseNames(); !slices.Equal(got, []string{"shop"}) {
		t.Fatalf("databases = %v", got)
	}
}

func TestCreateResumesAfterFailure(t *testing.T) {
	c := newCluster(t)
	cp := c.controlPlane(t)
	ctx := context.Background()
	c.sks[1].down.Store(true)
	if _, err := cp.CreateDatabase(ctx, "shop"); !errors.Is(err, ErrService) {
		t.Fatalf("create with a safekeeper down: %v, want ErrService", err)
	}
	saved := cp.Config().Databases["shop"]

	reloaded, err := Load(cp.path)
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.Config().Databases["shop"].Tenant != saved.Tenant {
		t.Fatal("ids were not saved before the failing calls")
	}
	c.sks[1].down.Store(false)
	d, err := reloaded.CreateDatabase(ctx, "shop")
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if d.Tenant != saved.Tenant || d.Branches["main"].Timeline != saved.Branches["main"].Timeline {
		t.Fatal("resume made new ids")
	}
	s := writer(t, reloaded, "shop", "main")
	exec(t, s, "CREATE TABLE t(x)")
}

func TestBranchRules(t *testing.T) {
	cp := newCluster(t).controlPlane(t)
	ctx := context.Background()
	if _, err := cp.CreateDatabase(ctx, "shop"); err != nil {
		t.Fatal(err)
	}
	s := writer(t, cp, "shop", "main")
	exec(t, s, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	s.Close()

	cases := []struct {
		name               string
		db, branch, parent string
		at                 lsn.Lsn
		want               error
	}{
		{"unknown database", "nope", "dev", "main", 0, ErrNoDatabase},
		{"unknown parent", "shop", "dev", "nope", 0, ErrNoBranch},
		{"unaligned", "shop", "dev", "main", StartLsn + 3, ErrUnaligned},
		{"main again", "shop", "main", "main", 0, ErrExists},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := cp.Branch(ctx, c.db, c.branch, c.parent, c.at); !errors.Is(err, c.want) {
				t.Fatalf("Branch: %v, want %v", err, c.want)
			}
		})
	}

	b, err := cp.Branch(ctx, "shop", "empty", "main", StartLsn)
	if err != nil || b.Lsn != StartLsn.String() {
		t.Fatalf("branch at start = %+v, %v", b, err)
	}
	if _, err := cp.Branch(ctx, "shop", "empty", "main", 0); !errors.Is(err, ErrExists) {
		t.Fatalf("same branch again: %v, want ErrExists", err)
	}
	if _, err := cp.Branch(ctx, "shop", "child", "empty", 0); err != nil {
		t.Fatalf("branch of a branch: %v", err)
	}
	if _, err := cp.Branch(ctx, "shop", "empty", "child", 0); !errors.Is(err, ErrExists) || !strings.Contains(err.Error(), `comes from "main"`) {
		t.Fatalf("existing branch, other parent: %v, want ErrExists naming main", err)
	}
	reloaded, err := Load(cp.path)
	if err != nil {
		t.Fatal(err)
	}
	if got := reloaded.Config().Databases["shop"].Branches["child"]; got.Parent != "empty" || got.Lsn != StartLsn.String() {
		t.Fatalf("saved child branch = %+v", got)
	}
	e := writer(t, cp, "shop", "empty")
	if got := ints(t, e, "SELECT count(*) FROM sqlite_schema"); !slices.Equal(got, []int{0}) {
		t.Fatalf("branch at start sees %v tables, want 0", got)
	}
}

func TestWriterFencing(t *testing.T) {
	cp := newCluster(t).controlPlane(t)
	if _, err := cp.CreateDatabase(context.Background(), "shop"); err != nil {
		t.Fatal(err)
	}
	first := writer(t, cp, "shop", "main")
	exec(t, first, "CREATE TABLE t(x)")
	second := writer(t, cp, "shop", "main")
	if _, err := first.DB.Exec("INSERT INTO t VALUES (1)"); err == nil {
		t.Fatal("old writer committed after a new writer was elected")
	}
	exec(t, second, "INSERT INTO t VALUES (2)")
	if got := ints(t, second, "SELECT x FROM t"); !slices.Equal(got, []int{2}) {
		t.Fatalf("rows = %v, want [2]", got)
	}
}

func TestOneSafekeeperDown(t *testing.T) {
	c := newCluster(t)
	cp := c.controlPlane(t)
	ctx := context.Background()
	if _, err := cp.CreateDatabase(ctx, "shop"); err != nil {
		t.Fatal(err)
	}
	c.sks[0].stop()
	s := writer(t, cp, "shop", "main")
	exec(t, s, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	sts, err := cp.Status(ctx, "shop")
	if err != nil {
		t.Fatal(err)
	}
	if sts[0].SafekeepersUp != 2 || sts[0].CommitLsn != s.Lsn().String() {
		t.Fatalf("status = %+v, want 2 safekeepers at %s", sts[0], s.Lsn())
	}
}

func TestCommitLsnTakesMax(t *testing.T) {
	var cfg Config
	cfg.Pageserver = Service{Addr: "x", HTTP: "http://x"}
	for _, commit := range []string{"0/200", "0/400", "garbage", "0/300"} {
		api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(skhttp.TimelineStatus{CommitLsn: commit})
		}))
		t.Cleanup(api.Close)
		cfg.Safekeepers = append(cfg.Safekeepers, Service{Addr: "x", HTTP: api.URL})
	}
	cp := &ControlPlane{cfg: &cfg, http: http.DefaultClient}
	got, up := cp.commitLsn(context.Background(), ids.NewTenantID(), ids.NewTimelineID())
	if got != 0x400 || up != 3 {
		t.Fatalf("commitLsn = %s from %d, want 0/400 from 3", got, up)
	}
}

func TestStatusOfUnknownTimeline(t *testing.T) {
	cp := newCluster(t).controlPlane(t)
	cp.cfg.Databases["ghost"] = Database{
		Tenant:   ids.NewTenantID().String(),
		Branches: map[string]Branch{DefaultBranch: {Timeline: ids.NewTimelineID().String(), Lsn: StartLsn.String()}},
	}
	sts, err := cp.Status(context.Background(), "ghost")
	if err != nil {
		t.Fatal(err)
	}
	if len(sts) != 1 || !errors.Is(sts[0].Err, ErrService) || sts[0].LastRecordLsn != "" || sts[0].SafekeepersUp != 0 || sts[0].CommitLsn != "" {
		t.Fatalf("status = %+v, want pageserver error and no safekeepers", sts)
	}
}

func TestReaderUsesOneConnection(t *testing.T) {
	cp := newCluster(t).controlPlane(t)
	if _, err := cp.CreateDatabase(context.Background(), "shop"); err != nil {
		t.Fatal(err)
	}
	w := writer(t, cp, "shop", "main")
	exec(t, w, "CREATE TABLE t(x)", "INSERT INTO t SELECT value FROM generate_series(1, 50)")
	at := w.Lsn()
	r := reader(t, cp, "shop", "main", at)
	rows, err := r.DB.Query("SELECT x FROM t")
	if err != nil {
		t.Fatal(err)
	}
	if !rows.Next() {
		t.Fatal(rows.Err())
	}
	done := make(chan error, 1)
	go func() {
		var n int
		done <- r.DB.QueryRow("SELECT count(*) FROM t").Scan(&n)
	}()
	select {
	case err := <-done:
		t.Fatalf("second reader query ran on another connection: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	rows.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sub", "naon.toml")
	good := Config{Pageserver: Service{Addr: "a", HTTP: "h"}, Safekeepers: []Service{{Addr: "a", HTTP: "h"}}}
	if _, err := Load(path); !errors.Is(err, ErrNoConfig) {
		t.Fatalf("load missing: %v", err)
	}
	for name, cfg := range map[string]Config{
		"no pageserver":   {Safekeepers: good.Safekeepers},
		"pageserver addr": {Pageserver: Service{HTTP: "h"}, Safekeepers: good.Safekeepers},
		"no safekeepers":  {Pageserver: good.Pageserver},
		"safekeeper http": {Pageserver: good.Pageserver, Safekeepers: []Service{{Addr: "a"}}},
	} {
		if err := Init(path, cfg); !errors.Is(err, ErrBadConfig) {
			t.Fatalf("%s: %v, want ErrBadConfig", name, err)
		}
	}
	if err := Init(path, good); err != nil {
		t.Fatal(err)
	}
	if err := Init(path, good); !errors.Is(err, ErrConfigExists) {
		t.Fatalf("init twice: %v", err)
	}
	cp, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cp.Config().SegmentSize != DefaultSegmentSize {
		t.Fatalf("segment size = %d", cp.Config().SegmentSize)
	}
	if _, err := cp.OpenWriter("nope", "main"); !errors.Is(err, ErrNoDatabase) {
		t.Fatalf("writer on unknown db: %v", err)
	}
	if _, err := cp.Status(context.Background(), "nope"); !errors.Is(err, ErrNoDatabase) {
		t.Fatalf("status on unknown db: %v", err)
	}
	valid, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	two := string(valid) + "\n[databases.b]\ntenant = \"x\"\n[databases.a]\ntenant = \"y\"\n"
	if err := os.WriteFile(path, []byte(two), 0o644); err != nil {
		t.Fatal(err)
	}
	cp, err = Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := cp.Config().DatabaseNames(); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("names = %v, want sorted [a b]", got)
	}
	for name, body := range map[string]string{
		"unknown key":          string(valid) + "bogus = 1\n",
		"invalid after load":   "segment_size = 1\n",
		"pageserver http only": strings.Replace(string(valid), "[pageserver]\n  addr = \"a\"", "[pageserver]\n  addr = \"\"", 1),
	} {
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(path); !errors.Is(err, ErrBadConfig) {
			t.Fatalf("%s: %v, want ErrBadConfig", name, err)
		}
	}
}
