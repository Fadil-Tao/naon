package controlplane

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/compute/proposer"
	"github.com/Fadil-Tao/naon/internal/controlplane/cptest"
	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/client"
	skhttp "github.com/Fadil-Tao/naon/internal/safekeeper/httpapi"
	"github.com/Fadil-Tao/naon/internal/walrecord"
)

type cluster struct {
	*cptest.Cluster
	cfg Config
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	c := &cluster{Cluster: cptest.New(t), cfg: Config{SegmentSize: DefaultSegmentSize}}
	c.cfg.Pageserver = Service{Addr: c.Pageserver.Addr, HTTP: c.Pageserver.HTTP}
	for _, sk := range c.Safekeepers {
		c.cfg.Safekeepers = append(c.cfg.Safekeepers, Service{Addr: sk.Addr, HTTP: sk.HTTP})
	}
	return c
}

func (c *cluster) controlPlane(t *testing.T) *ControlPlane {
	t.Helper()
	cp, err := Open(t.TempDir(), c.cfg)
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
	if _, _, err := cp.CreateDatabase(ctx, "shop"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cp.CreateDatabase(ctx, "shop"); !errors.Is(err, ErrExists) {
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
	if got := slices.Collect(maps.Keys(cp.Databases())); !slices.Equal(got, []string{"shop"}) {
		t.Fatalf("databases = %v", got)
	}
}

func TestCreateResumesAfterFailure(t *testing.T) {
	c := newCluster(t)
	cp := c.controlPlane(t)
	ctx := context.Background()
	c.Safekeepers[1].Down.Store(true)
	if _, _, err := cp.CreateDatabase(ctx, "shop"); !errors.Is(err, ErrService) {
		t.Fatalf("create with a safekeeper down: %v, want ErrService", err)
	}
	saved := cp.Databases()["shop"]

	reloaded, err := Open(cp.dir, cp.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.Databases()["shop"].Tenant != saved.Tenant {
		t.Fatal("ids were not saved before the failing calls")
	}
	c.Safekeepers[1].Down.Store(false)
	d, _, err := reloaded.CreateDatabase(ctx, "shop")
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
	if _, _, err := cp.CreateDatabase(ctx, "shop"); err != nil {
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
	reloaded, err := Open(cp.dir, cp.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if got := reloaded.Databases()["shop"].Branches["child"]; got.Parent != "empty" || got.Lsn != StartLsn.String() {
		t.Fatalf("saved child branch = %+v", got)
	}
	e := writer(t, cp, "shop", "empty")
	if got := ints(t, e, "SELECT count(*) FROM sqlite_schema"); !slices.Equal(got, []int{0}) {
		t.Fatalf("branch at start sees %v tables, want 0", got)
	}
}

func TestWriterFencing(t *testing.T) {
	cp := newCluster(t).controlPlane(t)
	if _, _, err := cp.CreateDatabase(context.Background(), "shop"); err != nil {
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
	if _, _, err := cp.CreateDatabase(ctx, "shop"); err != nil {
		t.Fatal(err)
	}
	c.Safekeepers[0].Stop()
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
	cp := &ControlPlane{cfg: cfg, http: http.DefaultClient}
	got, up := cp.commitLsn(context.Background(), ids.NewTenantID(), ids.NewTimelineID())
	if got != 0x400 || up != 3 {
		t.Fatalf("commitLsn = %s from %d, want 0/400 from 3", got, up)
	}
}

func TestStatusOfUnknownTimeline(t *testing.T) {
	cp := newCluster(t).controlPlane(t)
	cp.state.Databases["ghost"] = Database{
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
	if _, _, err := cp.CreateDatabase(context.Background(), "shop"); err != nil {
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
	good := Config{Pageserver: Service{Addr: "a", HTTP: "h"}, Safekeepers: []Service{{Addr: "a", HTTP: "h"}}}
	for name, cfg := range map[string]Config{
		"no pageserver":   {Safekeepers: good.Safekeepers},
		"pageserver addr": {Pageserver: Service{HTTP: "h"}, Safekeepers: good.Safekeepers},
		"no safekeepers":  {Pageserver: good.Pageserver},
		"safekeeper http": {Pageserver: good.Pageserver, Safekeepers: []Service{{Addr: "a"}}},
	} {
		if _, err := Open(dir, cfg); !errors.Is(err, ErrBadConfig) {
			t.Fatalf("%s: %v, want ErrBadConfig", name, err)
		}
	}
	cp, err := Open(dir, good)
	if err != nil {
		t.Fatal(err)
	}
	if cp.Config().SegmentSize != DefaultSegmentSize || len(cp.Databases()) != 0 {
		t.Fatalf("fresh control plane = %+v, %v", cp.Config(), cp.Databases())
	}
	if _, err := cp.OpenWriter("nope", "main"); !errors.Is(err, ErrNoDatabase) {
		t.Fatalf("writer on unknown db: %v", err)
	}
	if _, err := cp.Status(context.Background(), "nope"); !errors.Is(err, ErrNoDatabase) {
		t.Fatalf("status on unknown db: %v", err)
	}
	for _, name := range []string{"", "a/b", "a b", "../x", strings.Repeat("x", 31), "Shop", "a_b", "a--b", "-a", "a-", "a.b"} {
		if _, _, err := cp.CreateDatabase(context.Background(), name); !errors.Is(err, ErrBadName) {
			t.Fatalf("create %q: %v, want ErrBadName", name, err)
		}
		if _, err := cp.Branch(context.Background(), "shop", name, "main", 0); !errors.Is(err, ErrBadName) {
			t.Fatalf("branch %q: %v, want ErrBadName", name, err)
		}
	}
	for _, name := range []string{"a", "my-shop-2", strings.Repeat("x", 30)} {
		if err := validName(name); err != nil {
			t.Fatalf("valid name %q rejected: %v", name, err)
		}
	}

	path := filepath.Join(dir, StateFileName)
	two := "[databases.b]\ntenant = \"x\"\n[databases.a]\ntenant = \"y\"\n"
	if err := os.WriteFile(path, []byte(two), 0o644); err != nil {
		t.Fatal(err)
	}
	cp, err = Open(dir, good)
	if err != nil {
		t.Fatal(err)
	}
	if got := slices.Sorted(maps.Keys(cp.Databases())); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("names = %v, want [a b]", got)
	}
	for name, body := range map[string]string{
		"unknown key": "bogus = 1\n",
		"not toml":    "[databases\n",
	} {
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir, good); !errors.Is(err, ErrBadConfig) {
			t.Fatalf("%s: %v, want ErrBadConfig", name, err)
		}
	}
}

func TestComputesReopenBrokenWriter(t *testing.T) {
	cp := newCluster(t).controlPlane(t)
	if _, _, err := cp.CreateDatabase(context.Background(), "shop"); err != nil {
		t.Fatal(err)
	}
	computes := NewComputes(cp)
	t.Cleanup(func() { computes.Close() })
	first, err := computes.Writer("shop", "main")
	if err != nil {
		t.Fatal(err)
	}
	exec(t, first, "CREATE TABLE t(x)")
	if again, err := computes.Writer("shop", "main"); err != nil || again != first {
		t.Fatalf("second Writer = %p, %v; want the open session %p", again, err, first)
	}

	usurper := writer(t, cp, "shop", "main")
	exec(t, usurper, "INSERT INTO t VALUES (1)")
	usurper.Close()
	if _, err := first.DB.Exec("INSERT INTO t VALUES (2)"); err == nil {
		t.Fatal("fenced writer committed")
	}
	if first.Err() == nil {
		t.Fatal("fenced writer not marked broken")
	}

	second, err := computes.Writer("shop", "main")
	if err != nil || second == first {
		t.Fatalf("Writer after break = %p, %v; want a new session", second, err)
	}
	exec(t, second, "INSERT INTO t VALUES (3)")
	if got := ints(t, second, "SELECT x FROM t ORDER BY x"); !slices.Equal(got, []int{1, 3}) {
		t.Fatalf("rows = %v, want [1 3]", got)
	}
	if _, err := computes.Writer("shop", "dev"); !errors.Is(err, ErrNoBranch) {
		t.Fatalf("unknown branch: %v", err)
	}
	if err := computes.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := computes.Writer("shop", "main"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Writer after Close: %v, want ErrClosed", err)
	}
}

func TestDeleteBranch(t *testing.T) {
	c := newCluster(t)
	cp := c.controlPlane(t)
	ctx := context.Background()
	if _, _, err := cp.CreateDatabase(ctx, "shop"); err != nil {
		t.Fatal(err)
	}
	s := writer(t, cp, "shop", "main")
	exec(t, s, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	s.Close()
	for _, b := range [][2]string{{"dev", "main"}, {"feature", "dev"}} {
		if _, err := cp.Branch(ctx, "shop", b[0], b[1], 0); err != nil {
			t.Fatal(err)
		}
	}
	noop := func() {}
	if err := cp.DeleteBranch(ctx, "shop", "main", noop); !errors.Is(err, ErrMainBranch) {
		t.Fatalf("delete main: %v, want ErrMainBranch", err)
	}
	if err := cp.DeleteBranch(ctx, "shop", "dev", noop); !errors.Is(err, ErrHasChildren) || !strings.Contains(err.Error(), "feature") {
		t.Fatalf("delete parent: %v, want ErrHasChildren naming feature", err)
	}
	if err := cp.DeleteBranch(ctx, "shop", "nope", noop); !errors.Is(err, ErrNoBranch) {
		t.Fatalf("delete unknown: %v, want ErrNoBranch", err)
	}

	computes := NewComputes(cp)
	t.Cleanup(func() { computes.Close() })
	fs, err := computes.Writer("shop", "feature")
	if err != nil {
		t.Fatal(err)
	}
	tenant, tl, _, _ := cp.state.resolve("shop", "feature")
	released := false
	if err := cp.DeleteBranch(ctx, "shop", "feature", func() { released = true; computes.Drop("shop", "feature") }); err != nil {
		t.Fatal(err)
	}
	if !released {
		t.Fatal("compute was not released")
	}
	if _, err := fs.DB.Exec("INSERT INTO t VALUES (2)"); err == nil {
		t.Fatal("dropped compute still writes")
	}
	if _, ok := cp.Databases()["shop"].Branches["feature"]; ok {
		t.Fatal("feature still in state")
	}
	if _, err := cp.timelineInfo(ctx, tenant, tl); !errors.Is(err, ErrService) {
		t.Fatalf("pageserver timeline after delete: %v, want a 404", err)
	}
	if _, up := cp.commitLsn(ctx, tenant, tl); up != 0 {
		t.Fatalf("%d safekeepers still have the timeline", up)
	}
	if err := cp.DeleteBranch(ctx, "shop", "dev", noop); err != nil {
		t.Fatalf("delete dev once childless: %v", err)
	}

	if _, err := cp.Branch(ctx, "shop", "tmp", "main", 0); err != nil {
		t.Fatal(err)
	}
	c.Safekeepers[1].Down.Store(true)
	if err := cp.DeleteBranch(ctx, "shop", "tmp", noop); !errors.Is(err, ErrService) {
		t.Fatalf("delete with a safekeeper down: %v, want ErrService", err)
	}
	reloaded, err := Open(cp.dir, cp.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !reloaded.Databases()["shop"].Branches["tmp"].Deleting {
		t.Fatal("half-deleted branch not marked deleting on disk")
	}
	if _, err := reloaded.OpenWriter("shop", "tmp"); !errors.Is(err, ErrNoBranch) {
		t.Fatalf("writer on a deleting branch: %v, want ErrNoBranch", err)
	}
	if _, err := reloaded.Branch(ctx, "shop", "tmp", "main", 0); !errors.Is(err, ErrExists) {
		t.Fatalf("recreate a deleting branch: %v, want ErrExists", err)
	}
	if _, err := reloaded.Branch(ctx, "shop", "child", "tmp", 0); !errors.Is(err, ErrNoBranch) {
		t.Fatalf("branch from a deleting branch: %v, want ErrNoBranch", err)
	}
	if sts, _ := reloaded.Status(ctx, "shop"); len(sts) != 2 || !sts[1].Deleting {
		t.Fatalf("status = %+v, want main and tmp (deleting)", sts)
	}
	c.Safekeepers[1].Down.Store(false)
	if err := reloaded.DeleteBranch(ctx, "shop", "tmp", noop); err != nil {
		t.Fatalf("resume delete: %v", err)
	}
	if got := slices.Collect(maps.Keys(reloaded.Databases()["shop"].Branches)); !slices.Equal(got, []string{"main"}) {
		t.Fatalf("branches = %v, want [main]", got)
	}
	main := writer(t, reloaded, "shop", "main")
	if got := ints(t, main, "SELECT x FROM t"); !slices.Equal(got, []int{1}) {
		t.Fatalf("main after deletes = %v, want [1]", got)
	}
}

func TestGCPassthrough(t *testing.T) {
	cp := newCluster(t).controlPlane(t)
	ctx := context.Background()
	if _, _, err := cp.CreateDatabase(ctx, "shop"); err != nil {
		t.Fatal(err)
	}
	zero := uint64(0)
	res, err := cp.GC(ctx, "shop", "main", &zero)
	if err != nil || res.Cutoff == "" || res.Removed == nil {
		t.Fatalf("gc = %+v, %v", res, err)
	}
	if _, err := cp.GC(ctx, "shop", "nope", nil); !errors.Is(err, ErrNoBranch) {
		t.Fatalf("gc unknown branch: %v, want ErrNoBranch", err)
	}
}

func TestDropDatabase(t *testing.T) {
	c := newCluster(t)
	cp := c.controlPlane(t)
	ctx := context.Background()
	for _, name := range []string{"shop", "other", "tmp"} {
		if _, _, err := cp.CreateDatabase(ctx, name); err != nil {
			t.Fatal(err)
		}
	}
	s := writer(t, cp, "shop", "main")
	exec(t, s, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	s.Close()
	if _, err := cp.Branch(ctx, "shop", "dev", "main", 0); err != nil {
		t.Fatal(err)
	}
	if err := cp.DropDatabase(ctx, "nope", func(string) {}); !errors.Is(err, ErrNoDatabase) {
		t.Fatalf("drop unknown: %v, want ErrNoDatabase", err)
	}

	computes := NewComputes(cp)
	t.Cleanup(func() { computes.Close() })
	open := map[string]*Session{}
	for _, b := range []string{"main", "dev"} {
		w, err := computes.Writer("shop", b)
		if err != nil {
			t.Fatal(err)
		}
		open[b] = w
	}
	tenant, mainTl, _, _ := cp.state.resolve("shop", "main")
	_, devTl, _, _ := cp.state.resolve("shop", "dev")
	var released []string
	release := func(b string) { released = append(released, b); computes.Drop("shop", b) }
	if err := cp.DropDatabase(ctx, "shop", release); err != nil {
		t.Fatal(err)
	}
	if slices.Sort(released); !slices.Equal(released, []string{"dev", "main"}) {
		t.Fatalf("released = %v, want [dev main]", released)
	}
	for b, w := range open {
		if _, err := w.DB.Exec("INSERT INTO t VALUES (2)"); err == nil {
			t.Fatalf("dropped %s compute still writes", b)
		}
	}
	if _, ok := cp.Databases()["shop"]; ok {
		t.Fatal("shop still in state")
	}
	for _, tl := range []ids.TimelineID{mainTl, devTl} {
		if _, err := cp.timelineInfo(ctx, tenant, tl); !errors.Is(err, ErrService) {
			t.Fatalf("pageserver timeline %s after drop: %v, want a 404", tl, err)
		}
		if _, up := cp.commitLsn(ctx, tenant, tl); up != 0 {
			t.Fatalf("%d safekeepers still have %s", up, tl)
		}
	}
	other := writer(t, cp, "other", "main")
	exec(t, other, "CREATE TABLE u(x)")
	other.Close()

	c.Safekeepers[1].Down.Store(true)
	if err := cp.DropDatabase(ctx, "tmp", func(string) {}); !errors.Is(err, ErrService) {
		t.Fatalf("drop with a safekeeper down: %v, want ErrService", err)
	}
	reloaded, err := Open(cp.dir, cp.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !reloaded.Databases()["tmp"].Deleting {
		t.Fatal("half-dropped database not marked deleting on disk")
	}
	if _, err := reloaded.OpenWriter("tmp", "main"); !errors.Is(err, ErrNoDatabase) {
		t.Fatalf("writer on a dropping database: %v, want ErrNoDatabase", err)
	}
	if _, _, err := reloaded.CreateDatabase(ctx, "tmp"); !errors.Is(err, ErrDropping) {
		t.Fatalf("create a dropping database: %v, want ErrDropping", err)
	}
	if _, err := reloaded.Branch(ctx, "tmp", "dev", "main", 0); !errors.Is(err, ErrNoDatabase) {
		t.Fatalf("branch in a dropping database: %v, want ErrNoDatabase", err)
	}
	if err := reloaded.DeleteBranch(ctx, "tmp", "main", func() {}); !errors.Is(err, ErrDropping) {
		t.Fatalf("delete branch in a dropping database: %v, want ErrDropping", err)
	}
	if _, err := reloaded.RotateToken("tmp"); !errors.Is(err, ErrDropping) {
		t.Fatalf("rotate token of a dropping database: %v, want ErrDropping", err)
	}
	c.Safekeepers[1].Down.Store(false)
	if err := reloaded.DropDatabase(ctx, "tmp", func(string) {}); err != nil {
		t.Fatalf("resume drop: %v", err)
	}
	if got := slices.Sorted(maps.Keys(reloaded.Databases())); !slices.Equal(got, []string{"other"}) {
		t.Fatalf("databases = %v, want [other]", got)
	}

	if _, _, err := reloaded.CreateDatabase(ctx, "shop"); err != nil {
		t.Fatalf("recreate after drop: %v", err)
	}
	fresh := writer(t, reloaded, "shop", "main")
	if got := ints(t, fresh, "SELECT count(*) FROM sqlite_master WHERE name = 't'"); !slices.Equal(got, []int{0}) {
		t.Fatalf("recreated shop sees old table: %v", got)
	}
}

func TestNewWriterDropsUnfinishedTransaction(t *testing.T) {
	cp := newCluster(t).controlPlane(t)
	if _, _, err := cp.CreateDatabase(context.Background(), "shop"); err != nil {
		t.Fatal(err)
	}
	w := writer(t, cp, "shop", "main")
	exec(t, w, "CREATE TABLE t(x)", "INSERT INTO t VALUES (1)")
	w.Close()

	// A writer that dies after two parts of a big transaction, before its Commit.
	tenant, tl, err := cp.lookup("shop", "main")
	if err != nil {
		t.Fatal(err)
	}
	var sks []proposer.Safekeeper
	for _, sk := range cp.cfg.Safekeepers {
		cl := client.New(sk.Addr, safekeeperTimeout)
		defer cl.Close()
		sks = append(sks, cl)
	}
	dead := proposer.New(tenant, tl, sks)
	if err := dead.Elect(); err != nil {
		t.Fatal(err)
	}
	garbage := walrecord.TxnPart{Images: []walrecord.PageImage{{Page: 1, Data: make([]byte, 8192)}, {Page: 2, Data: make([]byte, 8192)}}}
	orphan, err := walrecord.Append(nil, garbage)
	if err != nil {
		t.Fatal(err)
	}
	if orphan, err = walrecord.Append(orphan, garbage); err != nil {
		t.Fatal(err)
	}
	if _, err := dead.Write(orphan); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	s := writer(t, cp, "shop", "main")
	if took := time.Since(start); took > 10*time.Second {
		t.Fatalf("opening after the dead writer took %s", took)
	}
	exec(t, s, "INSERT INTO t VALUES (2)")
	if got := ints(t, s, "SELECT x FROM t ORDER BY x"); !slices.Equal(got, []int{1, 2}) {
		t.Fatalf("rows = %v, want [1 2]", got)
	}
	r := reader(t, cp, "shop", "main", s.Lsn())
	if got := ints(t, r, "SELECT x FROM t ORDER BY x"); !slices.Equal(got, []int{1, 2}) {
		t.Fatalf("rows read back from the pageserver = %v, want [1 2]", got)
	}
	var check string
	if err := r.DB.QueryRow("PRAGMA integrity_check").Scan(&check); err != nil || check != "ok" {
		t.Fatalf("integrity_check = %q, %v", check, err)
	}
}

func TestBranchByTime(t *testing.T) {
	cp := newCluster(t).controlPlane(t)
	ctx := context.Background()
	before := time.Now()
	if _, _, err := cp.CreateDatabase(ctx, "shop"); err != nil {
		t.Fatal(err)
	}
	w := writer(t, cp, "shop", "main")
	exec(t, w, "CREATE TABLE t(x)")
	created := time.Now()
	time.Sleep(20 * time.Millisecond)
	exec(t, w, "INSERT INTO t VALUES (1), (2), (3)")
	good := time.Now()
	time.Sleep(20 * time.Millisecond)
	exec(t, w, "DELETE FROM t", "INSERT INTO t VALUES (9)")

	at, when, err := cp.LsnAt(ctx, "shop", "main", good)
	if err != nil {
		t.Fatal(err)
	}
	if when.After(good) || at >= w.Lsn() {
		t.Fatalf("LsnAt(%s) = %s at %s; want a commit at or before it, before %s", good.Format(time.StampMicro), at, when.Format(time.StampMicro), w.Lsn())
	}
	if got := ints(t, reader(t, cp, "shop", "main", at), "SELECT x FROM t ORDER BY x"); !slices.Equal(got, []int{1, 2, 3}) {
		t.Fatalf("rows at %s = %v, want [1 2 3]", at, got)
	}
	if _, err := cp.Branch(ctx, "shop", "recovery", "main", at); err != nil {
		t.Fatal(err)
	}
	if got := ints(t, writer(t, cp, "shop", "recovery"), "SELECT x FROM t ORDER BY x"); !slices.Equal(got, []int{1, 2, 3}) {
		t.Fatalf("recovery branch rows = %v, want [1 2 3]", got)
	}
	// A branch's history starts at its branch point: older times belong to
	// the parent, which only keeps that one point for the branch.
	if _, _, err := cp.LsnAt(ctx, "shop", "recovery", created); !errors.Is(err, ErrNoHistory) {
		t.Fatalf("LsnAt(recovery, before its branch point) = %v, want ErrNoHistory", err)
	}
	if p, _, err := cp.LsnAt(ctx, "shop", "recovery", good); err != nil || p != at {
		t.Fatalf("LsnAt(recovery, its branch point) = %s, %v; want %s", p, err, at)
	}
	if latest, _, err := cp.LsnAt(ctx, "shop", "main", time.Now().Add(time.Hour)); err != nil || latest != w.Lsn() {
		t.Fatalf("LsnAt(future) = %s, %v; want the latest commit %s", latest, err, w.Lsn())
	}
	if _, _, err := cp.LsnAt(ctx, "shop", "main", before.Add(-time.Minute)); !errors.Is(err, ErrNoHistory) {
		t.Fatalf("LsnAt(before the database) = %v, want ErrNoHistory", err)
	}
	if _, _, err := cp.LsnAt(ctx, "shop", "nope", good); !errors.Is(err, ErrNoBranch) {
		t.Fatalf("LsnAt(unknown branch) = %v, want ErrNoBranch", err)
	}

	sts, err := cp.Status(ctx, "shop")
	if err != nil {
		t.Fatal(err)
	}
	for _, st := range sts {
		if st.Name == "main" && (st.OldestCommitTime == "" || st.LastCommitTime == "" || st.LastCommitTime < st.OldestCommitTime) {
			t.Fatalf("main status times: oldest %q last %q", st.OldestCommitTime, st.LastCommitTime)
		}
	}
}

func TestReservedDatabaseNames(t *testing.T) {
	cp := newCluster(t).controlPlane(t)
	ctx := context.Background()
	for _, name := range []string{"www", "mail", "api", "admin"} {
		if _, _, err := cp.CreateDatabase(ctx, name); !errors.Is(err, ErrBadName) || !strings.Contains(err.Error(), "reserved") {
			t.Fatalf("create %s: %v, want reserved", name, err)
		}
	}
	if _, _, err := cp.CreateDatabase(ctx, "shop"); err != nil {
		t.Fatal(err)
	}
	if _, err := cp.Branch(ctx, "shop", "www", "main", 0); err != nil {
		t.Fatalf("branch named www: %v, want allowed (branch hostnames are www--shop.<domain>)", err)
	}
}
