package tenantmanager

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/remote"
	"github.com/Fadil-Tao/naon/internal/pageserver/tenant"
	"github.com/Fadil-Tao/naon/internal/pageserver/timeline"
	"github.com/Fadil-Tao/naon/internal/pageserver/walreceiver"
	"github.com/Fadil-Tao/naon/internal/pageserver/walredo"
)

type fakeSafekeeper struct {
	srv  *httptest.Server
	mu   sync.Mutex
	hits map[string]int
}

func newFakeSafekeeper(t *testing.T) *fakeSafekeeper {
	f := &fakeSafekeeper{hits: make(map[string]int)}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.hits[r.URL.Path]++
		f.mu.Unlock()
		http.NotFound(w, r)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func statusPath(tenantID ids.TenantID, id ids.TimelineID) string {
	return fmt.Sprintf("/v1/tenant/%s/timeline/%s", tenantID, id)
}

func (f *fakeSafekeeper) count(tenantID ids.TenantID, id ids.TimelineID) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.hits[statusPath(tenantID, id)]
}

func (f *fakeSafekeeper) total() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.hits {
		n += c
	}
	return n
}

func (f *fakeSafekeeper) waitPolled(t *testing.T, tenantID ids.TenantID, id ids.TimelineID) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for f.count(tenantID, id) == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("no receiver polled %s", statusPath(tenantID, id))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (f *fakeSafekeeper) requireQuiet(t *testing.T) {
	t.Helper()
	before := f.total()
	time.Sleep(100 * time.Millisecond)
	if after := f.total(); after != before {
		t.Fatalf("receivers still running: %d status calls after stop", after-before)
	}
}

type memStorage struct {
	mu    sync.Mutex
	files map[string][]byte
}

func newMemStorage() *memStorage { return &memStorage{files: make(map[string][]byte)} }

func (s *memStorage) Upload(ctx context.Context, localPath, remotePath string) error {
	data, err := os.ReadFile(localPath)
	if err != nil {
		return err
	}
	return s.Put(ctx, remotePath, data)
}

func (s *memStorage) Download(ctx context.Context, remotePath, localPath string) error {
	data, err := s.Get(ctx, remotePath)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(localPath), 0o755); err != nil {
		return err
	}
	return os.WriteFile(localPath, data, 0o644)
}

func (s *memStorage) Put(_ context.Context, remotePath string, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.files[strings.Trim(remotePath, "/")] = slices.Clone(data)
	return nil
}

func (s *memStorage) Get(_ context.Context, remotePath string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.files[strings.Trim(remotePath, "/")]
	if !ok {
		return nil, fmt.Errorf("%w: %s", remote.ErrNotFound, remotePath)
	}
	return slices.Clone(data), nil
}

func (s *memStorage) Delete(_ context.Context, remotePath string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.files, strings.Trim(remotePath, "/"))
	return nil
}

func (s *memStorage) List(_ context.Context, remoteDir string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	prefix := strings.Trim(remoteDir, "/") + "/"
	var names []string
	for k := range s.files {
		rest, ok := strings.CutPrefix(k, prefix)
		if !ok {
			continue
		}
		name, _, _ := strings.Cut(rest, "/")
		if !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	return names, nil
}

func testConfig(sk *fakeSafekeeper, st remote.Storage) Config {
	rc := walreceiver.DefaultConfig([]walreceiver.Safekeeper{{Addr: "127.0.0.1:1", HTTP: sk.srv.URL}})
	rc.Backoff = 10 * time.Millisecond
	dependencies := timeline.Dependencies{Redo: walredo.Patch{}}
	if st != nil {
		dependencies.Remote = st
	}
	return Config{Timeline: timeline.DefaultConfig(), Dependencies: dependencies, Receiver: rc}
}

func open(t *testing.T, dir string, cfg Config) *Manager {
	t.Helper()
	m, err := Open(context.Background(), dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Shutdown(context.Background()) })
	return m
}

func mustTenantID(t *testing.T, s string) ids.TenantID {
	t.Helper()
	id, err := ids.ParseTenantID(s)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestOpenEmpty(t *testing.T) {
	dir := t.TempDir()
	m := open(t, dir, testConfig(newFakeSafekeeper(t), nil))
	if got := m.TenantIDs(); len(got) != 0 {
		t.Fatalf("tenants = %v, want none", got)
	}
	if fi, err := os.Stat(filepath.Join(dir, tenantsDir)); err != nil || !fi.IsDir() {
		t.Fatalf("tenants dir not created: %v", err)
	}
}

func TestOpenSkipsJunk(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, tenantsDir)
	if err := os.MkdirAll(filepath.Join(root, "not-a-tenant"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ids.NewTenantID().String()), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	m := open(t, dir, testConfig(newFakeSafekeeper(t), nil))
	if got := m.TenantIDs(); len(got) != 0 {
		t.Fatalf("tenants = %v, want none", got)
	}
}

func TestCreateTenant(t *testing.T) {
	m := open(t, t.TempDir(), testConfig(newFakeSafekeeper(t), nil))
	b := mustTenantID(t, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
	a := mustTenantID(t, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	for _, id := range []ids.TenantID{b, a} {
		tn, err := m.CreateTenant(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if tn.ID() != id {
			t.Fatalf("tenant id = %s, want %s", tn.ID(), id)
		}
	}
	if _, err := m.CreateTenant(context.Background(), a); !errors.Is(err, ErrExists) {
		t.Fatalf("second create: %v, want ErrExists", err)
	}
	if got := m.TenantIDs(); !slices.Equal(got, []ids.TenantID{a, b}) {
		t.Fatalf("tenants = %v, want [%s %s]", got, a, b)
	}
	if tn, err := m.Tenant(b); err != nil || tn.ID() != b {
		t.Fatalf("Tenant(b) = %v, %v", tn, err)
	}
	unknown := ids.NewTenantID()
	if _, err := m.Tenant(unknown); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Tenant(unknown): %v, want ErrNotFound", err)
	}
	if _, err := m.CreateTimeline(unknown, ids.NewTimelineID(), 0x100); !errors.Is(err, ErrNotFound) {
		t.Fatalf("CreateTimeline(unknown tenant): %v, want ErrNotFound", err)
	}
	if _, err := m.Branch(context.Background(), unknown, ids.NewTimelineID(), ids.NewTimelineID(), 0x100); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Branch(unknown tenant): %v, want ErrNotFound", err)
	}
	if _, ok := m.Timeline(unknown, ids.NewTimelineID()); ok {
		t.Fatal("Timeline(unknown tenant) found")
	}
}

func TestTimelinesStartReceivers(t *testing.T) {
	sk := newFakeSafekeeper(t)
	m := open(t, t.TempDir(), testConfig(sk, nil))
	tid := ids.NewTenantID()
	if _, err := m.CreateTenant(context.Background(), tid); err != nil {
		t.Fatal(err)
	}
	root, branch := ids.NewTimelineID(), ids.NewTimelineID()
	tl, err := m.CreateTimeline(tid, root, 0x100)
	if err != nil {
		t.Fatal(err)
	}
	if tl.ID() != root || tl.LastRecordLsn() != 0x100 {
		t.Fatalf("root = %s @ %s", tl.ID(), tl.LastRecordLsn())
	}
	sk.waitPolled(t, tid, root)

	child, err := m.Branch(context.Background(), tid, branch, root, 0x100)
	if err != nil {
		t.Fatal(err)
	}
	if child.Ancestor() == nil || child.Ancestor().ID() != root || child.AncestorLsn() != 0x100 {
		t.Fatalf("branch ancestor = %v @ %s", child.Ancestor(), child.AncestorLsn())
	}
	sk.waitPolled(t, tid, branch)

	if got, ok := m.Timeline(tid, branch); !ok || got != child {
		t.Fatalf("Timeline(branch) = %v, %v", got, ok)
	}
	if _, ok := m.Timeline(tid, ids.NewTimelineID()); ok {
		t.Fatal("Timeline(unknown) found")
	}
	if _, err := m.CreateTimeline(tid, root, 0x100); !errors.Is(err, tenant.ErrExists) {
		t.Fatalf("duplicate timeline: %v, want tenant.ErrExists", err)
	}
}

func TestReopenStartsReceivers(t *testing.T) {
	dir := t.TempDir()
	tid, id := ids.NewTenantID(), ids.NewTimelineID()
	first := newFakeSafekeeper(t)
	m := open(t, dir, testConfig(first, nil))
	if _, err := m.CreateTenant(context.Background(), tid); err != nil {
		t.Fatal(err)
	}
	if _, err := m.CreateTimeline(tid, id, 0x100); err != nil {
		t.Fatal(err)
	}
	if err := m.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	second := newFakeSafekeeper(t)
	open(t, dir, testConfig(second, nil))
	second.waitPolled(t, tid, id)
}

func TestShutdown(t *testing.T) {
	sk := newFakeSafekeeper(t)
	m := open(t, t.TempDir(), testConfig(sk, nil))
	tid, id := ids.NewTenantID(), ids.NewTimelineID()
	tn, err := m.CreateTenant(context.Background(), tid)
	if err != nil {
		t.Fatal(err)
	}
	tl, err := m.CreateTimeline(tid, id, 0x100)
	if err != nil {
		t.Fatal(err)
	}
	sk.waitPolled(t, tid, id)

	if err := m.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	sk.requireQuiet(t)
	if _, err := tn.CreateRoot(ids.NewTimelineID(), 0x100, 0); !errors.Is(err, tenant.ErrStopped) {
		t.Fatalf("tenant after shutdown: %v, want tenant.ErrStopped", err)
	}
	if err := m.Shutdown(context.Background()); err != nil {
		t.Fatalf("second shutdown: %v", err)
	}
	if _, err := m.CreateTenant(context.Background(), ids.NewTenantID()); !errors.Is(err, ErrStopped) {
		t.Fatalf("CreateTenant: %v, want ErrStopped", err)
	}
	if _, err := m.Tenant(tid); !errors.Is(err, ErrStopped) {
		t.Fatalf("Tenant: %v, want ErrStopped", err)
	}
	if _, ok := m.Timeline(tid, id); ok {
		t.Fatal("Timeline found after shutdown")
	}
	if err := m.started(tid, tl); !errors.Is(err, ErrStopped) {
		t.Fatalf("started: %v, want ErrStopped", err)
	}
	sk.requireQuiet(t)
}

func TestOpenFailureStopsReceivers(t *testing.T) {
	dir := t.TempDir()
	good := mustTenantID(t, "11111111111111111111111111111111")
	bad := mustTenantID(t, "ffffffffffffffffffffffffffffffff")
	id := ids.NewTimelineID()
	m := open(t, dir, testConfig(newFakeSafekeeper(t), nil))
	if _, err := m.CreateTenant(context.Background(), good); err != nil {
		t.Fatal(err)
	}
	if _, err := m.CreateTimeline(good, id, 0x100); err != nil {
		t.Fatal(err)
	}
	if err := m.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	broken := filepath.Join(dir, tenantsDir, bad.String(), "timelines", ids.NewTimelineID().String())
	if err := os.MkdirAll(broken, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(broken, timeline.MetadataFileName), []byte("garbage"), 0o644); err != nil {
		t.Fatal(err)
	}

	sk := newFakeSafekeeper(t)
	_, err := Open(context.Background(), dir, testConfig(sk, nil))
	if err == nil || !strings.Contains(err.Error(), bad.String()) {
		t.Fatalf("Open = %v, want error naming %s", err, bad)
	}
	sk.requireQuiet(t)
}

func TestShutdownUploadsAndCreateAttaches(t *testing.T) {
	st := newMemStorage()
	tid, id := ids.NewTenantID(), ids.NewTimelineID()
	m := open(t, t.TempDir(), testConfig(newFakeSafekeeper(t), st))
	if _, err := m.CreateTenant(context.Background(), tid); err != nil {
		t.Fatal(err)
	}
	if _, err := m.CreateTimeline(tid, id, 0x100); err != nil {
		t.Fatal(err)
	}
	if err := m.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	names, err := st.List(context.Background(), remote.TimelinesPath(tid))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(names, id.String()) {
		t.Fatalf("remote timelines = %v, want %s", names, id)
	}
	if err := m.Shutdown(context.Background()); err != nil {
		t.Fatalf("second shutdown: %v", err)
	}

	sk := newFakeSafekeeper(t)
	fresh := open(t, t.TempDir(), testConfig(sk, st))
	if _, err := fresh.CreateTenant(context.Background(), tid); err != nil {
		t.Fatal(err)
	}
	tl, ok := fresh.Timeline(tid, id)
	if !ok {
		t.Fatal("attached tenant is missing its timeline")
	}
	if tl.LastRecordLsn() != 0x100 {
		t.Fatalf("attached LastRecordLsn = %s, want 0/100", tl.LastRecordLsn())
	}
	sk.waitPolled(t, tid, id)
}

func (s *memStorage) keys(prefix string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for k := range s.files {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	return out
}

func TestDeleteTimeline(t *testing.T) {
	dir := t.TempDir()
	sk, st := newFakeSafekeeper(t), newMemStorage()
	m := open(t, dir, testConfig(sk, st))
	ctx := context.Background()
	tid := ids.NewTenantID()
	if _, err := m.CreateTenant(ctx, tid); err != nil {
		t.Fatal(err)
	}
	rootID, childID := ids.NewTimelineID(), ids.NewTimelineID()
	root, err := m.CreateTimeline(tid, rootID, 0x100)
	if err != nil {
		t.Fatal(err)
	}
	child, err := m.Branch(ctx, tid, childID, rootID, 0x100)
	if err != nil {
		t.Fatal(err)
	}
	if err := child.UploadAndWait(ctx); err != nil {
		t.Fatal(err)
	}
	childRemote := remote.TimelinePath(tid, childID) + "/"
	if len(st.keys(childRemote)) == 0 {
		t.Fatal("child has nothing in remote storage before delete")
	}
	if got := root.RetainLsns(); !slices.Equal(got, []lsn.Lsn{0x100}) {
		t.Fatalf("root retain = %v, want [0/100]", got)
	}
	sk.waitPolled(t, tid, childID)

	if err := m.DeleteTimeline(ctx, tid, rootID); !errors.Is(err, tenant.ErrHasChildren) {
		t.Fatalf("delete parent with a child: %v, want ErrHasChildren", err)
	}
	if err := m.DeleteTimeline(ctx, tid, childID); err != nil {
		t.Fatal(err)
	}
	if _, ok := m.Timeline(tid, childID); ok {
		t.Fatal("child still loaded")
	}
	if len(root.RetainLsns()) != 0 {
		t.Fatalf("root still retains %v", root.RetainLsns())
	}
	if keys := st.keys(childRemote); len(keys) != 0 {
		t.Fatalf("remote objects left: %v", keys)
	}
	childDir := filepath.Join(dir, tenantsDir, tid.String(), "timelines", childID.String())
	if _, err := os.Stat(childDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("child dir still there: %v", err)
	}
	polled := sk.count(tid, childID)
	time.Sleep(100 * time.Millisecond)
	if sk.count(tid, childID) != polled {
		t.Fatal("receiver for the deleted timeline still polls")
	}
	if err := m.DeleteTimeline(ctx, tid, childID); !errors.Is(err, tenant.ErrNotFound) {
		t.Fatalf("second delete: %v, want ErrNotFound", err)
	}
	if err := m.DeleteTimeline(ctx, ids.NewTenantID(), childID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("delete in unknown tenant: %v, want ErrNotFound", err)
	}

	leftover := filepath.Join(dir, tenantsDir, tid.String(), "timelines", ids.NewTimelineID().String()+".deleted")
	if err := os.MkdirAll(leftover, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := m.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	m = open(t, dir, testConfig(sk, st))
	if _, ok := m.Timeline(tid, childID); ok {
		t.Fatal("deleted child came back after reopen")
	}
	if _, ok := m.Timeline(tid, rootID); !ok {
		t.Fatal("root missing after reopen")
	}
	if _, err := os.Stat(leftover); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("leftover .deleted dir not cleaned: %v", err)
	}
	if err := m.DeleteTimeline(ctx, tid, rootID); err != nil {
		t.Fatalf("delete root once childless: %v", err)
	}
}

func TestDeleteTenant(t *testing.T) {
	dir := t.TempDir()
	sk, st := newFakeSafekeeper(t), newMemStorage()
	m := open(t, dir, testConfig(sk, st))
	ctx := context.Background()
	tid, keep := ids.NewTenantID(), ids.NewTenantID()
	for _, id := range []ids.TenantID{tid, keep} {
		if _, err := m.CreateTenant(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	rootID, childID, keepID := ids.NewTimelineID(), ids.NewTimelineID(), ids.NewTimelineID()
	root, err := m.CreateTimeline(tid, rootID, 0x100)
	if err != nil {
		t.Fatal(err)
	}
	child, err := m.Branch(ctx, tid, childID, rootID, 0x100)
	if err != nil {
		t.Fatal(err)
	}
	kept, err := m.CreateTimeline(keep, keepID, 0x100)
	if err != nil {
		t.Fatal(err)
	}
	for _, tl := range []*timeline.Timeline{root, child, kept} {
		if err := tl.UploadAndWait(ctx); err != nil {
			t.Fatal(err)
		}
	}
	tenantRemote := "tenants/" + tid.String() + "/"
	if len(st.keys(tenantRemote)) == 0 {
		t.Fatal("tenant has nothing in remote storage before delete")
	}
	sk.waitPolled(t, tid, rootID)
	sk.waitPolled(t, tid, childID)

	if err := m.DeleteTenant(ctx, tid); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Tenant(tid); !errors.Is(err, ErrNotFound) {
		t.Fatalf("tenant after delete: %v, want ErrNotFound", err)
	}
	if got := m.TenantIDs(); len(got) != 1 || got[0] != keep {
		t.Fatalf("tenants = %v, want only %s", got, keep)
	}
	if keys := st.keys(tenantRemote); len(keys) != 0 {
		t.Fatalf("remote objects left: %v", keys)
	}
	if len(st.keys("tenants/"+keep.String()+"/")) == 0 {
		t.Fatal("other tenant's remote objects removed")
	}
	if _, err := os.Stat(filepath.Join(dir, tenantsDir, tid.String())); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("tenant dir still there: %v", err)
	}
	polled := sk.count(tid, childID) + sk.count(tid, rootID)
	time.Sleep(100 * time.Millisecond)
	if sk.count(tid, childID)+sk.count(tid, rootID) != polled {
		t.Fatal("receivers for the deleted tenant still poll")
	}
	if err := m.DeleteTenant(ctx, tid); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second delete: %v, want ErrNotFound", err)
	}

	leftover := filepath.Join(dir, tenantsDir, ids.NewTenantID().String()+deletedSuffix)
	if err := os.MkdirAll(filepath.Join(leftover, "timelines"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := m.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	m = open(t, dir, testConfig(sk, st))
	if _, err := m.Tenant(tid); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted tenant came back after reopen: %v", err)
	}
	if _, ok := m.Timeline(keep, keepID); !ok {
		t.Fatal("other tenant missing after reopen")
	}
	if _, err := os.Stat(leftover); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("leftover .deleted tenant dir not cleaned: %v", err)
	}
}

type flakyDelete struct {
	*memStorage
	fail atomic.Bool
}

func (s *flakyDelete) Delete(ctx context.Context, remotePath string) error {
	if s.fail.Load() {
		return errors.New("remote down")
	}
	return s.memStorage.Delete(ctx, remotePath)
}

func TestDeleteTenantRetriesAfterRemoteFailure(t *testing.T) {
	dir := t.TempDir()
	sk, st := newFakeSafekeeper(t), &flakyDelete{memStorage: newMemStorage()}
	m := open(t, dir, testConfig(sk, st))
	ctx := context.Background()
	tid := ids.NewTenantID()
	if _, err := m.CreateTenant(ctx, tid); err != nil {
		t.Fatal(err)
	}
	tl, err := m.CreateTimeline(tid, ids.NewTimelineID(), 0x100)
	if err != nil {
		t.Fatal(err)
	}
	if err := tl.UploadAndWait(ctx); err != nil {
		t.Fatal(err)
	}

	st.fail.Store(true)
	if err := m.DeleteTenant(ctx, tid); err == nil {
		t.Fatal("delete succeeded with remote storage down")
	}
	if _, err := m.Tenant(tid); err != nil {
		t.Fatalf("failed delete lost the tenant, a retry would 404: %v", err)
	}
	st.fail.Store(false)
	if err := m.DeleteTenant(ctx, tid); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if keys := st.keys("tenants/" + tid.String() + "/"); len(keys) != 0 {
		t.Fatalf("remote objects left: %v", keys)
	}
	if _, err := os.Stat(filepath.Join(dir, tenantsDir, tid.String())); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("tenant dir still there: %v", err)
	}
}
