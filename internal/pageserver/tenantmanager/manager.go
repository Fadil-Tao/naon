package tenantmanager

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/tenant"
	"github.com/Fadil-Tao/naon/internal/pageserver/timeline"
	"github.com/Fadil-Tao/naon/internal/pageserver/walreceiver"
)

const (
	tenantsDir    = "tenants"
	deletedSuffix = ".deleted"
)

var (
	ErrExists   = errors.New("tenantmanager: tenant already exists")
	ErrNotFound = errors.New("tenantmanager: tenant not found")
	ErrStopped  = errors.New("tenantmanager: shutting down")
)

type Config struct {
	Timeline     timeline.Config
	Dependencies timeline.Dependencies
	Receiver     walreceiver.Config
}

type Manager struct {
	root   string
	cfg    Config
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu        sync.RWMutex
	tenants   map[ids.TenantID]*tenant.Tenant
	receivers map[receiverKey]receiver
	stopped   bool
}

type receiverKey struct {
	tenant   ids.TenantID
	timeline ids.TimelineID
}

type receiver struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func Open(ctx context.Context, dir string, cfg Config) (*Manager, error) {
	root := filepath.Join(dir, tenantsDir)
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("tenantmanager: create %s: %w", root, err)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, fmt.Errorf("tenantmanager: list %s: %w", root, err)
	}
	rctx, cancel := context.WithCancel(context.Background())
	m := &Manager{root: root, cfg: cfg, ctx: rctx, cancel: cancel, tenants: make(map[ids.TenantID]*tenant.Tenant), receivers: make(map[receiverKey]receiver)}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		if strings.HasSuffix(e.Name(), deletedSuffix) {
			if err := os.RemoveAll(filepath.Join(root, e.Name())); err != nil {
				m.abort()
				return nil, fmt.Errorf("tenantmanager: clean %s: %w", e.Name(), err)
			}
			continue
		}
		id, err := ids.ParseTenantID(e.Name())
		if err != nil {
			continue
		}
		t, err := tenant.Open(ctx, filepath.Join(root, e.Name()), id, cfg.Timeline, cfg.Dependencies)
		if err != nil {
			m.abort()
			return nil, fmt.Errorf("tenantmanager: open %s: %w", id, err)
		}
		m.tenants[id] = t
		m.activateAll(t)
	}
	return m, nil
}

func (m *Manager) abort() {
	m.cancel()
	m.wg.Wait()
	for _, t := range m.tenants {
		t.Stop()
	}
}

func (m *Manager) activateAll(t *tenant.Tenant) {
	for _, id := range t.TimelineIDs() {
		if tl, ok := t.Timeline(id); ok {
			m.activate(t.ID(), tl)
		}
	}
}

func (m *Manager) activate(tenantID ids.TenantID, tl *timeline.Timeline) {
	r := walreceiver.New(tenantID, tl.ID(), tl, m.cfg.Receiver)
	ctx, cancel := context.WithCancel(m.ctx)
	rec := receiver{cancel: cancel, done: make(chan struct{})}
	m.receivers[receiverKey{tenantID, tl.ID()}] = rec
	m.wg.Go(func() {
		defer close(rec.done)
		if err := r.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("tenantmanager: receiver %s/%s stopped: %v", tenantID, tl.ID(), err)
		}
	})
}

func (m *Manager) DeleteTimeline(ctx context.Context, tenantID ids.TenantID, id ids.TimelineID) error {
	t, err := m.Tenant(tenantID)
	if err != nil {
		return err
	}
	if _, ok := t.Timeline(id); !ok {
		return fmt.Errorf("%w: %s", tenant.ErrNotFound, id)
	}
	m.mu.Lock()
	rec, ok := m.receivers[receiverKey{tenantID, id}]
	delete(m.receivers, receiverKey{tenantID, id})
	m.mu.Unlock()
	if ok {
		rec.cancel()
		<-rec.done
	}
	return t.DeleteTimeline(ctx, id)
}

func (m *Manager) DeleteTenant(ctx context.Context, id ids.TenantID) error {
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return ErrStopped
	}
	t, ok := m.tenants[id]
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	delete(m.tenants, id)
	var recs []receiver
	for k, rec := range m.receivers {
		if k.tenant == id {
			recs = append(recs, rec)
			delete(m.receivers, k)
		}
	}
	m.mu.Unlock()

	for _, rec := range recs {
		rec.cancel()
		<-rec.done
	}
	if err := t.Delete(ctx); err != nil {
		m.mu.Lock()
		m.tenants[id] = t
		m.mu.Unlock()
		return err
	}
	return nil
}

func (m *Manager) CreateTenant(ctx context.Context, id ids.TenantID) (*tenant.Tenant, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return nil, ErrStopped
	}
	if _, ok := m.tenants[id]; ok {
		return nil, fmt.Errorf("%w: %s", ErrExists, id)
	}
	t, err := tenant.Open(ctx, filepath.Join(m.root, id.String()), id, m.cfg.Timeline, m.cfg.Dependencies)
	if err != nil {
		return nil, err
	}
	m.tenants[id] = t
	m.activateAll(t)
	return t, nil
}

func (m *Manager) Tenant(id ids.TenantID) (*tenant.Tenant, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.stopped {
		return nil, ErrStopped
	}
	t, ok := m.tenants[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return t, nil
}

func (m *Manager) TenantIDs() []ids.TenantID {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]ids.TenantID, 0, len(m.tenants))
	for id := range m.tenants {
		out = append(out, id)
	}
	slices.SortFunc(out, func(a, b ids.TenantID) int { return cmp.Compare(a.String(), b.String()) })
	return out
}

func (m *Manager) Timeline(tenantID ids.TenantID, id ids.TimelineID) (*timeline.Timeline, bool) {
	t, err := m.Tenant(tenantID)
	if err != nil {
		return nil, false
	}
	return t.Timeline(id)
}

func (m *Manager) CreateTimeline(tenantID ids.TenantID, id ids.TimelineID, start lsn.Lsn) (*timeline.Timeline, error) {
	t, err := m.Tenant(tenantID)
	if err != nil {
		return nil, err
	}
	tl, err := t.CreateRoot(id, start, 0)
	if err != nil {
		return nil, err
	}
	return tl, m.started(tenantID, tl)
}

func (m *Manager) Branch(ctx context.Context, tenantID ids.TenantID, id, parent ids.TimelineID, at lsn.Lsn) (*timeline.Timeline, error) {
	t, err := m.Tenant(tenantID)
	if err != nil {
		return nil, err
	}
	tl, err := t.Branch(ctx, id, parent, at)
	if err != nil {
		return nil, err
	}
	return tl, m.started(tenantID, tl)
}

func (m *Manager) started(tenantID ids.TenantID, tl *timeline.Timeline) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stopped {
		return ErrStopped
	}
	m.activate(tenantID, tl)
	return nil
}

func (m *Manager) Shutdown(ctx context.Context) error {
	m.mu.Lock()
	if m.stopped {
		m.mu.Unlock()
		return nil
	}
	m.stopped = true
	tenants := make([]*tenant.Tenant, 0, len(m.tenants))
	for _, t := range m.tenants {
		tenants = append(tenants, t)
	}
	m.mu.Unlock()

	m.cancel()
	m.wg.Wait()

	var errs []error
	for _, t := range tenants {
		for _, id := range t.TimelineIDs() {
			if tl, ok := t.Timeline(id); ok {
				if err := tl.UploadAndWait(ctx); err != nil {
					errs = append(errs, fmt.Errorf("tenantmanager: upload %s/%s: %w", t.ID(), id, err))
				}
			}
		}
		errs = append(errs, t.Shutdown(ctx))
	}
	return errors.Join(errs...)
}
