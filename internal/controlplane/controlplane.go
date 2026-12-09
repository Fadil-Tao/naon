package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	pshttp "github.com/Fadil-Tao/naon/internal/pageserver/httpapi"
	skhttp "github.com/Fadil-Tao/naon/internal/safekeeper/httpapi"
)

var (
	ErrExists      = errors.New("controlplane: already exists")
	ErrUnaligned   = errors.New("controlplane: branch LSN must be 8-byte aligned")
	ErrService     = errors.New("controlplane: service call failed")
	ErrMainBranch  = errors.New("controlplane: main can't be deleted, drop the database instead")
	ErrHasChildren = errors.New("controlplane: branch has child branches")
	ErrDropping    = errors.New("controlplane: database is being dropped, run drop again to finish")
	ErrNoHistory   = errors.New("controlplane: no history at that time")
)

type ControlPlane struct {
	dir  string
	cfg  Config
	http *http.Client

	adminHash string

	mu    sync.Mutex
	state *state
}

func Open(dir string, cfg Config) (*ControlPlane, error) {
	if cfg.SegmentSize == 0 {
		cfg.SegmentSize = DefaultSegmentSize
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	st, err := loadState(filepath.Join(dir, StateFileName))
	if err != nil {
		return nil, err
	}
	cp := &ControlPlane{dir: dir, cfg: cfg, http: &http.Client{Timeout: time.Minute}, state: st}
	if cfg.AdminToken != "" {
		cp.adminHash = hashToken(cfg.AdminToken)
	}
	return cp, nil
}

func (c *ControlPlane) Config() Config { return c.cfg }

// Known reports whether db exists, and whether branch exists in it.
func (c *ControlPlane) Known(db, branch string) (knownDB, knownBranch bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d, ok := c.state.Databases[db]
	if !ok {
		return false, false
	}
	_, ok = d.Branches[branch]
	return true, ok
}

func (c *ControlPlane) Databases() map[string]Database {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state.clone()
}

func (c *ControlPlane) save() error {
	return saveState(filepath.Join(c.dir, StateFileName), c.state)
}

func (c *ControlPlane) lookup(db, branch string) (ids.TenantID, ids.TimelineID, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.live(db, branch)
}

func (c *ControlPlane) live(db, branch string) (ids.TenantID, ids.TimelineID, error) {
	tenant, tl, b, err := c.state.resolve(db, branch)
	if err == nil && c.state.Databases[db].Deleting {
		err = fmt.Errorf("%w: %s is being dropped", ErrNoDatabase, db)
	}
	if err == nil && b.Deleting {
		err = fmt.Errorf("%w: %s/%s is being deleted", ErrNoBranch, db, branch)
	}
	return tenant, tl, err
}

func (c *ControlPlane) CreateDatabase(ctx context.Context, name string) (Database, string, error) {
	if err := validDatabaseName(name); err != nil {
		return Database{}, "", err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	d, existed := c.state.Databases[name]
	if existed && d.Deleting {
		return Database{}, "", fmt.Errorf("%w: %s", ErrDropping, name)
	}
	var token string
	if !existed {
		var hash string
		token, hash = newToken()
		d = Database{
			Tenant:    ids.NewTenantID().String(),
			TokenHash: hash,
			Branches:  map[string]Branch{DefaultBranch: {Timeline: ids.NewTimelineID().String(), Lsn: StartLsn.String()}},
		}
		c.state.Databases[name] = d
		if err := c.save(); err != nil {
			return Database{}, "", err
		}
	}
	tenant, tl, _, err := c.state.resolve(name, DefaultBranch)
	if err != nil {
		return Database{}, "", err
	}
	tenantCreated, err := c.post(ctx, c.cfg.Pageserver.HTTP+"/v1/tenant/"+tenant.String(), nil)
	if err != nil {
		return Database{}, "", err
	}
	timelineCreated, err := c.post(ctx, c.cfg.Pageserver.HTTP+"/v1/tenant/"+tenant.String()+"/timeline", pshttp.TimelineCreateRequest{
		NewTimelineID: tl.String(),
		StartLsn:      StartLsn.String(),
	})
	if err != nil {
		return Database{}, "", err
	}
	walCreated, err := c.createOnSafekeepers(ctx, tenant, tl, StartLsn)
	if err != nil {
		return Database{}, "", err
	}
	if existed && !tenantCreated && !timelineCreated && !walCreated {
		return d, "", fmt.Errorf("%w: database %s", ErrExists, name)
	}
	if existed {
		var hash string
		token, hash = newToken()
		d.TokenHash = hash
		c.state.Databases[name] = d
		if err := c.save(); err != nil {
			return Database{}, "", err
		}
	}
	return d, token, nil
}

func (c *ControlPlane) Branch(ctx context.Context, db, name, from string, at lsn.Lsn) (Branch, error) {
	if err := validName(name); err != nil {
		return Branch{}, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	tenant, parent, err := c.live(db, from)
	if err != nil {
		return Branch{}, err
	}
	b, existed := c.state.Databases[db].Branches[name]
	if existed && b.Deleting {
		return Branch{}, fmt.Errorf("%w: branch %s/%s is being deleted, finish the delete first", ErrExists, db, name)
	}
	if existed && b.Parent != from {
		return Branch{}, fmt.Errorf("%w: branch %s/%s comes from %q", ErrExists, db, name, b.Parent)
	}
	if !existed {
		if at == 0 {
			commit, up := c.commitLsn(ctx, tenant, parent)
			if up == 0 {
				return Branch{}, fmt.Errorf("%w: no safekeeper reachable for %s/%s", ErrService, db, from)
			}
			at = commit
		}
		if !at.IsAligned() {
			return Branch{}, fmt.Errorf("%w: %s", ErrUnaligned, at)
		}
		b = Branch{Timeline: ids.NewTimelineID().String(), Parent: from, Lsn: at.String()}
		c.state.Databases[db].Branches[name] = b
		if err := c.save(); err != nil {
			return Branch{}, err
		}
	}
	_, tl, _, err := c.state.resolve(db, name)
	if err != nil {
		return Branch{}, err
	}
	at, err = lsn.Parse(b.Lsn)
	if err != nil {
		return Branch{}, fmt.Errorf("%w: branch %s/%s lsn %q", ErrBadConfig, db, name, b.Lsn)
	}
	timelineCreated, err := c.post(ctx, c.cfg.Pageserver.HTTP+"/v1/tenant/"+tenant.String()+"/timeline", pshttp.TimelineCreateRequest{
		NewTimelineID:      tl.String(),
		AncestorTimelineID: parent.String(),
		AncestorStartLsn:   at.String(),
	})
	if err != nil {
		return Branch{}, err
	}
	walCreated, err := c.createOnSafekeepers(ctx, tenant, tl, at)
	if err != nil {
		return Branch{}, err
	}
	if existed && !timelineCreated && !walCreated {
		return b, fmt.Errorf("%w: branch %s/%s", ErrExists, db, name)
	}
	return b, nil
}

func (c *ControlPlane) DeleteBranch(ctx context.Context, db, name string, release func()) error {
	c.mu.Lock()
	tenant, tl, b, err := c.state.resolve(db, name)
	if err == nil && c.state.Databases[db].Deleting {
		err = fmt.Errorf("%w: %s", ErrDropping, db)
	}
	if err == nil && name == DefaultBranch {
		err = ErrMainBranch
	}
	if err == nil {
		for _, child := range slices.Sorted(maps.Keys(c.state.Databases[db].Branches)) {
			if c.state.Databases[db].Branches[child].Parent == name {
				err = fmt.Errorf("%w: %s/%s is the parent of %s", ErrHasChildren, db, name, child)
				break
			}
		}
	}
	if err == nil && !b.Deleting {
		b.Deleting = true
		c.state.Databases[db].Branches[name] = b
		err = c.save()
	}
	c.mu.Unlock()
	if err != nil {
		return err
	}

	release()
	if err := c.delete(ctx, timelineURL(c.cfg.Pageserver.HTTP, tenant, tl)); err != nil {
		return err
	}
	for _, sk := range c.cfg.Safekeepers {
		if err := c.delete(ctx, timelineURL(sk.HTTP, tenant, tl)); err != nil {
			return err
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.state.Databases[db].Branches, name)
	return c.save()
}

func (c *ControlPlane) DropDatabase(ctx context.Context, name string, release func(branch string)) error {
	c.mu.Lock()
	d, ok := c.state.Databases[name]
	var err error
	if !ok {
		err = fmt.Errorf("%w: %s", ErrNoDatabase, name)
	}
	if err == nil && !d.Deleting {
		d.Deleting = true
		c.state.Databases[name] = d
		err = c.save()
	}
	branches := slices.Collect(maps.Keys(d.Branches))
	c.mu.Unlock()
	if err != nil {
		return err
	}

	for _, branch := range branches {
		release(branch)
	}
	tenant, err := ids.ParseTenantID(d.Tenant)
	if err != nil {
		return err
	}
	if err := c.delete(ctx, c.cfg.Pageserver.HTTP+"/v1/tenant/"+tenant.String()); err != nil {
		return err
	}
	for _, sk := range c.cfg.Safekeepers {
		if err := c.delete(ctx, sk.HTTP+"/v1/tenant/"+tenant.String()); err != nil {
			return err
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.state.Databases, name)
	return c.save()
}

func (c *ControlPlane) GC(ctx context.Context, db, branch string, horizon *uint64) (pshttp.GCResponse, error) {
	tenant, tl, err := c.lookup(db, branch)
	if err != nil {
		return pshttp.GCResponse{}, err
	}
	var out pshttp.GCResponse
	err = c.call(ctx, http.MethodPost, timelineURL(c.cfg.Pageserver.HTTP, tenant, tl)+"/do_gc", pshttp.GCRequest{Horizon: horizon}, &out)
	return out, err
}

type BranchStatus struct {
	Name                string
	Parent              string
	Timeline            string
	BranchLsn           string
	Deleting            bool
	LastRecordLsn       string
	DiskConsistentLsn   string
	RemoteConsistentLsn string
	CommitLsn           string
	SafekeepersUp       int
	OldestCommitTime    string
	LastCommitTime      string
	Err                 error
}

func (c *ControlPlane) Status(ctx context.Context, db string) ([]BranchStatus, error) {
	type target struct {
		tenant ids.TenantID
		tl     ids.TimelineID
		st     BranchStatus
	}
	var targets []target
	c.mu.Lock()
	d, ok := c.state.Databases[db]
	if !ok {
		c.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrNoDatabase, db)
	}
	for _, name := range slices.Sorted(maps.Keys(d.Branches)) {
		tenant, tl, b, err := c.state.resolve(db, name)
		if err != nil {
			c.mu.Unlock()
			return nil, err
		}
		targets = append(targets, target{tenant, tl, BranchStatus{Name: name, Parent: b.Parent, Timeline: b.Timeline, BranchLsn: b.Lsn, Deleting: b.Deleting}})
	}
	c.mu.Unlock()

	var out []BranchStatus
	for _, tg := range targets {
		tenant, tl, st := tg.tenant, tg.tl, tg.st
		if info, err := c.timelineInfo(ctx, tenant, tl); err != nil {
			st.Err = err
		} else {
			st.LastRecordLsn, st.DiskConsistentLsn, st.RemoteConsistentLsn = info.LastRecordLsn, info.DiskConsistentLsn, info.RemoteConsistentLsn
			st.OldestCommitTime, st.LastCommitTime = info.OldestCommitTime, info.LastCommitTime
		}
		commit, up := c.commitLsn(ctx, tenant, tl)
		st.SafekeepersUp = up
		if up > 0 {
			st.CommitLsn = commit.String()
		}
		out = append(out, st)
	}
	return out, nil
}

// LsnAt returns the LSN and time of the last commit on db/branch at or before
// ts, asking the pageserver to search its commit times.
func (c *ControlPlane) LsnAt(ctx context.Context, db, branch string, ts time.Time) (lsn.Lsn, time.Time, error) {
	tenant, tl, err := c.lookup(db, branch)
	if err != nil {
		return 0, time.Time{}, err
	}
	u := c.cfg.Pageserver.HTTP + "/v1/tenant/" + tenant.String() + "/timeline/" + tl.String() +
		"/lsn_by_timestamp?timestamp=" + url.QueryEscape(ts.UTC().Format(time.RFC3339Nano))
	// Let the pageserver catch up with what the safekeepers committed, so a
	// time just after a write sees that write.
	if commit, up := c.commitLsn(ctx, tenant, tl); up > 0 {
		u += "&wait_lsn=" + url.QueryEscape(commit.String())
	}
	var out pshttp.LsnByTimestampResponse
	if err := c.get(ctx, u, &out); err != nil {
		return 0, time.Time{}, err
	}
	if !out.Found {
		return 0, time.Time{}, fmt.Errorf("%w: %s/%s at %s: %s", ErrNoHistory, db, branch, ts.UTC().Format(time.RFC3339), out.Msg)
	}
	at, err := lsn.Parse(out.Lsn)
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("%w: pageserver lsn %q: %w", ErrService, out.Lsn, err)
	}
	when, err := time.Parse(time.RFC3339Nano, out.CommitTime)
	if err != nil {
		return 0, time.Time{}, fmt.Errorf("%w: pageserver commit time %q: %w", ErrService, out.CommitTime, err)
	}
	return at, when, nil
}

func (c *ControlPlane) commitLsn(ctx context.Context, tenant ids.TenantID, tl ids.TimelineID) (lsn.Lsn, int) {
	commit, up := lsn.Lsn(0), 0
	for _, sk := range c.cfg.Safekeepers {
		var s skhttp.TimelineStatus
		if err := c.get(ctx, timelineURL(sk.HTTP, tenant, tl), &s); err != nil {
			continue
		}
		l, err := lsn.Parse(s.CommitLsn)
		if err != nil {
			continue
		}
		commit, up = max(commit, l), up+1
	}
	return commit, up
}

func (c *ControlPlane) createOnSafekeepers(ctx context.Context, tenant ids.TenantID, tl ids.TimelineID, start lsn.Lsn) (bool, error) {
	created := false
	for _, sk := range c.cfg.Safekeepers {
		ok, err := c.post(ctx, timelineURL(sk.HTTP, tenant, tl), skhttp.CreateRequest{
			StartLsn:    start.String(),
			SegmentSize: c.cfg.SegmentSize,
		})
		if err != nil {
			return false, err
		}
		created = created || ok
	}
	return created, nil
}

func (c *ControlPlane) timelineInfo(ctx context.Context, tenant ids.TenantID, tl ids.TimelineID) (pshttp.TimelineInfo, error) {
	var info pshttp.TimelineInfo
	err := c.get(ctx, timelineURL(c.cfg.Pageserver.HTTP, tenant, tl), &info)
	return info, err
}

func timelineURL(base string, tenant ids.TenantID, tl ids.TimelineID) string {
	return base + "/v1/tenant/" + tenant.String() + "/timeline/" + tl.String()
}

func (c *ControlPlane) post(ctx context.Context, url string, body any) (bool, error) {
	var payload io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return false, err
		}
		payload = bytes.NewReader(b)
	}
	resp, err := c.do(ctx, http.MethodPost, url, payload)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusConflict:
		return false, nil
	case resp.StatusCode < 300:
		return true, nil
	}
	return false, failure(resp, url)
}

func (c *ControlPlane) delete(ctx context.Context, url string) error {
	resp, err := c.do(ctx, http.MethodDelete, url, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 300 || resp.StatusCode == http.StatusNotFound {
		return nil
	}
	return failure(resp, url)
}

func (c *ControlPlane) call(ctx context.Context, method, url string, body, out any) error {
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	resp, err := c.do(ctx, method, url, bytes.NewReader(b))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return failure(resp, url)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("%w: %s: %w", ErrService, url, err)
	}
	return nil
}

func (c *ControlPlane) get(ctx context.Context, url string, out any) error {
	resp, err := c.do(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return failure(resp, url)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("%w: %s: %w", ErrService, url, err)
	}
	return nil
}

func (c *ControlPlane) do(ctx context.Context, method, url string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %s %s: %w", ErrService, method, url, err)
	}
	return resp, nil
}

func failure(resp *http.Response, url string) error {
	var e struct {
		Msg string `json:"msg"`
	}
	json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&e)
	return fmt.Errorf("%w: %s: %d %s", ErrService, url, resp.StatusCode, e.Msg)
}
