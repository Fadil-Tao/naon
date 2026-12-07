package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/Fadil-Tao/naon/internal/httputils"
	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/tenant"
	"github.com/Fadil-Tao/naon/internal/pageserver/tenantmanager"
	"github.com/Fadil-Tao/naon/internal/pageserver/timeline"
	"github.com/Fadil-Tao/naon/internal/pageserver/waldecode"
)

type TenantInfo struct {
	ID string `json:"id"`
}

type TimelineCreateRequest struct {
	NewTimelineID      string `json:"new_timeline_id"`
	StartLsn           string `json:"start_lsn,omitempty"`
	AncestorTimelineID string `json:"ancestor_timeline_id,omitempty"`
	AncestorStartLsn   string `json:"ancestor_start_lsn,omitempty"`
}

type TimelineInfo struct {
	TenantID            string `json:"tenant_id"`
	TimelineID          string `json:"timeline_id"`
	AncestorTimelineID  string `json:"ancestor_timeline_id,omitempty"`
	AncestorLsn         string `json:"ancestor_lsn,omitempty"`
	LastRecordLsn       string `json:"last_record_lsn"`
	DiskConsistentLsn   string `json:"disk_consistent_lsn"`
	RemoteConsistentLsn string `json:"remote_consistent_lsn"`
	OldestCommitTime    string `json:"oldest_commit_time,omitempty"`
	LastCommitTime      string `json:"last_commit_time,omitempty"`
}

// LsnByTimestampResponse is the last commit at or before the asked time.
// Found is false when no kept commit is that old; Msg then says why.
type LsnByTimestampResponse struct {
	Found      bool   `json:"found"`
	Lsn        string `json:"lsn,omitempty"`
	CommitTime string `json:"commit_time,omitempty"`
	Msg        string `json:"msg,omitempty"`
}

type GCRequest struct {
	Horizon *uint64 `json:"gc_horizon,omitempty"`
}

type GCResponse struct {
	Cutoff  string   `json:"cutoff"`
	Removed []string `json:"removed"`
}

var errBadRequest = errors.New("bad request")

func Handler(manager *tenantmanager.Manager) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/tenant", func(w http.ResponseWriter, r *http.Request) {
		list := []TenantInfo{}
		for _, id := range manager.TenantIDs() {
			list = append(list, TenantInfo{ID: id.String()})
		}
		httputils.Reply(w, http.StatusOK, list)
	})
	mux.HandleFunc("POST /v1/tenant/{tenant}", func(w http.ResponseWriter, r *http.Request) {
		id, err := tenantID(r)
		if err != nil {
			fail(w, err)
			return
		}
		if _, err := manager.CreateTenant(r.Context(), id); err != nil {
			fail(w, err)
			return
		}
		httputils.Reply(w, http.StatusCreated, TenantInfo{ID: id.String()})
	})
	mux.HandleFunc("DELETE /v1/tenant/{tenant}", func(w http.ResponseWriter, r *http.Request) {
		id, err := tenantID(r)
		if err != nil {
			fail(w, err)
			return
		}
		if err := manager.DeleteTenant(r.Context(), id); err != nil {
			fail(w, err)
			return
		}
		httputils.Reply(w, http.StatusOK, struct{}{})
	})
	mux.HandleFunc("POST /v1/tenant/{tenant}/timeline", func(w http.ResponseWriter, r *http.Request) {
		tid, err := tenantID(r)
		if err != nil {
			fail(w, err)
			return
		}
		var req TimelineCreateRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			fail(w, bad(err))
			return
		}
		tl, err := create(r, manager, tid, req)
		if err != nil {
			fail(w, err)
			return
		}
		httputils.Reply(w, http.StatusCreated, info(r.Context(), tid, tl))
	})
	mux.HandleFunc("DELETE /v1/tenant/{tenant}/timeline/{timeline}", func(w http.ResponseWriter, r *http.Request) {
		tid, err := tenantID(r)
		if err != nil {
			fail(w, err)
			return
		}
		id, err := ids.ParseTimelineID(r.PathValue("timeline"))
		if err != nil {
			fail(w, bad(err))
			return
		}
		if err := manager.DeleteTimeline(r.Context(), tid, id); err != nil {
			fail(w, err)
			return
		}
		httputils.Reply(w, http.StatusOK, struct{}{})
	})
	mux.HandleFunc("POST /v1/tenant/{tenant}/timeline/{timeline}/do_gc", func(w http.ResponseWriter, r *http.Request) {
		tid, err := tenantID(r)
		if err != nil {
			fail(w, err)
			return
		}
		id, err := ids.ParseTimelineID(r.PathValue("timeline"))
		if err != nil {
			fail(w, bad(err))
			return
		}
		var req GCRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
			fail(w, bad(err))
			return
		}
		tl, ok := manager.Timeline(tid, id)
		if !ok {
			fail(w, fmt.Errorf("%w: %s/%s", tenant.ErrNotFound, tid, id))
			return
		}
		horizon := tl.GCHorizon()
		if req.Horizon != nil {
			horizon = *req.Horizon
		}
		res, err := tl.GC(r.Context(), horizon)
		if err != nil {
			fail(w, err)
			return
		}
		resp := GCResponse{Cutoff: res.Cutoff.String(), Removed: []string{}}
		for _, d := range res.Removed {
			resp.Removed = append(resp.Removed, d.FileName())
		}
		httputils.Reply(w, http.StatusOK, resp)
	})
	mux.HandleFunc("GET /v1/tenant/{tenant}/timeline/{timeline}", func(w http.ResponseWriter, r *http.Request) {
		tid, err := tenantID(r)
		if err != nil {
			fail(w, err)
			return
		}
		id, err := ids.ParseTimelineID(r.PathValue("timeline"))
		if err != nil {
			fail(w, bad(err))
			return
		}
		t, err := manager.Tenant(tid)
		if err != nil {
			fail(w, err)
			return
		}
		tl, ok := t.Timeline(id)
		if !ok {
			fail(w, fmt.Errorf("%w: %s", tenant.ErrNotFound, id))
			return
		}
		httputils.Reply(w, http.StatusOK, info(r.Context(), tid, tl))
	})
	mux.HandleFunc("GET /v1/tenant/{tenant}/timeline/{timeline}/lsn_by_timestamp", func(w http.ResponseWriter, r *http.Request) {
		tl, err := lookup(r, manager)
		if err != nil {
			fail(w, err)
			return
		}
		ts, err := time.Parse(time.RFC3339Nano, r.URL.Query().Get("timestamp"))
		if err != nil {
			fail(w, bad(fmt.Errorf("timestamp: %w", err)))
			return
		}
		if v := r.URL.Query().Get("wait_lsn"); v != "" {
			at, err := lsn.Parse(v)
			if err != nil {
				fail(w, bad(fmt.Errorf("wait_lsn: %w", err)))
				return
			}
			if err := tl.WaitLsn(r.Context(), at); err != nil {
				fail(w, err)
				return
			}
		}
		p, err := waldecode.LsnByTime(r.Context(), tl, ts)
		switch {
		case errors.Is(err, waldecode.ErrNoHistory):
			httputils.Reply(w, http.StatusOK, LsnByTimestampResponse{Msg: err.Error()})
		case err != nil:
			fail(w, err)
		default:
			httputils.Reply(w, http.StatusOK, LsnByTimestampResponse{Found: true, Lsn: p.Lsn.String(), CommitTime: p.Time.UTC().Format(time.RFC3339Nano)})
		}
	})
	return mux
}

func create(r *http.Request, manager *tenantmanager.Manager, tid ids.TenantID, req TimelineCreateRequest) (*timeline.Timeline, error) {
	id, err := ids.ParseTimelineID(req.NewTimelineID)
	if err != nil {
		return nil, bad(err)
	}
	if req.AncestorTimelineID == "" {
		if req.AncestorStartLsn != "" {
			return nil, bad(errors.New("ancestor_start_lsn without ancestor_timeline_id"))
		}
		start, err := lsn.Parse(req.StartLsn)
		if err != nil {
			return nil, bad(err)
		}
		return manager.CreateTimeline(tid, id, start)
	}
	if req.StartLsn != "" {
		return nil, bad(errors.New("start_lsn and ancestor_timeline_id are exclusive"))
	}
	parent, err := ids.ParseTimelineID(req.AncestorTimelineID)
	if err != nil {
		return nil, bad(err)
	}
	at, err := lsn.Parse(req.AncestorStartLsn)
	if err != nil {
		return nil, bad(err)
	}
	return manager.Branch(r.Context(), tid, id, parent, at)
}

func lookup(r *http.Request, manager *tenantmanager.Manager) (*timeline.Timeline, error) {
	tid, err := tenantID(r)
	if err != nil {
		return nil, err
	}
	id, err := ids.ParseTimelineID(r.PathValue("timeline"))
	if err != nil {
		return nil, bad(err)
	}
	t, err := manager.Tenant(tid)
	if err != nil {
		return nil, err
	}
	tl, ok := t.Timeline(id)
	if !ok {
		return nil, fmt.Errorf("%w: %s", tenant.ErrNotFound, id)
	}
	return tl, nil
}

func info(ctx context.Context, tid ids.TenantID, tl *timeline.Timeline) TimelineInfo {
	ti := TimelineInfo{
		TenantID:            tid.String(),
		TimelineID:          tl.ID().String(),
		LastRecordLsn:       tl.LastRecordLsn().String(),
		DiskConsistentLsn:   tl.DiskConsistentLsn().String(),
		RemoteConsistentLsn: tl.RemoteConsistentLsn().String(),
	}
	if a := tl.Ancestor(); a != nil {
		ti.AncestorTimelineID = a.ID().String()
		ti.AncestorLsn = tl.AncestorLsn().String()
	}
	if p, ok, err := waldecode.Oldest(ctx, tl); err == nil && ok {
		ti.OldestCommitTime = p.Time.UTC().Format(time.RFC3339Nano)
	}
	if p, ok, err := waldecode.Latest(ctx, tl); err == nil && ok {
		ti.LastCommitTime = p.Time.UTC().Format(time.RFC3339Nano)
	}
	return ti
}

func tenantID(r *http.Request) (ids.TenantID, error) {
	id, err := ids.ParseTenantID(r.PathValue("tenant"))
	if err != nil {
		return ids.TenantID{}, bad(err)
	}
	return id, nil
}

func bad(err error) error { return fmt.Errorf("%w: %w", errBadRequest, err) }

func fail(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, errBadRequest), errors.Is(err, tenant.ErrBranchPoint):
		code = http.StatusBadRequest
	case errors.Is(err, tenantmanager.ErrNotFound), errors.Is(err, tenant.ErrNotFound):
		code = http.StatusNotFound
	case errors.Is(err, tenantmanager.ErrExists), errors.Is(err, tenant.ErrExists), errors.Is(err, tenant.ErrRootExists), errors.Is(err, tenant.ErrHasChildren):
		code = http.StatusConflict
	case errors.Is(err, tenantmanager.ErrStopped), errors.Is(err, tenant.ErrStopped):
		code = http.StatusServiceUnavailable
	}
	httputils.Fail(w, code, err)
}
