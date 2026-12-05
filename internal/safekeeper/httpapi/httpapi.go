package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/Fadil-Tao/naon/internal/httputils"
	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/safekeeper/acceptor"
	"github.com/Fadil-Tao/naon/internal/safekeeper/controlfile"
	"github.com/Fadil-Tao/naon/internal/safekeeper/server"
)

type CreateRequest struct {
	StartLsn    string `json:"start_lsn"`
	SegmentSize uint64 `json:"segment_size"`
}

type TermLsn struct {
	Term uint64 `json:"term"`
	Lsn  string `json:"lsn"`
}

type TimelineStatus struct {
	TenantID            string    `json:"tenant_id"`
	TimelineID          string    `json:"timeline_id"`
	Term                uint64    `json:"term"`
	FlushLsn            string    `json:"flush_lsn"`
	CommitLsn           string    `json:"commit_lsn"`
	RemoteConsistentLsn string    `json:"remote_consistent_lsn"`
	LocalStartLsn       string    `json:"local_start_lsn"`
	TimelineStartLsn    string    `json:"timeline_start_lsn"`
	TermHistory         []TermLsn `json:"term_history"`
}

var errBadRequest = errors.New("bad request")

func Handler(s *server.Server) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/tenant/{tenant}/timeline/{timeline}", func(w http.ResponseWriter, r *http.Request) {
		tenant, tl, err := pathIDs(r)
		if err != nil {
			fail(w, err)
			return
		}
		var req CreateRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			fail(w, fmt.Errorf("%w: %w", errBadRequest, err))
			return
		}
		start, err := lsn.Parse(req.StartLsn)
		if err != nil {
			fail(w, fmt.Errorf("%w: %w", errBadRequest, err))
			return
		}
		if err := s.CreateTimeline(tenant, tl, start, req.SegmentSize); err != nil {
			fail(w, err)
			return
		}
		status(w, s, tenant, tl, http.StatusCreated)
	})
	mux.HandleFunc("DELETE /v1/tenant/{tenant}/timeline/{timeline}", func(w http.ResponseWriter, r *http.Request) {
		tenant, tl, err := pathIDs(r)
		if err != nil {
			fail(w, err)
			return
		}
		if err := s.DeleteTimeline(tenant, tl); err != nil {
			fail(w, err)
			return
		}
		httputils.Reply(w, http.StatusOK, struct{}{})
	})
	mux.HandleFunc("DELETE /v1/tenant/{tenant}", func(w http.ResponseWriter, r *http.Request) {
		tenant, err := ids.ParseTenantID(r.PathValue("tenant"))
		if err != nil {
			fail(w, fmt.Errorf("%w: %w", errBadRequest, err))
			return
		}
		if err := s.DeleteTenant(tenant); err != nil {
			fail(w, err)
			return
		}
		httputils.Reply(w, http.StatusOK, struct{}{})
	})
	mux.HandleFunc("GET /v1/tenant/{tenant}/timeline/{timeline}", func(w http.ResponseWriter, r *http.Request) {
		tenant, tl, err := pathIDs(r)
		if err != nil {
			fail(w, err)
			return
		}
		status(w, s, tenant, tl, http.StatusOK)
	})
	return mux
}

func pathIDs(r *http.Request) (ids.TenantID, ids.TimelineID, error) {
	tenant, err := ids.ParseTenantID(r.PathValue("tenant"))
	if err != nil {
		return ids.TenantID{}, ids.TimelineID{}, fmt.Errorf("%w: %w", errBadRequest, err)
	}
	tl, err := ids.ParseTimelineID(r.PathValue("timeline"))
	if err != nil {
		return ids.TenantID{}, ids.TimelineID{}, fmt.Errorf("%w: %w", errBadRequest, err)
	}
	return tenant, tl, nil
}

func status(w http.ResponseWriter, s *server.Server, tenant ids.TenantID, tl ids.TimelineID, code int) {
	st, err := s.Status(tenant, tl)
	if err != nil {
		fail(w, err)
		return
	}
	hist := make([]TermLsn, len(st.TermHistory))
	for i, e := range st.TermHistory {
		hist[i] = TermLsn{Term: e.Term, Lsn: e.Lsn.String()}
	}
	httputils.Reply(w, code, TimelineStatus{
		TenantID:            tenant.String(),
		TimelineID:          tl.String(),
		Term:                st.Term,
		FlushLsn:            st.FlushLsn.String(),
		CommitLsn:           st.CommitLsn.String(),
		RemoteConsistentLsn: st.RemoteConsistentLsn.String(),
		LocalStartLsn:       st.LocalStartLsn.String(),
		TimelineStartLsn:    st.TimelineStartLsn.String(),
		TermHistory:         hist,
	})
}

func fail(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, errBadRequest), errors.Is(err, controlfile.ErrInvalid):
		code = http.StatusBadRequest
	case errors.Is(err, server.ErrNoTimeline), errors.Is(err, server.ErrNoTenant):
		code = http.StatusNotFound
	case errors.Is(err, acceptor.ErrExists):
		code = http.StatusConflict
	case errors.Is(err, server.ErrClosed):
		code = http.StatusServiceUnavailable
	}
	httputils.Fail(w, code, err)
}
