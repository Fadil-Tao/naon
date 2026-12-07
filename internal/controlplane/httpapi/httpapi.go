package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"time"

	"github.com/Fadil-Tao/naon/internal/compute/proposer"
	"github.com/Fadil-Tao/naon/internal/controlplane"
	"github.com/Fadil-Tao/naon/internal/httputils"
	"github.com/Fadil-Tao/naon/internal/lsn"
)

const maxBody = 16 << 20

type CreateDatabaseRequest struct {
	Name string `json:"name"`
}

type DatabaseInfo struct {
	Name     string       `json:"name"`
	Token    string       `json:"token,omitempty"`
	Tenant   string       `json:"tenant"`
	Deleting bool         `json:"deleting,omitempty"`
	Branches []BranchInfo `json:"branches"`
}

type CreateBranchRequest struct {
	Name string `json:"name"`
	From string `json:"from,omitempty"`
	At   string `json:"at,omitempty"`
}

type BranchInfo struct {
	Name     string `json:"name"`
	Parent   string `json:"parent,omitempty"`
	Timeline string `json:"timeline"`
	Lsn      string `json:"lsn"`
	Deleting bool   `json:"deleting,omitempty"`
}

type BranchStatus struct {
	Name                string `json:"name"`
	Parent              string `json:"parent,omitempty"`
	Timeline            string `json:"timeline"`
	BranchLsn           string `json:"branch_lsn"`
	Deleting            bool   `json:"deleting,omitempty"`
	LastRecordLsn       string `json:"last_record_lsn,omitempty"`
	DiskConsistentLsn   string `json:"disk_consistent_lsn,omitempty"`
	RemoteConsistentLsn string `json:"remote_consistent_lsn,omitempty"`
	CommitLsn           string `json:"commit_lsn,omitempty"`
	SafekeepersUp       int    `json:"safekeepers_up"`
	Safekeepers         int    `json:"safekeepers"`
	OldestCommitTime    string `json:"oldest_commit_time,omitempty"`
	LastCommitTime      string `json:"last_commit_time,omitempty"`
	Error               string `json:"error,omitempty"`
}

type TokenResponse struct {
	Token string `json:"token"`
}

type GCRequest struct {
	Horizon *uint64 `json:"horizon,omitempty"`
}

type GCResponse struct {
	Cutoff  string   `json:"cutoff"`
	Removed []string `json:"removed"`
}

var (
	errBadRequest = errors.New("bad request")
)

func Handler(cp *controlplane.ControlPlane, computes *controlplane.Computes) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/databases", func(w http.ResponseWriter, r *http.Request) {
		dbs := cp.Databases()
		list := []DatabaseInfo{}
		for _, name := range slices.Sorted(maps.Keys(dbs)) {
			list = append(list, databaseInfo(name, dbs[name]))
		}
		httputils.Reply(w, http.StatusOK, list)
	})
	mux.HandleFunc("POST /v1/databases", func(w http.ResponseWriter, r *http.Request) {
		var req CreateDatabaseRequest
		if err := decode(w, r, &req); err != nil {
			fail(w, err)
			return
		}
		d, token, err := cp.CreateDatabase(r.Context(), req.Name)
		if err != nil {
			fail(w, err)
			return
		}
		info := databaseInfo(req.Name, d)
		info.Token = token
		httputils.Reply(w, http.StatusCreated, info)
	})
	mux.HandleFunc("DELETE /v1/databases/{db}", func(w http.ResponseWriter, r *http.Request) {
		db := r.PathValue("db")
		if err := cp.DropDatabase(r.Context(), db, func(b string) { computes.Drop(db, b) }); err != nil {
			fail(w, err)
			return
		}
		httputils.Reply(w, http.StatusOK, struct{}{})
	})
	mux.HandleFunc("POST /v1/databases/{db}/token", func(w http.ResponseWriter, r *http.Request) {
		token, err := cp.RotateToken(r.PathValue("db"))
		if err != nil {
			fail(w, err)
			return
		}
		httputils.Reply(w, http.StatusOK, TokenResponse{Token: token})
	})
	mux.HandleFunc("GET /v1/databases/{db}", func(w http.ResponseWriter, r *http.Request) {
		sts, err := cp.Status(r.Context(), r.PathValue("db"))
		if err != nil {
			fail(w, err)
			return
		}
		out := []BranchStatus{}
		for _, st := range sts {
			bs := BranchStatus{
				Name: st.Name, Parent: st.Parent, Timeline: st.Timeline, BranchLsn: st.BranchLsn, Deleting: st.Deleting,
				LastRecordLsn: st.LastRecordLsn, DiskConsistentLsn: st.DiskConsistentLsn, RemoteConsistentLsn: st.RemoteConsistentLsn,
				CommitLsn: st.CommitLsn, SafekeepersUp: st.SafekeepersUp, Safekeepers: len(cp.Config().Safekeepers),
				OldestCommitTime: st.OldestCommitTime, LastCommitTime: st.LastCommitTime,
			}
			if st.Err != nil {
				bs.Error = st.Err.Error()
			}
			out = append(out, bs)
		}
		httputils.Reply(w, http.StatusOK, out)
	})
	mux.HandleFunc("POST /v1/databases/{db}/branches", func(w http.ResponseWriter, r *http.Request) {
		var req CreateBranchRequest
		if err := decode(w, r, &req); err != nil {
			fail(w, err)
			return
		}
		if req.From == "" {
			req.From = controlplane.DefaultBranch
		}
		at, err := branchPoint(r, cp, r.PathValue("db"), req)
		if err != nil {
			fail(w, err)
			return
		}
		b, err := cp.Branch(r.Context(), r.PathValue("db"), req.Name, req.From, at)
		if err != nil {
			fail(w, err)
			return
		}
		httputils.Reply(w, http.StatusCreated, BranchInfo{Name: req.Name, Parent: b.Parent, Timeline: b.Timeline, Lsn: b.Lsn})
	})
	mux.HandleFunc("DELETE /v1/databases/{db}/branches/{branch}", func(w http.ResponseWriter, r *http.Request) {
		db, branch := r.PathValue("db"), r.PathValue("branch")
		if err := cp.DeleteBranch(r.Context(), db, branch, func() { computes.Drop(db, branch) }); err != nil {
			fail(w, err)
			return
		}
		httputils.Reply(w, http.StatusOK, struct{}{})
	})
	mux.HandleFunc("POST /v1/databases/{db}/branches/{branch}/gc", func(w http.ResponseWriter, r *http.Request) {
		var req GCRequest
		if err := decode(w, r, &req); err != nil && !errors.Is(err, io.EOF) {
			fail(w, err)
			return
		}
		res, err := cp.GC(r.Context(), r.PathValue("db"), r.PathValue("branch"), req.Horizon)
		if err != nil {
			fail(w, err)
			return
		}
		httputils.Reply(w, http.StatusOK, GCResponse{Cutoff: res.Cutoff, Removed: res.Removed})
	})
	return admin(cp, mux)
}

var errUnauthorized = errors.New("admin token required")

func admin(cp *controlplane.ControlPlane, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !cp.IsAdmin(controlplane.Bearer(r)) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			httputils.Fail(w, http.StatusUnauthorized, errUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// branchPoint reads req.At as an LSN, or as an RFC 3339 time resolved to the
// parent's last commit at or before it. Empty means the parent's latest.
func branchPoint(r *http.Request, cp *controlplane.ControlPlane, db string, req CreateBranchRequest) (lsn.Lsn, error) {
	if req.At == "" {
		return 0, nil
	}
	if at, err := lsn.Parse(req.At); err == nil {
		return at, nil
	}
	ts, err := time.Parse(time.RFC3339Nano, req.At)
	if err != nil {
		return 0, fmt.Errorf("%w: at: want an LSN like 0/4220 or an RFC 3339 time, got %q", errBadRequest, req.At)
	}
	at, _, err := cp.LsnAt(r.Context(), db, req.From, ts)
	return at, err
}

func databaseInfo(name string, d controlplane.Database) DatabaseInfo {
	info := DatabaseInfo{Name: name, Tenant: d.Tenant, Deleting: d.Deleting, Branches: []BranchInfo{}}
	for _, b := range slices.Sorted(maps.Keys(d.Branches)) {
		br := d.Branches[b]
		info.Branches = append(info.Branches, BranchInfo{Name: b, Parent: br.Parent, Timeline: br.Timeline, Lsn: br.Lsn, Deleting: br.Deleting})
	}
	return info
}

func decode(w http.ResponseWriter, r *http.Request, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.UseNumber()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("%w: %w", errBadRequest, err)
	}
	return nil
}

func fail(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, controlplane.ErrClosed), errors.Is(err, proposer.ErrNoQuorum):
		code = http.StatusServiceUnavailable
	case errors.Is(err, controlplane.ErrNoDatabase), errors.Is(err, controlplane.ErrNoBranch), errors.Is(err, controlplane.ErrNoHistory):
		code = http.StatusNotFound
	case errors.Is(err, controlplane.ErrExists), errors.Is(err, controlplane.ErrHasChildren), errors.Is(err, controlplane.ErrDropping):
		code = http.StatusConflict
	case errors.Is(err, errBadRequest), errors.Is(err, controlplane.ErrMainBranch),
		errors.Is(err, controlplane.ErrBadName), errors.Is(err, controlplane.ErrUnaligned):
		code = http.StatusBadRequest
	case errors.Is(err, controlplane.ErrService):
		code = http.StatusBadGateway
	}
	httputils.Fail(w, code, err)
}
