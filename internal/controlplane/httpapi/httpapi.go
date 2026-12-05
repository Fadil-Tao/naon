package httpapi

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"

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

type Statement struct {
	SQL  string `json:"sql"`
	Args []any  `json:"args,omitempty"`
}

type Result struct {
	Columns []string `json:"columns"`
	Rows    [][]any  `json:"rows"`
}

type QueryResponse struct {
	Result
	Lsn string `json:"lsn"`
}

type BatchRequest struct {
	Statements []Statement `json:"statements"`
}

type BatchResponse struct {
	Results []Result `json:"results"`
	Lsn     string   `json:"lsn"`
}

type Blob []byte

func (b Blob) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string][]byte{"base64": b})
}

var (
	errBadRequest = errors.New("bad request")
	errSQL        = errors.New("sql")
	errCompute    = errors.New("compute restarted after a failed commit, retry")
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
		var at lsn.Lsn
		if req.At != "" {
			var err error
			if at, err = lsn.Parse(req.At); err != nil {
				fail(w, fmt.Errorf("%w: at: %w", errBadRequest, err))
				return
			}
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
	mux.HandleFunc("POST /v1/databases/{db}/branches/{branch}/query", func(w http.ResponseWriter, r *http.Request) {
		var req Statement
		if err := decode(w, r, &req); err != nil {
			fail(w, err)
			return
		}
		results, at, err := run(r, cp, computes, []Statement{req})
		if err != nil {
			fail(w, err)
			return
		}
		httputils.Reply(w, http.StatusOK, QueryResponse{Result: results[0], Lsn: at})
	})
	mux.HandleFunc("POST /v1/databases/{db}/branches/{branch}/batch", func(w http.ResponseWriter, r *http.Request) {
		var req BatchRequest
		if err := decode(w, r, &req); err != nil {
			fail(w, err)
			return
		}
		if len(req.Statements) == 0 {
			fail(w, fmt.Errorf("%w: no statements", errBadRequest))
			return
		}
		results, at, err := run(r, cp, computes, req.Statements)
		if err != nil {
			fail(w, err)
			return
		}
		httputils.Reply(w, http.StatusOK, BatchResponse{Results: results, Lsn: at})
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

func databaseInfo(name string, d controlplane.Database) DatabaseInfo {
	info := DatabaseInfo{Name: name, Tenant: d.Tenant, Deleting: d.Deleting, Branches: []BranchInfo{}}
	for _, b := range slices.Sorted(maps.Keys(d.Branches)) {
		br := d.Branches[b]
		info.Branches = append(info.Branches, BranchInfo{Name: b, Parent: br.Parent, Timeline: br.Timeline, Lsn: br.Lsn, Deleting: br.Deleting})
	}
	return info
}

func run(r *http.Request, cp *controlplane.ControlPlane, computes *controlplane.Computes, stmts []Statement) ([]Result, string, error) {
	db, branch := r.PathValue("db"), r.PathValue("branch")
	var s *controlplane.Session
	if q := r.URL.Query().Get("at"); q != "" {
		at, err := lsn.Parse(q)
		if err != nil {
			return nil, "", fmt.Errorf("%w: at: %w", errBadRequest, err)
		}
		if s, err = cp.OpenReader(db, branch, at); err != nil {
			return nil, "", err
		}
		defer s.Close()
	} else {
		var err error
		if s, err = computes.Writer(db, branch); err != nil {
			return nil, "", err
		}
	}
	results, err := execute(r.Context(), s.DB, stmts)
	if err != nil {
		if s.Err() != nil {
			return nil, "", fmt.Errorf("%w: %w", errCompute, err)
		}
		return nil, "", err
	}
	return results, s.Lsn().String(), nil
}

func execute(ctx context.Context, db *sql.DB, stmts []Statement) ([]Result, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	results := make([]Result, 0, len(stmts))
	for i, st := range stmts {
		res, err := query(ctx, tx, st)
		if err != nil {
			if len(stmts) > 1 {
				return nil, fmt.Errorf("statement %d: %w", i+1, err)
			}
			return nil, err
		}
		results = append(results, res)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("%w: commit: %w", errSQL, err)
	}
	return results, nil
}

func query(ctx context.Context, tx *sql.Tx, st Statement) (Result, error) {
	if st.SQL == "" {
		return Result{}, fmt.Errorf("%w: empty sql", errBadRequest)
	}
	args := make([]any, len(st.Args))
	for i, a := range st.Args {
		v, err := arg(a)
		if err != nil {
			return Result{}, fmt.Errorf("%w: args[%d]: %w", errBadRequest, i, err)
		}
		args[i] = v
	}
	rows, err := tx.QueryContext(ctx, st.SQL, args...)
	if err != nil {
		return Result{}, fmt.Errorf("%w: %w", errSQL, err)
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return Result{}, fmt.Errorf("%w: %w", errSQL, err)
	}
	res := Result{Columns: cols, Rows: [][]any{}}
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return Result{}, fmt.Errorf("%w: %w", errSQL, err)
		}
		for i, v := range vals {
			if b, ok := v.([]byte); ok {
				vals[i] = Blob(b)
			}
		}
		res.Rows = append(res.Rows, vals)
	}
	if err := rows.Err(); err != nil {
		return Result{}, fmt.Errorf("%w: %w", errSQL, err)
	}
	return res, nil
}

func arg(v any) (any, error) {
	switch x := v.(type) {
	case nil, string, bool:
		return x, nil
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return i, nil
		}
		return x.Float64()
	case map[string]any:
		if s, ok := x["base64"].(string); ok && len(x) == 1 {
			return base64.StdEncoding.DecodeString(s)
		}
	}
	return nil, fmt.Errorf("unsupported value %v, want null, bool, number, string or {\"base64\": ...}", v)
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
	case errors.Is(err, errCompute), errors.Is(err, controlplane.ErrClosed), errors.Is(err, proposer.ErrNoQuorum):
		code = http.StatusServiceUnavailable
	case errors.Is(err, controlplane.ErrNoDatabase), errors.Is(err, controlplane.ErrNoBranch):
		code = http.StatusNotFound
	case errors.Is(err, controlplane.ErrExists), errors.Is(err, controlplane.ErrHasChildren), errors.Is(err, controlplane.ErrDropping):
		code = http.StatusConflict
	case errors.Is(err, errBadRequest), errors.Is(err, errSQL), errors.Is(err, controlplane.ErrMainBranch),
		errors.Is(err, controlplane.ErrBadName), errors.Is(err, controlplane.ErrUnaligned):
		code = http.StatusBadRequest
	case errors.Is(err, controlplane.ErrService):
		code = http.StatusBadGateway
	}
	httputils.Fail(w, code, err)
}
