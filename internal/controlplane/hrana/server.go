package hrana

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/ncruces/go-sqlite3"

	"github.com/Fadil-Tao/naon/internal/compute/pagestore"
	"github.com/Fadil-Tao/naon/internal/compute/proposer"
	"github.com/Fadil-Tao/naon/internal/controlplane"
	"github.com/Fadil-Tao/naon/internal/httputils"
	"github.com/Fadil-Tao/naon/internal/lsn"
)

const (
	LsnHeader        = "Naon-Lsn"
	AtLsnHeader      = "Naon-At-Lsn"
	AtTimeHeader     = "Naon-At-Time"
	CommitTimeHeader = "Naon-Commit-Time"
	maxBody          = 16 << 20
)

type Config struct {
	Domains     []string
	TxTimeout   time.Duration
	IdleTimeout time.Duration
}

func DefaultConfig() Config {
	return Config{Domains: []string{"localhost"}, TxTimeout: 10 * time.Second, IdleTimeout: 5 * time.Minute}
}

type Server struct {
	cfg      Config
	cp       *controlplane.ControlPlane
	computes *controlplane.Computes

	mu      sync.Mutex
	streams map[string]*stream
	closed  bool
}

type stream struct {
	db, branch string
	session    *controlplane.Session
	conn       *sql.Conn
	sqls       map[int32]string
	timer      *time.Timer
	broken     bool
}

func New(cp *controlplane.ControlPlane, computes *controlplane.Computes, cfg Config) *Server {
	return &Server{cfg: cfg, cp: cp, computes: computes, streams: map[string]*stream{}}
}

func Route(host string, domains []string) (db, branch string, ok bool) {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	for _, d := range domains {
		label, found := strings.CutSuffix(host, "."+strings.ToLower(d))
		if !found || label == "" || strings.Contains(label, ".") {
			continue
		}
		branch, db, found = strings.Cut(label, "--")
		if !found {
			return label, controlplane.DefaultBranch, true
		}
		if branch == "" || db == "" {
			return "", "", false
		}
		return db, branch, true
	}
	return "", "", false
}

func (s *Server) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		db, branch, ok := Route(r.Host, s.cfg.Domains)
		if !ok {
			next.ServeHTTP(w, r)
			return
		}
		switch {
		case r.URL.Path == "/v2" && r.Method == http.MethodGet:
			w.Header().Set("Content-Type", "text/plain")
			fmt.Fprintln(w, "naon: hrana over http v2")
		case r.URL.Path == "/v2/pipeline" && r.Method == http.MethodPost:
			s.observe(db, branch, w, func(w http.ResponseWriter) {
				if !s.cp.CanQuery(db, controlplane.Bearer(r)) {
					w.Header().Set("WWW-Authenticate", "Bearer")
					fail(w, http.StatusUnauthorized, protoError("UNAUTHORIZED", "missing or wrong token for database %s", db))
					return
				}
				s.pipeline(w, r, db, branch)
			})
		default:
			fail(w, http.StatusNotFound, protoError("NOT_FOUND", "%s %s is not served here", r.Method, r.URL.Path))
		}
	})
}

func fail(w http.ResponseWriter, code int, e *Error) {
	httputils.Reply(w, code, e)
}

// serverError carries a code a client can act on for the errors it can
// cause; @libsql/client shows the code next to the message.
func serverError(err error) *Error {
	e := &Error{Message: err.Error()}
	switch {
	case errors.Is(err, controlplane.ErrNoDatabase), errors.Is(err, controlplane.ErrNoBranch):
		e.Code = "NAMESPACE_NOT_FOUND"
	case errors.Is(err, controlplane.ErrNoHistory):
		e.Code = "NO_HISTORY"
	}
	return e
}

func status(err error) int {
	switch {
	case errors.Is(err, controlplane.ErrNoDatabase), errors.Is(err, controlplane.ErrNoBranch), errors.Is(err, controlplane.ErrNoHistory):
		return http.StatusNotFound
	case errors.Is(err, controlplane.ErrClosed), errors.Is(err, proposer.ErrNoQuorum), errors.Is(err, context.DeadlineExceeded):
		return http.StatusServiceUnavailable
	}
	return http.StatusInternalServerError
}

func (s *Server) pipeline(w http.ResponseWriter, r *http.Request, db, branch string) {
	var req PipelineRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody)).Decode(&req); err != nil {
		fail(w, http.StatusBadRequest, protoError("PROTO_ERROR", "bad pipeline request: %v", err))
		return
	}
	if at, atTime := r.Header.Get(AtLsnHeader), r.Header.Get(AtTimeHeader); at != "" || atTime != "" {
		s.readAt(w, r, db, branch, at, atTime, req)
		return
	}
	st, err := s.take(req.Baton, db, branch)
	if err != nil {
		fail(w, http.StatusBadRequest, err.(*Error))
		return
	}
	ctx := r.Context()
	if st.conn == nil {
		sess, err := s.computes.Writer(db, branch)
		if err != nil {
			release(st)
			fail(w, status(err), serverError(err))
			return
		}
		conn, err := sess.DB.Conn(ctx)
		if err != nil {
			release(st)
			fail(w, http.StatusServiceUnavailable, &Error{Message: err.Error()})
			return
		}
		st.session, st.conn = sess, conn
	}

	results, closing, auto, err := run(ctx, st.conn, st.sqls, req.Requests)
	countErrors(db, results)
	if err != nil {
		st.broken = true
	}
	if st.session.Err() != nil {
		st.broken = true
	}
	w.Header().Set(LsnHeader, st.session.Lsn().String())
	if err != nil && results == nil {
		release(st)
		fail(w, http.StatusServiceUnavailable, &Error{Message: err.Error()})
		return
	}
	if closing || auto || st.broken {
		release(st)
	}
	resp := PipelineResponse{Results: results}
	if closing {
		release(st)
	} else {
		baton := s.put(st)
		resp.Baton = &baton
	}
	httputils.Reply(w, http.StatusOK, resp)
}

// readAt runs read-only at a past point: an LSN, or the last commit at or
// before a time, which is resolved here and reported back with its LSN.
func (s *Server) readAt(w http.ResponseWriter, r *http.Request, db, branch, at, atTime string, req PipelineRequest) {
	if req.Baton != nil {
		fail(w, http.StatusBadRequest, protoError("ARGS_INVALID", "%s and %s requests cannot use a baton", AtLsnHeader, AtTimeHeader))
		return
	}
	if at != "" && atTime != "" {
		fail(w, http.StatusBadRequest, protoError("ARGS_INVALID", "send %s or %s, not both", AtLsnHeader, AtTimeHeader))
		return
	}
	var point lsn.Lsn
	var err error
	if at != "" {
		if point, err = lsn.Parse(at); err != nil {
			fail(w, http.StatusBadRequest, protoError("ARGS_INVALID", "%s: %v", AtLsnHeader, err))
			return
		}
	} else {
		ts, terr := time.Parse(time.RFC3339Nano, atTime)
		if terr != nil {
			fail(w, http.StatusBadRequest, protoError("ARGS_INVALID", "%s: want an RFC 3339 time: %v", AtTimeHeader, terr))
			return
		}
		var when time.Time
		if point, when, err = s.cp.LsnAt(r.Context(), db, branch, ts); err != nil {
			fail(w, status(err), serverError(err))
			return
		}
		w.Header().Set(CommitTimeHeader, when.UTC().Format(time.RFC3339Nano))
	}
	sess, err := s.cp.OpenReader(db, branch, point)
	if err != nil {
		fail(w, status(err), serverError(err))
		return
	}
	defer sess.Close()
	conn, err := sess.DB.Conn(r.Context())
	if err != nil {
		fail(w, http.StatusServiceUnavailable, &Error{Message: err.Error()})
		return
	}
	defer conn.Close()
	results, _, _, err := run(r.Context(), conn, map[int32]string{}, req.Requests)
	countErrors(db, results)
	if err != nil && results == nil {
		fail(w, http.StatusServiceUnavailable, &Error{Message: err.Error()})
		return
	}
	w.Header().Set(LsnHeader, point.String())
	httputils.Reply(w, http.StatusOK, PipelineResponse{Results: results})
}

func run(ctx context.Context, conn *sql.Conn, sqls map[int32]string, reqs []StreamRequest) (results []StreamResult, closing, auto bool, err error) {
	err = conn.Raw(func(dc any) error {
		raw, ok := dc.(interface{ Raw() *sqlite3.Conn })
		if !ok {
			return fmt.Errorf("hrana: driver connection %T has no raw sqlite access", dc)
		}
		c := raw.Raw()
		old := c.SetInterrupt(ctx)
		defer c.SetInterrupt(old)
		sess := &session{conn: c, sqls: sqls}
		results = make([]StreamResult, 0, len(reqs))
		for _, req := range reqs {
			if closing {
				results = append(results, StreamResult{Type: "error", Error: protoError("STREAM_CLOSED", "request after close")})
				continue
			}
			resp, err := sess.handle(req)
			endReadOnly(c)
			if err != nil {
				results = append(results, StreamResult{Type: "error", Error: errorOf(err)})
				continue
			}
			if req.Type == "close" {
				closing = true
			}
			results = append(results, StreamResult{Type: "ok", Response: resp})
		}
		if closing && !c.GetAutocommit() {
			c.Exec("ROLLBACK")
		}
		auto = c.GetAutocommit()
		return nil
	})
	return results, closing, auto, err
}

func release(st *stream) {
	if st.conn == nil {
		return
	}
	// The connection goes back to the branch's pool: roll back what the
	// stream left open and reset its settings, or drop it if it holds state
	// a reset can't clear.
	st.conn.Raw(func(dc any) error {
		raw, ok := dc.(interface{ Raw() *sqlite3.Conn })
		if !ok {
			return driver.ErrBadConn
		}
		c := raw.Raw()
		if !c.GetAutocommit() {
			c.Exec("ROLLBACK")
		}
		if !pagestore.ResetConn(c) {
			return driver.ErrBadConn
		}
		return nil
	})
	st.conn.Close()
	st.conn = nil
}

func (s *Server) take(baton *string, db, branch string) (*stream, error) {
	if baton == nil {
		return &stream{db: db, branch: branch, sqls: map[int32]string{}}, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.streams[*baton]
	if !ok {
		return nil, protoError("STREAM_EXPIRED", "unknown or expired baton, the stream and any open transaction are gone")
	}
	delete(s.streams, *baton)
	st.timer.Stop()
	if st.db != db || st.branch != branch {
		release(st)
		return nil, protoError("ARGS_INVALID", "baton belongs to another database or branch")
	}
	if st.broken {
		release(st)
		return nil, protoError("STREAM_BROKEN", "stream broke after a failed commit, start a new one")
	}
	return st, nil
}

func (s *Server) put(st *stream) string {
	b := make([]byte, 16)
	rand.Read(b)
	baton := hex.EncodeToString(b)
	timeout := s.cfg.IdleTimeout
	if st.conn != nil {
		timeout = s.cfg.TxTimeout
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		release(st)
		return baton
	}
	s.streams[baton] = st
	st.timer = time.AfterFunc(timeout, func() { s.expire(baton, st) })
	return baton
}

func (s *Server) expire(baton string, st *stream) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.streams[baton] != st {
		return
	}
	delete(s.streams, baton)
	release(st)
}

func (s *Server) Streams() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.streams)
}

// OpenTransactions counts streams that hold a transaction open between
// requests.
func (s *Server) OpenTransactions() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, st := range s.streams {
		if st.conn != nil {
			n++
		}
	}
	return n
}

func (s *Server) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for baton, st := range s.streams {
		st.timer.Stop()
		delete(s.streams, baton)
		release(st)
	}
}
