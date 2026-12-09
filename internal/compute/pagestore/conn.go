package pagestore

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ncruces/go-sqlite3"
	"github.com/ncruces/go-sqlite3/ext/fts5"
)

// BusyTimeout is how long a statement waits for another writer before
// failing with SQLITE_BUSY. It outlasts the Hrana transaction timeout, so a
// writer waits out an abandoned transaction instead of failing.
const BusyTimeout = 15 * time.Second

// Pragmas a client may read but not set: setting them changes state the
// server owns.
var queryPragmas = set("table_info", "table_xinfo", "table_list", "index_list",
	"index_info", "index_xinfo", "foreign_key_list", "foreign_key_check",
	"integrity_check", "quick_check", "collation_list", "function_list",
	"module_list", "pragma_list", "compile_options", "database_list",
	"data_version", "page_count", "page_size", "freelist_count", "encoding",
	"schema_version", "journal_mode", "auto_vacuum", "query_only",
	"foreign_keys", "defer_foreign_keys", "recursive_triggers",
	"ignore_check_constraints", "user_version", "application_id")

// Pragmas whose argument names a table, index or schema rather than a value.
var argPragmas = set("table_info", "table_xinfo", "table_list", "index_list",
	"index_info", "index_xinfo", "foreign_key_list", "foreign_key_check",
	"integrity_check", "quick_check")

// Pragmas a client may set. The per-connection ones are reset by
// ResetConn before a pooled connection serves someone else.
var settablePragmas = set("foreign_keys", "defer_foreign_keys",
	"recursive_triggers", "ignore_check_constraints", "user_version",
	"application_id", "optimize", "analysis_limit", "incremental_vacuum")

func set(names ...string) map[string]bool {
	m := make(map[string]bool, len(names))
	for _, n := range names {
		m[n] = true
	}
	return m
}

// connPragmas are the per-connection settings a client may change and
// ResetConn restores.
var connPragmas = []string{"query_only", "foreign_keys", "defer_foreign_keys", "recursive_triggers", "ignore_check_constraints"}

type connState struct {
	internal atomic.Bool
	reset    string // restores connPragmas to their values when the connection opened
}

var states sync.Map // *sqlite3.Conn -> *connState

// SetupConn prepares a connection for client SQL: FTS5, a busy timeout, and
// an authorizer that refuses ATTACH and pragmas that would change
// connection-wide or file-wide state (journal_mode=WAL bricks a branch,
// cache_size grows the shared server, query_only leaks to other clients).
func SetupConn(c *sqlite3.Conn) error {
	if err := fts5.Register(c); err != nil {
		return err
	}
	if err := c.BusyTimeout(BusyTimeout); err != nil {
		return err
	}
	st := &connState{}
	for _, p := range connPragmas {
		stmt, _, err := c.Prepare("PRAGMA " + p)
		if err != nil {
			return err
		}
		v := 0
		if stmt.Step() {
			v = stmt.ColumnInt(0)
		}
		stmt.Close()
		st.reset += fmt.Sprintf("PRAGMA %s = %d; ", p, v)
	}
	states.Store(c, st)
	return c.SetAuthorizer(st.authorize)
}

// ForgetConn drops what SetupConn kept for a closed connection.
func ForgetConn(c *sqlite3.Conn) error {
	states.Delete(c)
	return nil
}

// Internal runs f with server-only pragmas allowed on c.
func Internal(c *sqlite3.Conn, f func() error) error {
	v, ok := states.Load(c)
	if !ok {
		return f()
	}
	st := v.(*connState)
	st.internal.Store(true)
	defer st.internal.Store(false)
	return f()
}

// ResetConn puts per-connection settings back to their defaults before a
// pooled connection serves another client. It reports false when the
// connection holds state a reset can't clear (temp tables, an attached
// temporary database), so the caller discards it.
func ResetConn(c *sqlite3.Conn) bool {
	v, ok := states.Load(c)
	if !ok {
		return false
	}
	reset := v.(*connState).reset
	if err := Internal(c, func() error { return c.Exec(reset) }); err != nil {
		return false
	}
	stmt, _, err := c.Prepare("SELECT (SELECT count(*) FROM temp.sqlite_master) + (SELECT count(*) FROM pragma_database_list WHERE name NOT IN ('main', 'temp'))")
	if err != nil {
		return false
	}
	defer stmt.Close()
	return stmt.Step() && stmt.ColumnInt64(0) == 0
}

func (st *connState) authorize(action sqlite3.AuthorizerActionCode, name3rd, name4th, schema, inner string) sqlite3.AuthorizerReturnCode {
	switch action {
	case sqlite3.AUTH_ATTACH:
		// An empty filename is a private temporary database: VACUUM uses
		// one. Any other filename reaches outside this database.
		if name3rd == "" {
			return sqlite3.AUTH_OK
		}
		return sqlite3.AUTH_DENY
	case sqlite3.AUTH_PRAGMA:
		name := strings.ToLower(name3rd)
		if st.internal.Load() || settablePragmas[name] || argPragmas[name] || queryPragmas[name] && name4th == "" {
			return sqlite3.AUTH_OK
		}
		return sqlite3.AUTH_DENY
	}
	return sqlite3.AUTH_OK
}
