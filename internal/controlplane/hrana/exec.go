package hrana

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/ncruces/go-sqlite3"

	"github.com/Fadil-Tao/naon/internal/compute/pagestore"
)

var errorNames = map[sqlite3.ErrorCode]string{
	1: "ERROR", 2: "INTERNAL", 3: "PERM", 4: "ABORT", 5: "BUSY", 6: "LOCKED", 7: "NOMEM",
	8: "READONLY", 9: "INTERRUPT", 10: "IOERR", 11: "CORRUPT", 12: "NOTFOUND", 13: "FULL",
	14: "CANTOPEN", 15: "PROTOCOL", 16: "EMPTY", 17: "SCHEMA", 18: "TOOBIG", 19: "CONSTRAINT",
	20: "MISMATCH", 21: "MISUSE", 22: "NOLFS", 23: "AUTH", 24: "FORMAT", 25: "RANGE", 26: "NOTADB",
}

type session struct {
	conn *sqlite3.Conn
	sqls map[int32]string
}

func errorOf(err error) *Error {
	var e *Error
	if errors.As(err, &e) {
		return e
	}
	var se *sqlite3.Error
	var xc sqlite3.ExtendedErrorCode // a plain sqlite3.ErrorCode converts to this too
	switch {
	case errors.As(err, &se):
		return sqliteError(se.Code(), se.Error())
	case errors.As(err, &xc):
		return sqliteError(xc.Code(), xc.Error())
	}
	return &Error{Message: err.Error()}
}

func sqliteError(c sqlite3.ErrorCode, msg string) *Error {
	code := "SQLITE_ERROR"
	if name, ok := errorNames[c]; ok {
		code = "SQLITE_" + name
	}
	return &Error{Message: strings.TrimPrefix(msg, "sqlite3: "), Code: code}
}

func protoError(code, format string, args ...any) *Error {
	return &Error{Message: fmt.Sprintf(format, args...), Code: code}
}

func (s *session) sqlText(sql *string, id *int32) (string, error) {
	switch {
	case sql != nil && id != nil:
		return "", protoError("ARGS_INVALID", "give sql or sql_id, not both")
	case sql != nil:
		return *sql, nil
	case id != nil:
		text, ok := s.sqls[*id]
		if !ok {
			return "", protoError("SQL_ID_UNKNOWN", "sql_id %d is not stored", *id)
		}
		return text, nil
	}
	return "", protoError("ARGS_INVALID", "statement needs sql or sql_id")
}

// rewrite turns libSQL's BEGIN TRANSACTION READONLY into a deferred
// transaction on a query_only connection; endReadOnly lifts it when the
// transaction is over.
func (s *session) rewrite(sql string) (string, error) {
	if strings.EqualFold(strings.Join(strings.Fields(strings.TrimRight(strings.TrimSpace(sql), ";")), " "), "BEGIN TRANSACTION READONLY") {
		err := pagestore.Internal(s.conn, func() error { return s.conn.Exec("PRAGMA query_only = ON") })
		return "BEGIN DEFERRED", err
	}
	return sql, nil
}

func endReadOnly(c *sqlite3.Conn) {
	if c.GetAutocommit() {
		pagestore.Internal(c, func() error { return c.Exec("PRAGMA query_only = OFF") })
	}
}

func (s *session) prepare(sql string) (*sqlite3.Stmt, error) {
	sql, err := s.rewrite(sql)
	if err != nil {
		return nil, err
	}
	stmt, tail, err := s.conn.Prepare(sql)
	if err != nil {
		return nil, err
	}
	if stmt == nil {
		return nil, protoError("SQL_NO_STATEMENT", "sql has no statement")
	}
	if strings.TrimSpace(tail) != "" {
		extra, _, err := s.conn.Prepare(tail)
		if extra != nil {
			extra.Close()
		}
		if extra != nil || err != nil {
			stmt.Close()
			return nil, protoError("SQL_MANY_STATEMENTS", "execute takes one statement, use sequence or batch for more")
		}
	}
	return stmt, nil
}

func (s *session) execute(st Stmt) (*StmtResult, error) {
	sql, err := s.sqlText(st.SQL, st.SQLID)
	if err != nil {
		return nil, err
	}
	stmt, err := s.prepare(sql)
	if err != nil {
		return nil, err
	}
	defer stmt.Close()
	if err := bind(stmt, st); err != nil {
		return nil, err
	}

	res := &StmtResult{Cols: []Col{}, Rows: [][]Value{}}
	n := stmt.ColumnCount()
	for i := range n {
		name := stmt.ColumnName(i)
		col := Col{Name: &name}
		if dt := stmt.ColumnDeclType(i); dt != "" {
			col.Decltype = &dt
		}
		res.Cols = append(res.Cols, col)
	}
	wantRows := st.WantRows == nil || *st.WantRows
	before := s.conn.TotalChanges()
	s.conn.SetLastInsertRowID(0)
	for stmt.Step() {
		if !wantRows {
			continue
		}
		row := make([]Value, n)
		for i := range n {
			row[i] = column(stmt, i)
		}
		res.Rows = append(res.Rows, row)
	}
	if err := stmt.Err(); err != nil {
		return nil, err
	}
	if s.conn.TotalChanges() != before {
		res.AffectedRowCount = s.conn.Changes()
	}
	if id := s.conn.LastInsertRowID(); id != 0 {
		v := strconv.FormatInt(id, 10)
		res.LastInsertRowid = &v
	}
	return res, nil
}

func bind(stmt *sqlite3.Stmt, st Stmt) error {
	for i, v := range st.Args {
		if err := bindValue(stmt, i+1, v); err != nil {
			return err
		}
	}
	for _, na := range st.NamedArgs {
		idx := stmt.BindIndex(na.Name)
		for _, prefix := range []string{":", "@", "$"} {
			if idx != 0 {
				break
			}
			idx = stmt.BindIndex(prefix + na.Name)
		}
		if idx == 0 {
			return protoError("ARGS_INVALID", "no parameter named %q", na.Name)
		}
		if err := bindValue(stmt, idx, na.Value); err != nil {
			return err
		}
	}
	return nil
}

func bindValue(stmt *sqlite3.Stmt, idx int, v Value) error {
	x, err := v.Go()
	if err != nil {
		return protoError("ARGS_INVALID", "argument %d: %v", idx, err)
	}
	switch x := x.(type) {
	case nil:
		return stmt.BindNull(idx)
	case int64:
		return stmt.BindInt64(idx, x)
	case float64:
		return stmt.BindFloat(idx, x)
	case string:
		return stmt.BindText(idx, x)
	case []byte:
		return stmt.BindBlob(idx, x)
	}
	return nil
}

func column(stmt *sqlite3.Stmt, i int) Value {
	switch stmt.ColumnType(i) {
	case sqlite3.INTEGER:
		return Integer(stmt.ColumnInt64(i))
	case sqlite3.FLOAT:
		return Float(stmt.ColumnFloat(i))
	case sqlite3.TEXT:
		return Text(string(stmt.ColumnRawText(i)))
	case sqlite3.BLOB:
		return Blob(stmt.ColumnRawBlob(i))
	}
	return Null()
}

func (s *session) sequence(sql *string, id *int32) error {
	text, err := s.sqlText(sql, id)
	if err != nil {
		return err
	}
	return s.conn.Exec(text)
}

func (s *session) describe(sql *string, id *int32) (*DescribeResult, error) {
	text, err := s.sqlText(sql, id)
	if err != nil {
		return nil, err
	}
	stmt, err := s.prepare(text)
	if err != nil {
		return nil, err
	}
	defer stmt.Close()
	res := &DescribeResult{
		Params:     []DescribeParam{},
		Cols:       []DescribeCol{},
		IsExplain:  strings.HasPrefix(strings.ToUpper(strings.TrimSpace(text)), "EXPLAIN"),
		IsReadonly: stmt.ReadOnly(),
	}
	for i := 1; i <= stmt.BindCount(); i++ {
		var p DescribeParam
		if name := stmt.BindName(i); name != "" {
			p.Name = &name
		}
		res.Params = append(res.Params, p)
	}
	for i := range stmt.ColumnCount() {
		c := DescribeCol{Name: stmt.ColumnName(i)}
		if dt := stmt.ColumnDeclType(i); dt != "" {
			c.Decltype = &dt
		}
		res.Cols = append(res.Cols, c)
	}
	return res, nil
}

func (s *session) batch(b Batch) (*BatchResult, error) {
	for i, step := range b.Steps {
		if step.Condition != nil {
			if err := checkCond(*step.Condition, i); err != nil {
				return nil, err
			}
		}
	}
	res := &BatchResult{StepResults: make([]*StmtResult, len(b.Steps)), StepErrors: make([]*Error, len(b.Steps))}
	for i, step := range b.Steps {
		if step.Condition != nil && !s.eval(*step.Condition, res) {
			continue
		}
		r, err := s.execute(step.Stmt)
		if err != nil {
			res.StepErrors[i] = errorOf(err)
			continue
		}
		res.StepResults[i] = r
	}
	return res, nil
}

func checkCond(c BatchCond, current int) error {
	switch c.Type {
	case "ok", "error":
		if c.Step == nil || *c.Step < 0 || *c.Step >= current {
			return protoError("BATCH_COND_INVALID", "step %d: condition must point at an earlier step", current)
		}
	case "not":
		if c.Cond == nil {
			return protoError("BATCH_COND_INVALID", "step %d: not needs cond", current)
		}
		return checkCond(*c.Cond, current)
	case "and", "or":
		for _, sub := range c.Conds {
			if err := checkCond(sub, current); err != nil {
				return err
			}
		}
	case "is_autocommit":
	default:
		return protoError("BATCH_COND_INVALID", "step %d: unknown condition %q", current, c.Type)
	}
	return nil
}

func (s *session) eval(c BatchCond, res *BatchResult) bool {
	switch c.Type {
	case "ok":
		return res.StepResults[*c.Step] != nil
	case "error":
		return res.StepErrors[*c.Step] != nil
	case "not":
		return !s.eval(*c.Cond, res)
	case "and":
		for _, sub := range c.Conds {
			if !s.eval(sub, res) {
				return false
			}
		}
		return true
	case "or":
		for _, sub := range c.Conds {
			if s.eval(sub, res) {
				return true
			}
		}
		return false
	}
	return s.conn.GetAutocommit()
}

func (s *session) handle(req StreamRequest) (*StreamResponse, error) {
	switch req.Type {
	case "execute":
		if req.Stmt == nil {
			return nil, protoError("ARGS_INVALID", "execute needs stmt")
		}
		r, err := s.execute(*req.Stmt)
		if err != nil {
			return nil, err
		}
		return &StreamResponse{Type: "execute", Result: r}, nil
	case "batch":
		if req.Batch == nil {
			return nil, protoError("ARGS_INVALID", "batch needs batch")
		}
		r, err := s.batch(*req.Batch)
		if err != nil {
			return nil, err
		}
		return &StreamResponse{Type: "batch", Result: r}, nil
	case "sequence":
		if err := s.sequence(req.SQL, req.SQLID); err != nil {
			return nil, err
		}
		return &StreamResponse{Type: "sequence"}, nil
	case "describe":
		r, err := s.describe(req.SQL, req.SQLID)
		if err != nil {
			return nil, err
		}
		return &StreamResponse{Type: "describe", Result: r}, nil
	case "store_sql":
		if req.SQLID == nil || req.SQL == nil {
			return nil, protoError("ARGS_INVALID", "store_sql needs sql_id and sql")
		}
		if _, ok := s.sqls[*req.SQLID]; ok {
			return nil, protoError("SQL_ID_EXISTS", "sql_id %d is already stored", *req.SQLID)
		}
		s.sqls[*req.SQLID] = *req.SQL
		return &StreamResponse{Type: "store_sql"}, nil
	case "close_sql":
		if req.SQLID == nil {
			return nil, protoError("ARGS_INVALID", "close_sql needs sql_id")
		}
		delete(s.sqls, *req.SQLID)
		return &StreamResponse{Type: "close_sql"}, nil
	case "get_autocommit":
		auto := s.conn.GetAutocommit()
		return &StreamResponse{Type: "get_autocommit", IsAutocommit: &auto}, nil
	case "close":
		return &StreamResponse{Type: "close"}, nil
	}
	return nil, protoError("REQUEST_UNKNOWN", "unknown request type %q", req.Type)
}
