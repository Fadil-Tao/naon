package hrana

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
)

type PipelineRequest struct {
	Baton    *string         `json:"baton"`
	Requests []StreamRequest `json:"requests"`
}

type StreamRequest struct {
	Type  string  `json:"type"`
	Stmt  *Stmt   `json:"stmt,omitempty"`
	Batch *Batch  `json:"batch,omitempty"`
	SQL   *string `json:"sql,omitempty"`
	SQLID *int32  `json:"sql_id,omitempty"`
}

type Stmt struct {
	SQL       *string    `json:"sql,omitempty"`
	SQLID     *int32     `json:"sql_id,omitempty"`
	Args      []Value    `json:"args,omitempty"`
	NamedArgs []NamedArg `json:"named_args,omitempty"`
	WantRows  *bool      `json:"want_rows,omitempty"`
}

type NamedArg struct {
	Name  string `json:"name"`
	Value Value  `json:"value"`
}

type Batch struct {
	Steps []BatchStep `json:"steps"`
}

type BatchStep struct {
	Condition *BatchCond `json:"condition,omitempty"`
	Stmt      Stmt       `json:"stmt"`
}

type BatchCond struct {
	Type  string      `json:"type"`
	Step  *int        `json:"step,omitempty"`
	Cond  *BatchCond  `json:"cond,omitempty"`
	Conds []BatchCond `json:"conds,omitempty"`
}

type PipelineResponse struct {
	Baton   *string        `json:"baton"`
	BaseURL *string        `json:"base_url"`
	Results []StreamResult `json:"results"`
}

type StreamResult struct {
	Type     string          `json:"type"`
	Response *StreamResponse `json:"response,omitempty"`
	Error    *Error          `json:"error,omitempty"`
}

type StreamResponse struct {
	Type         string `json:"type"`
	Result       any    `json:"result,omitempty"`
	IsAutocommit *bool  `json:"is_autocommit,omitempty"`
}

type Error struct {
	Message string `json:"message"`
	Code    string `json:"code,omitempty"`
}

func (e *Error) Error() string {
	if e.Code == "" {
		return e.Message
	}
	return e.Code + ": " + e.Message
}

type StmtResult struct {
	Cols             []Col     `json:"cols"`
	Rows             [][]Value `json:"rows"`
	AffectedRowCount int64     `json:"affected_row_count"`
	LastInsertRowid  *string   `json:"last_insert_rowid"`
}

type Col struct {
	Name     *string `json:"name"`
	Decltype *string `json:"decltype"`
}

type BatchResult struct {
	StepResults []*StmtResult `json:"step_results"`
	StepErrors  []*Error      `json:"step_errors"`
}

type DescribeResult struct {
	Params     []DescribeParam `json:"params"`
	Cols       []DescribeCol   `json:"cols"`
	IsExplain  bool            `json:"is_explain"`
	IsReadonly bool            `json:"is_readonly"`
}

type DescribeParam struct {
	Name *string `json:"name"`
}

type DescribeCol struct {
	Name     string  `json:"name"`
	Decltype *string `json:"decltype"`
}

type Value struct {
	Type   string          `json:"type"`
	Value  json.RawMessage `json:"value,omitempty"`
	Base64 *string         `json:"base64,omitempty"`
}

func Null() Value { return Value{Type: "null"} }

func Integer(i int64) Value {
	return Value{Type: "integer", Value: json.RawMessage(strconv.Quote(strconv.FormatInt(i, 10)))}
}

func Float(f float64) Value {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return Null()
	}
	return Value{Type: "float", Value: json.RawMessage(strconv.FormatFloat(f, 'g', -1, 64))}
}

func Text(s string) Value {
	b, _ := json.Marshal(s)
	return Value{Type: "text", Value: b}
}

func Blob(b []byte) Value {
	s := base64.StdEncoding.EncodeToString(b)
	return Value{Type: "blob", Base64: &s}
}

func (v Value) Go() (any, error) {
	switch v.Type {
	case "null":
		return nil, nil
	case "integer":
		var s string
		if err := json.Unmarshal(v.Value, &s); err != nil {
			var n json.Number
			if err := json.Unmarshal(v.Value, &n); err != nil {
				return nil, fmt.Errorf("integer value %s", v.Value)
			}
			s = n.String()
		}
		return strconv.ParseInt(s, 10, 64)
	case "float":
		var f float64
		if err := json.Unmarshal(v.Value, &f); err != nil {
			return nil, fmt.Errorf("float value %s", v.Value)
		}
		return f, nil
	case "text":
		var s string
		if err := json.Unmarshal(v.Value, &s); err != nil {
			return nil, fmt.Errorf("text value %s", v.Value)
		}
		return s, nil
	case "blob":
		if v.Base64 == nil {
			return nil, fmt.Errorf("blob without base64")
		}
		if b, err := base64.StdEncoding.DecodeString(*v.Base64); err == nil {
			return b, nil
		}
		return base64.RawStdEncoding.DecodeString(*v.Base64)
	}
	return nil, fmt.Errorf("unknown value type %q", v.Type)
}
