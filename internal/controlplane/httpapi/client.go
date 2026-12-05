package httpapi

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type Error struct {
	Status int
	Msg    string
}

func (e *Error) Error() string { return e.Msg }

type Client struct {
	base  string
	token string
	http  *http.Client
}

func NewClient(base, token string) *Client {
	return &Client{base: strings.TrimSuffix(base, "/"), token: token, http: &http.Client{Timeout: 2 * time.Minute}}
}

func (c *Client) RotateToken(ctx context.Context, db string) (string, error) {
	var out TokenResponse
	err := c.do(ctx, http.MethodPost, c.base+"/v1/databases/"+url.PathEscape(db)+"/token", struct{}{}, &out)
	return out.Token, err
}

func (c *Client) DropDatabase(ctx context.Context, db string) error {
	var out struct{}
	return c.do(ctx, http.MethodDelete, c.base+"/v1/databases/"+url.PathEscape(db), nil, &out)
}

func (c *Client) BranchURL(db, branch string) string {
	return c.base + "/v1/databases/" + url.PathEscape(db) + "/branches/" + url.PathEscape(branch)
}

func (c *Client) Databases(ctx context.Context) ([]DatabaseInfo, error) {
	var out []DatabaseInfo
	err := c.do(ctx, http.MethodGet, c.base+"/v1/databases", nil, &out)
	return out, err
}

func (c *Client) CreateDatabase(ctx context.Context, name string) (DatabaseInfo, error) {
	var out DatabaseInfo
	err := c.do(ctx, http.MethodPost, c.base+"/v1/databases", CreateDatabaseRequest{Name: name}, &out)
	return out, err
}

func (c *Client) Status(ctx context.Context, db string) ([]BranchStatus, error) {
	var out []BranchStatus
	err := c.do(ctx, http.MethodGet, c.base+"/v1/databases/"+url.PathEscape(db), nil, &out)
	return out, err
}

func (c *Client) CreateBranch(ctx context.Context, db string, req CreateBranchRequest) (BranchInfo, error) {
	var out BranchInfo
	err := c.do(ctx, http.MethodPost, c.base+"/v1/databases/"+url.PathEscape(db)+"/branches", req, &out)
	return out, err
}

func (c *Client) DeleteBranch(ctx context.Context, db, branch string) error {
	var out struct{}
	return c.do(ctx, http.MethodDelete, c.BranchURL(db, branch), nil, &out)
}

func (c *Client) GC(ctx context.Context, db, branch string, horizon *uint64) (GCResponse, error) {
	var out GCResponse
	err := c.do(ctx, http.MethodPost, c.BranchURL(db, branch)+"/gc", GCRequest{Horizon: horizon}, &out)
	return out, err
}

func (c *Client) Query(ctx context.Context, db, branch, at string, st Statement) (QueryResponse, error) {
	var out QueryResponse
	err := c.do(ctx, http.MethodPost, c.BranchURL(db, branch)+"/query"+atQuery(at), st, &out)
	blobs(out.Rows)
	return out, err
}

func (c *Client) Batch(ctx context.Context, db, branch, at string, stmts []Statement) (BatchResponse, error) {
	var out BatchResponse
	err := c.do(ctx, http.MethodPost, c.BranchURL(db, branch)+"/batch"+atQuery(at), BatchRequest{Statements: stmts}, &out)
	for _, r := range out.Results {
		blobs(r.Rows)
	}
	return out, err
}

func atQuery(at string) string {
	if at == "" {
		return ""
	}
	return "?at=" + url.QueryEscape(at)
}

func blobs(rows [][]any) {
	for _, row := range rows {
		for i, v := range row {
			m, ok := v.(map[string]any)
			if !ok || len(m) != 1 {
				continue
			}
			if s, ok := m["base64"].(string); ok {
				if b, err := base64.StdEncoding.DecodeString(s); err == nil {
					row[i] = Blob(b)
				}
			}
		}
	}
}

func (c *Client) do(ctx context.Context, method, u string, body, out any) error {
	var payload io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		payload = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, payload)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		var e struct {
			Msg string `json:"msg"`
		}
		json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&e)
		if e.Msg == "" {
			e.Msg = resp.Status
		}
		return &Error{Status: resp.StatusCode, Msg: e.Msg}
	}
	dec := json.NewDecoder(resp.Body)
	dec.UseNumber()
	if err := dec.Decode(out); err != nil {
		return fmt.Errorf("%s %s: %w", method, u, err)
	}
	return nil
}
