package hrana

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Fadil-Tao/naon/internal/lsn"
)

var ErrTxExpired = errors.New("hrana: transaction expired and was rolled back")

type Client struct {
	url        string
	at         string
	atTime     string
	token      string
	http       *http.Client
	baton      *string
	inTx       bool
	lsn        string
	commitTime string
}

// NewClient opens a client for rawURL. at, when set, makes it read-only at a
// past point: an LSN like 0/4220, or an RFC 3339 time, which the first
// request resolves to a commit; later requests stay at that commit's LSN.
func NewClient(rawURL, at, token string) (*Client, error) {
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("hrana: want an http(s) URL like http://demo.localhost:8080, got %q", rawURL)
	}
	u.Path = strings.TrimSuffix(u.Path, "/") + "/v2/pipeline"
	c := &Client{url: u.String(), token: token, http: &http.Client{Timeout: 2 * time.Minute, Transport: transport()}}
	if _, err := lsn.Parse(at); err == nil || at == "" {
		c.at = at
	} else {
		c.atTime = at
	}
	return c, nil
}

func transport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	t.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if host, port, err := net.SplitHostPort(addr); err == nil && strings.HasSuffix(strings.ToLower(host), ".localhost") {
			addr = net.JoinHostPort("localhost", port)
		}
		return dialer.DialContext(ctx, network, addr)
	}
	return t
}

func (c *Client) Lsn() string { return c.lsn }

// CommitTime is the time of the commit a time-based client resolved to.
func (c *Client) CommitTime() string { return c.commitTime }

func (c *Client) InTx() bool { return c.inTx }

func (c *Client) Execute(ctx context.Context, sql string) (*StmtResult, error) {
	res, err := c.execute(ctx, sql)
	var e *Error
	if errors.As(err, &e) && e.Code == "STREAM_EXPIRED" {
		c.baton = nil
		if c.inTx {
			c.inTx = false
			return nil, ErrTxExpired
		}
		return c.execute(ctx, sql)
	}
	return res, err
}

func (c *Client) execute(ctx context.Context, sql string) (*StmtResult, error) {
	reqs := []StreamRequest{{Type: "execute", Stmt: &Stmt{SQL: &sql}}, {Type: "get_autocommit"}}
	if c.at != "" {
		reqs = append(reqs, StreamRequest{Type: "close"})
	}
	results, err := c.send(ctx, reqs)
	if err != nil {
		return nil, err
	}
	if r := results[1]; r.Type == "ok" && r.Response.IsAutocommit != nil {
		c.inTx = !*r.Response.IsAutocommit
	}
	r := results[0]
	if r.Type != "ok" {
		if r.Error == nil {
			return nil, fmt.Errorf("hrana: result type %q", r.Type)
		}
		return nil, r.Error
	}
	var sr StmtResult
	if err := json.Unmarshal(r.Response.Result, &sr); err != nil {
		return nil, fmt.Errorf("hrana: decode result: %w", err)
	}
	return &sr, nil
}

func (c *Client) Close(ctx context.Context) error {
	if c.baton == nil {
		return nil
	}
	_, err := c.send(ctx, []StreamRequest{{Type: "close"}})
	c.baton, c.inTx = nil, false
	return err
}

type clientResult struct {
	Type     string `json:"type"`
	Response struct {
		Type         string          `json:"type"`
		Result       json.RawMessage `json:"result"`
		IsAutocommit *bool           `json:"is_autocommit"`
	} `json:"response"`
	Error *Error `json:"error"`
}

func (c *Client) send(ctx context.Context, reqs []StreamRequest) ([]clientResult, error) {
	body, err := json.Marshal(PipelineRequest{Baton: c.baton, Requests: reqs})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.at != "" {
		req.Header.Set(AtLsnHeader, c.at)
	} else if c.atTime != "" {
		req.Header.Set(AtTimeHeader, c.atTime)
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		var e Error
		if json.Unmarshal(data, &e) != nil || e.Message == "" {
			e.Message = fmt.Sprintf("%s: %s", resp.Status, strings.TrimSpace(string(data)))
		}
		return nil, &e
	}
	var out struct {
		Baton   *string        `json:"baton"`
		Results []clientResult `json:"results"`
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, fmt.Errorf("hrana: decode response: %w", err)
	}
	if len(out.Results) != len(reqs) {
		return nil, fmt.Errorf("hrana: %d results for %d requests", len(out.Results), len(reqs))
	}
	c.baton = out.Baton
	if l := resp.Header.Get(LsnHeader); l != "" {
		c.lsn = l
	}
	if ct := resp.Header.Get(CommitTimeHeader); ct != "" && c.atTime != "" {
		c.commitTime, c.at, c.atTime = ct, c.lsn, ""
	}
	return out.Results, nil
}
