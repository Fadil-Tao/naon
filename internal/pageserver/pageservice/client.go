package pageservice

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/Fadil-Tao/naon/internal/ids"
	"github.com/Fadil-Tao/naon/internal/lsn"
)

var ErrNotFound = errors.New("pageservice: page not found")

type Client struct {
	addr    string
	timeout time.Duration
	hello   Hello
	conn    net.Conn
	r       *bufio.Reader
}

func NewClient(addr string, timeout time.Duration, tenant ids.TenantID, timeline ids.TimelineID) *Client {
	return &Client{addr: addr, timeout: timeout, hello: Hello{Tenant: tenant, Timeline: timeline}}
}

func (c *Client) GetPage(page uint32, at lsn.Lsn) ([]byte, error) {
	if c.conn == nil {
		if err := c.connect(); err != nil {
			return nil, err
		}
	}
	resp, err := c.exchange(GetPage{Page: page, Lsn: at})
	if err != nil {
		c.Close()
		return nil, fmt.Errorf("pageservice %s: %w", c.addr, err)
	}
	switch m := resp.(type) {
	case Page:
		return m.Data, nil
	case NotFound:
		return nil, fmt.Errorf("%w: page %d @ %s", ErrNotFound, page, at)
	case Error:
		return nil, m
	default:
		c.Close()
		return nil, fmt.Errorf("%w: got %T for GetPage", ErrBadFrame, resp)
	}
}

func (c *Client) Close() error {
	if c.conn == nil {
		return nil
	}
	err := c.conn.Close()
	c.conn, c.r = nil, nil
	return err
}

func (c *Client) connect() error {
	conn, err := net.DialTimeout("tcp", c.addr, c.timeout)
	if err != nil {
		return fmt.Errorf("pageservice %s: %w", c.addr, err)
	}
	c.conn, c.r = conn, bufio.NewReader(conn)
	resp, err := c.exchange(c.hello)
	if err == nil {
		switch m := resp.(type) {
		case HelloResponse:
			return nil
		case Error:
			err = m
		default:
			err = fmt.Errorf("%w: got %T for Hello", ErrBadFrame, resp)
		}
	}
	c.Close()
	return fmt.Errorf("pageservice %s: hello: %w", c.addr, err)
}

func (c *Client) exchange(req Message) (Message, error) {
	if err := c.conn.SetDeadline(time.Now().Add(c.timeout)); err != nil {
		return nil, err
	}
	if err := WriteFrame(c.conn, req); err != nil {
		return nil, err
	}
	return ReadFrame(c.r)
}
