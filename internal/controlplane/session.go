package controlplane

import (
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/ncruces/go-sqlite3/driver"
	"github.com/ncruces/go-sqlite3/vfs/readervfs"

	"github.com/Fadil-Tao/naon/internal/compute/pagestore"
	"github.com/Fadil-Tao/naon/internal/compute/proposer"
	"github.com/Fadil-Tao/naon/internal/lsn"
	"github.com/Fadil-Tao/naon/internal/pageserver/pageservice"
	"github.com/Fadil-Tao/naon/internal/safekeeper/client"
	"github.com/Fadil-Tao/naon/internal/walrecord"
)

const (
	safekeeperTimeout = 10 * time.Second
	pageTimeout       = 2 * time.Minute
)

var sessionSeq atomic.Uint64

type Session struct {
	DB         *sql.DB
	ReadOnly   bool
	lsn        func() lsn.Lsn
	err        func() error
	cacheBytes func() int64
	closers    []func() error
}

func (s *Session) Lsn() lsn.Lsn { return s.lsn() }

func (s *Session) Err() error {
	if s.err == nil {
		return nil
	}
	return s.err()
}

func (s *Session) Close() error {
	var errs []error
	for i := len(s.closers) - 1; i >= 0; i-- {
		errs = append(errs, s.closers[i]())
	}
	return errors.Join(errs...)
}

func (c *ControlPlane) OpenWriter(db, branch string) (*Session, error) {
	tenant, tl, err := c.lookup(db, branch)
	if err != nil {
		return nil, err
	}
	s := &Session{}
	var sks []proposer.Safekeeper
	for _, sk := range c.cfg.Safekeepers {
		cl := client.New(sk.Addr, safekeeperTimeout)
		s.closers = append(s.closers, cl.Close)
		sks = append(sks, cl)
	}
	p := proposer.New(tenant, tl, sks)
	if err := p.Elect(); err != nil {
		s.Close()
		return nil, fmt.Errorf("controlplane: elect %s/%s: %w", db, branch, err)
	}
	// A writer that died mid-transaction may have left TxnParts without a
	// Commit; the Abort tells the pageserver to drop them.
	abort, err := walrecord.Append(nil, walrecord.Abort{})
	if err != nil {
		s.Close()
		return nil, err
	}
	start, err := p.Write(abort)
	if err != nil {
		s.Close()
		return nil, fmt.Errorf("controlplane: abort unfinished transactions on %s/%s: %w", db, branch, err)
	}
	pages := pageservice.NewClient(c.cfg.Pageserver.Addr, pageTimeout, tenant, tl)
	s.closers = append(s.closers, pages.Close)
	name := fmt.Sprintf("naon-%s-%s-%d", db, branch, sessionSeq.Add(1))
	d, err := pagestore.Open(name, p, pages, start)
	if err != nil {
		s.Close()
		return nil, err
	}
	d.SetObserver(observer(db, branch))
	s.closers = append(s.closers, d.Close)
	s.DB, s.lsn, s.err, s.cacheBytes = d.DB, d.CommitLsn, d.Err, d.CacheBytes
	return s, nil
}

func (c *ControlPlane) OpenReader(db, branch string, at lsn.Lsn) (*Session, error) {
	tenant, tl, err := c.lookup(db, branch)
	if err != nil {
		return nil, err
	}
	pages := pageservice.NewClient(c.cfg.Pageserver.Addr, pageTimeout, tenant, tl)
	name := fmt.Sprintf("naon-%s-%s-at-%d-%d", db, branch, uint64(at), sessionSeq.Add(1))
	readervfs.Create(name, pagestore.NewReader(pages, at))
	s := &Session{ReadOnly: true, lsn: func() lsn.Lsn { return at }}
	s.closers = append(s.closers, pages.Close, func() error { readervfs.Delete(name); return nil })
	d, err := driver.Open("file:"+name+"?vfs=reader", pagestore.SetupConn, pagestore.ForgetConn)
	if err == nil {
		d.SetMaxOpenConns(1)
		err = d.Ping()
	}
	if err != nil {
		if d != nil {
			d.Close()
		}
		s.Close()
		return nil, err
	}
	s.closers = append(s.closers, d.Close)
	s.DB = d
	return s, nil
}
