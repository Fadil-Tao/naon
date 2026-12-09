package pagestore

import (
	"database/sql"
	"errors"
	"fmt"

	"github.com/ncruces/go-sqlite3/driver"

	"github.com/Fadil-Tao/naon/internal/lsn"
)

const pragmas = "&_pragma=page_size(8192)" +
	"&_pragma=journal_mode(memory)" +
	"&_pragma=synchronous(full)"

// MaxConns is how many connections a branch's compute keeps. Each reads its
// own snapshot, so readers don't queue behind a writer or a long query.
const MaxConns = 8

var ErrInUse = errors.New("pagestore: database name already open")

type Database struct {
	*sql.DB
	name    string
	storage *storage
}

func Open(name string, wal WAL, pageserver Pageserver, start lsn.Lsn) (*Database, error) {
	s, err := newStorage(wal, NewReader(pageserver, start), start)
	if err != nil {
		return nil, err
	}
	registryMu.Lock()
	if _, ok := registry[name]; ok {
		registryMu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrInUse, name)
	}
	registry[name] = s
	registryMu.Unlock()

	db, err := driver.Open("file:"+name+"?vfs="+vfsName+pragmas, SetupConn, ForgetConn)
	if err == nil {
		db.SetMaxOpenConns(MaxConns)
		db.SetMaxIdleConns(MaxConns)
		err = db.Ping()
	}
	if err != nil {
		if db != nil {
			db.Close()
		}
		unregister(name)
		return nil, err
	}
	return &Database{DB: db, name: name, storage: s}, nil
}

func (d *Database) CommitLsn() lsn.Lsn { return d.storage.lsn() }

func (d *Database) Err() error { return d.storage.err() }

// SetObserver makes d report commits and writer waits to obs.
func (d *Database) SetObserver(obs Observer) {
	d.storage.mu.Lock()
	defer d.storage.mu.Unlock()
	d.storage.obs = obs
}

// CacheBytes is the memory d holds in page versions and pages read from the
// pageserver.
func (d *Database) CacheBytes() int64 { return d.storage.cacheBytes() }

func (d *Database) Close() error {
	err := d.DB.Close()
	unregister(d.name)
	return err
}

func unregister(name string) {
	registryMu.Lock()
	delete(registry, name)
	registryMu.Unlock()
}
