package pagestore

import (
	"database/sql"
	"errors"
	"fmt"

	_ "github.com/ncruces/go-sqlite3/driver"

	"github.com/Fadil-Tao/naon/internal/lsn"
)

const pragmas = "&_pragma=page_size(8192)" +
	"&_pragma=journal_mode(memory)" +
	"&_pragma=locking_mode(exclusive)" +
	"&_pragma=synchronous(full)"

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

	db, err := sql.Open("sqlite3", "file:"+name+"?vfs="+vfsName+pragmas)
	if err == nil {
		db.SetMaxOpenConns(1)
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
