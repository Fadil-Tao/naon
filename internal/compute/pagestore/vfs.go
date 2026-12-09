package pagestore

import (
	"sync"

	"github.com/ncruces/go-sqlite3"
	"github.com/ncruces/go-sqlite3/vfs"
)

const vfsName = "naon"

var (
	registryMu sync.Mutex
	registry   = map[string]*storage{}
)

func init() {
	vfs.Register(vfsName, pageVFS{})
}

type pageVFS struct{}

func (pageVFS) Open(name string, flags vfs.OpenFlag) (vfs.File, vfs.OpenFlag, error) {
	if name == "" || flags&vfs.OPEN_DELETEONCLOSE != 0 {
		return vfs.Find("").Open(name, flags)
	}
	if flags&vfs.OPEN_MAIN_DB == 0 {
		return nil, flags, sqlite3.CANTOPEN
	}
	registryMu.Lock()
	s := registry[name]
	registryMu.Unlock()
	if s == nil {
		return nil, flags, sqlite3.CANTOPEN
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.opens++
	return &file{s: s}, flags, nil
}

func (pageVFS) Delete(name string, syncDir bool) error {
	return sqlite3.IOERR_DELETE
}

func (pageVFS) Access(name string, flags vfs.AccessFlag) (bool, error) {
	return false, nil
}

func (pageVFS) FullPathname(name string) (string, error) {
	return name, nil
}

// file is one connection's handle on a storage. Locks follow SQLite's
// levels, but readers read a pinned version instead of blocking: SHARED pins
// the latest version, RESERVED makes f the only writer and needs that pin to
// still be the latest, and EXCLUSIVE never waits for readers.
type file struct {
	s     *storage
	level vfs.LockLevel // guarded by s.mu
	snap  uint64        // version pinned while level >= SHARED
}

func (f *file) Close() error {
	f.Unlock(vfs.LOCK_NONE)
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	f.s.opens--
	return nil
}

func (f *file) ReadAt(p []byte, off int64) (int, error)  { return f.s.readFor(f, p, off) }
func (f *file) WriteAt(p []byte, off int64) (int, error) { return f.s.writeAt(p, off) }
func (f *file) Truncate(size int64) error                { return f.s.truncate(size) }
func (f *file) Sync(flags vfs.SyncFlag) error            { return f.s.sync() }
func (f *file) Size() (int64, error)                     { return f.s.sizeFor(f) }
func (f *file) SectorSize() int                          { return 0 }

func (f *file) Lock(lock vfs.LockLevel) error {
	s := f.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if lock <= f.level {
		return nil
	}
	switch {
	case lock == vfs.LOCK_SHARED:
		f.snap = s.ver
		s.pins[f.snap]++
	case f.level < vfs.LOCK_RESERVED:
		if s.writer != nil {
			return sqlite3.BUSY // another writer; the busy handler waits
		}
		if f.snap != s.ver {
			// f read an older version: writing on top of it would lose the
			// newer commit. SQLite retries only if f holds no transaction.
			return sqlite3.BUSY_SNAPSHOT
		}
		s.writer = f
		s.size = s.committedSize
		clear(s.dirty)
	}
	f.level = lock
	return nil
}

func (f *file) Unlock(lock vfs.LockLevel) error {
	s := f.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if lock >= f.level {
		return nil
	}
	if s.writer == f && lock < vfs.LOCK_RESERVED {
		s.writer = nil
		clear(s.dirty)
		s.size = s.committedSize
		if lock == vfs.LOCK_SHARED && f.snap != s.ver {
			s.unpin(f.snap)
			f.snap = s.ver
			s.pins[f.snap]++
		}
	}
	if lock == vfs.LOCK_NONE && f.level >= vfs.LOCK_SHARED {
		s.unpin(f.snap)
	}
	f.level = lock
	s.prune()
	return nil
}

func (f *file) CheckReservedLock() (bool, error) {
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	return f.s.writer != nil, nil
}

func (f *file) DeviceCharacteristics() vfs.DeviceCharacteristic {
	return vfs.IOCAP_POWERSAFE_OVERWRITE | vfs.IOCAP_SUBPAGE_READ
}
