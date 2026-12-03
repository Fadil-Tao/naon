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
	if s.open {
		return nil, flags, sqlite3.BUSY
	}
	s.open = true
	return &file{s}, flags, nil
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

type file struct {
	s *storage
}

func (f *file) Close() error {
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	f.s.open = false
	return nil
}

func (f *file) ReadAt(p []byte, off int64) (int, error)  { return f.s.readAt(p, off) }
func (f *file) WriteAt(p []byte, off int64) (int, error) { return f.s.writeAt(p, off) }
func (f *file) Truncate(size int64) error                { return f.s.truncate(size) }
func (f *file) Sync(flags vfs.SyncFlag) error            { return f.s.sync() }
func (f *file) Size() (int64, error)                     { return f.s.fileSize() }
func (f *file) Lock(lock vfs.LockLevel) error            { return nil }
func (f *file) Unlock(lock vfs.LockLevel) error          { return nil }
func (f *file) CheckReservedLock() (bool, error)         { return false, nil }
func (f *file) SectorSize() int                          { return 0 }

func (f *file) DeviceCharacteristics() vfs.DeviceCharacteristic {
	return vfs.IOCAP_POWERSAFE_OVERWRITE | vfs.IOCAP_SUBPAGE_READ
}
