package spool

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"inodequay/internal/receipt"
)

var (
	ErrPath     = errors.New("live path unavailable")
	ErrIdentity = errors.New("file identity changed")
	ErrNotEmpty = errors.New("replacement file is not empty")
	ErrData     = errors.New("spool data inconsistent with receipts")
)

type Root struct {
	base string
	lock *os.File
}

func OpenRoot(dir string) (*Root, error) {
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(absolute, 0o700); err != nil {
		return nil, err
	}
	lock, err := openRegular(filepath.Join(absolute, ".run.lock"), syscall.O_RDWR|syscall.O_CREAT, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open run lock: %w", err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("lock data root: %w", err)
	}
	for _, name := range []string{"live", "objects", "receipts"} {
		if err := ensureDirectory(filepath.Join(absolute, name)); err != nil {
			lock.Close()
			return nil, err
		}
	}
	if err := syncDir(absolute); err != nil {
		lock.Close()
		return nil, err
	}
	return &Root{base: absolute, lock: lock}, nil
}

func (r *Root) Close() error {
	return r.lock.Close()
}

func (r *Root) Partition(name string) (Partition, error) {
	if !NameOK(name) {
		return Partition{}, fmt.Errorf("invalid partition name %q", name)
	}
	p := Partition{
		Name:    name,
		Live:    filepath.Join(r.base, "live", name+".log"),
		Ledger:  filepath.Join(r.base, "receipts", name+".iqr"),
		objects: filepath.Join(r.base, "objects", name),
	}
	if err := ensureDirectory(p.objects); err != nil {
		return Partition{}, err
	}
	if err := syncDir(filepath.Dir(p.objects)); err != nil {
		return Partition{}, err
	}
	return p, nil
}

type Partition struct {
	Name    string
	Live    string
	Ledger  string
	objects string
}

func (p Partition) object(number uint64) string {
	return filepath.Join(p.objects, fmt.Sprintf("%020d.log", number))
}

func ensureDirectory(path string) error {
	err := os.Mkdir(path, 0o700)
	if err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", path)
	}
	return nil
}

func syncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func openRegular(path string, flags int, mode uint32) (*os.File, error) {
	fd, err := syscall.Open(path, flags|syscall.O_CLOEXEC|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, mode)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	file := os.NewFile(uintptr(fd), path)
	_, _, err = statFile(file)
	if err != nil {
		file.Close()
		return nil, err
	}
	return file, nil
}

func statFile(file *os.File) (receipt.Identity, int64, error) {
	info, err := file.Stat()
	if err != nil {
		return receipt.Identity{}, 0, err
	}
	return identity(info)
}

func identity(info os.FileInfo) (receipt.Identity, int64, error) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || !info.Mode().IsRegular() {
		return receipt.Identity{}, 0, fmt.Errorf("%w: not a regular file", ErrPath)
	}
	return receipt.Identity{Device: uint64(st.Dev), Inode: uint64(st.Ino)}, info.Size(), nil
}

type PathState struct {
	Identity receipt.Identity `json:"identity"`
	Size     int64            `json:"size"`
	Kind     string           `json:"kind"`
}

func (p Partition) InspectLive() (PathState, error) {
	info, err := os.Lstat(p.Live)
	if errors.Is(err, os.ErrNotExist) {
		return PathState{Kind: "missing"}, nil
	}
	if err != nil {
		return PathState{}, err
	}
	if !info.Mode().IsRegular() {
		return PathState{Kind: "non_regular"}, nil
	}
	id, size, err := identity(info)
	return PathState{Identity: id, Size: size, Kind: "regular"}, err
}

func (p Partition) RemoveUnpublished(published uint64) error {
	entries, err := os.ReadDir(p.objects)
	if err != nil {
		return err
	}
	removed := false
	for _, entry := range entries {
		name := entry.Name()
		if len(name) != 24 || !strings.HasSuffix(name, ".log") {
			continue
		}
		number, err := strconv.ParseUint(name[:20], 10, 64)
		if err != nil || number <= published || name != filepath.Base(p.object(number)) {
			continue
		}
		if !entry.Type().IsRegular() {
			return fmt.Errorf("%w: unpublished entry %q is not regular", ErrData, name)
		}
		if err := os.Remove(filepath.Join(p.objects, name)); err != nil {
			return err
		}
		removed = true
	}
	if removed {
		return syncDir(p.objects)
	}
	return nil
}

// RemoveRetired removes the object links of every generation numbered at or
// below sealed. A partial run that lost some links is tolerated so a restarted
// retirement can finish after an interrupted cleanup; a non-regular entry is
// reported as inconsistent data.
func (p Partition) RemoveRetired(sealed uint64) (int, error) {
	entries, err := os.ReadDir(p.objects)
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, entry := range entries {
		name := entry.Name()
		if len(name) != 24 || !strings.HasSuffix(name, ".log") {
			continue
		}
		number, err := strconv.ParseUint(name[:20], 10, 64)
		if err != nil || number > sealed || name != filepath.Base(p.object(number)) {
			continue
		}
		path := filepath.Join(p.objects, name)
		if !entry.Type().IsRegular() {
			return removed, fmt.Errorf("%w: retired entry %q is not regular", ErrData, name)
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return removed, err
		}
		removed++
	}
	if removed > 0 {
		return removed, syncDir(p.objects)
	}
	return removed, nil
}
