package spool

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
)

func OpenInspection(dir string) (*Root, error) {
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	lock, err := openRegular(filepath.Join(absolute, ".run.lock"), syscall.O_RDONLY, 0)
	if err != nil {
		return nil, fmt.Errorf("open existing run lock: %w", err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("data root is in use: %w", err)
	}
	return &Root{base: absolute, lock: lock}, nil
}

func (r *Root) ExistingNames() ([]string, error) {
	directory := filepath.Join(r.base, "receipts")
	if err := checkDirectory(directory); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0)
	for _, item := range entries {
		name, ok := strings.CutSuffix(item.Name(), ".iqr")
		if !ok {
			continue
		}
		if !item.Type().IsRegular() || !NameOK(name) {
			return nil, fmt.Errorf("unexpected receipt entry %q", item.Name())
		}
		names = append(names, name)
	}
	slices.Sort(names)
	return names, nil
}

func (r *Root) Existing(name string) (Partition, error) {
	if !NameOK(name) {
		return Partition{}, fmt.Errorf("invalid partition %q", name)
	}
	p := Partition{
		Name:    name,
		Live:    filepath.Join(r.base, "live", name+".log"),
		Ledger:  filepath.Join(r.base, "receipts", name+".iqr"),
		Duty:    filepath.Join(r.base, "duty", name+".iqe"),
		objects: filepath.Join(r.base, "objects", name),
	}
	for _, folder := range []string{filepath.Dir(p.Live), filepath.Dir(p.Ledger), filepath.Dir(p.objects), p.objects} {
		if err := checkDirectory(folder); err != nil {
			return Partition{}, err
		}
	}
	return p, nil
}

func checkDirectory(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", path)
	}
	return nil
}

type PinInfo struct {
	Number uint64    `json:"number"`
	Path   PathState `json:"path"`
}

func (p Partition) PinsAfter(published uint64) ([]PinInfo, error) {
	entries, err := os.ReadDir(p.objects)
	if err != nil {
		return nil, err
	}
	result := make([]PinInfo, 0)
	for _, item := range entries {
		stem, ok := strings.CutSuffix(item.Name(), ".log")
		if !ok || len(stem) != 20 {
			continue
		}
		number, err := strconv.ParseUint(stem, 10, 64)
		if err != nil || number <= published {
			continue
		}
		info, err := item.Info()
		if err != nil {
			return nil, err
		}
		path := PathState{Kind: "non_regular"}
		if info.Mode().IsRegular() {
			id, bytes, err := identity(info)
			if err != nil {
				return nil, err
			}
			path = PathState{Kind: "regular", Identity: id, Size: bytes}
		}
		result = append(result, PinInfo{Number: number, Path: path})
	}
	return result, nil
}
