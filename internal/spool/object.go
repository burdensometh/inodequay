package spool

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"inodequay/internal/receipt"
)

type Object struct {
	file     *os.File
	Number   uint64
	Identity receipt.Identity
}

func (p Partition) OpenInitial() (*Object, error) {
	file, err := openRegular(p.Live, syscall.O_RDWR|syscall.O_CREAT|syscall.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		return p.Prepare(1)
	}
	if err != nil {
		return nil, err
	}
	if err := syncDir(filepath.Dir(p.Live)); err != nil {
		file.Close()
		return nil, err
	}
	prepared, err := p.pin(file, 1)
	if err != nil {
		file.Close()
	}
	return prepared, err
}

func (p Partition) Prepare(number uint64) (*Object, error) {
	file, err := openRegular(p.Live, syscall.O_RDWR, 0)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrPath, err)
	}
	prepared, err := p.pin(file, number)
	if err != nil {
		file.Close()
	}
	return prepared, err
}

func (p Partition) pin(file *os.File, number uint64) (*Object, error) {
	id, size, err := statFile(file)
	if err != nil {
		return nil, err
	}
	if size != 0 {
		return nil, ErrNotEmpty
	}
	key := p.object(number)
	if err := os.Link(p.Live, key); err != nil {
		return nil, fmt.Errorf("pin generation %d: %w", number, err)
	}
	pinErr := p.verifyPin(file, number, id)
	if pinErr == nil {
		pinErr = syncDir(filepath.Dir(p.Live))
	}
	if pinErr == nil {
		pinErr = syncDir(p.objects)
	}
	if pinErr != nil {
		return nil, errors.Join(pinErr, p.RemovePin(number))
	}
	return &Object{file: file, Number: number, Identity: id}, nil
}

func (p Partition) verifyPin(file *os.File, number uint64, want receipt.Identity) error {
	pinInfo, err := os.Lstat(p.object(number))
	if err != nil {
		return err
	}
	pinID, size, err := identity(pinInfo)
	if err != nil {
		return err
	}
	if pinID != want {
		return ErrIdentity
	}
	if size != 0 {
		return ErrNotEmpty
	}
	if err := file.Sync(); err != nil {
		return err
	}
	return nil
}

func (p Partition) VerifyCandidate(o *Object) error {
	path, err := p.InspectLive()
	if err != nil {
		return err
	}
	if path.Kind != "regular" || path.Identity != o.Identity {
		return ErrIdentity
	}
	if path.Size != 0 {
		return ErrNotEmpty
	}
	return nil
}

func (p Partition) RemovePin(number uint64) error {
	err := os.Remove(p.object(number))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncDir(p.objects)
}

func (p Partition) OpenGeneration(g receipt.Generation, write bool) (*Object, error) {
	flags := syscall.O_RDONLY
	if write {
		flags = syscall.O_RDWR
	}
	f, err := openRegular(p.object(g.Number), flags, 0)
	if err != nil {
		return nil, fmt.Errorf("%w: generation %d: %v", ErrData, g.Number, err)
	}
	id, _, err := statFile(f)
	if err != nil || id != g.Identity {
		f.Close()
		return nil, fmt.Errorf("%w: generation %d identity mismatch", ErrData, g.Number)
	}
	return &Object{file: f, Number: g.Number, Identity: id}, nil
}

func (o *Object) Stat() (int64, error) {
	id, size, err := statFile(o.file)
	if err != nil {
		return 0, err
	}
	if id != o.Identity {
		return 0, ErrIdentity
	}
	return size, nil
}

func (o *Object) Stage(offset int64, batch []Encoded) ([]receipt.Ref, error) {
	size, err := o.Stat()
	if err != nil {
		return nil, err
	}
	if size != offset {
		return nil, fmt.Errorf("%w: generation %d is %d bytes; expected %d", ErrData, o.Number, size, offset)
	}
	refs := make([]receipt.Ref, 0, len(batch))
	var data []byte
	for _, item := range batch {
		if int64(len(item.Data)) > int64(^uint64(0)>>1)-offset {
			return nil, fmt.Errorf("%w: offset overflow", ErrData)
		}
		end := offset + int64(len(item.Data))
		refs = append(refs, receipt.Ref{Sequence: item.Sequence, Generation: o.Number, Start: offset, End: end, Hash: item.Hash})
		data = append(data, item.Data...)
		offset = end
	}
	n, err := o.file.WriteAt(data, size)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return nil, fmt.Errorf("write generation %d: %w", o.Number, err)
	}
	return refs, nil
}

func (o *Object) Sync() error {
	return o.file.Sync()
}

func (o *Object) TrimTo(offset int64) (int64, error) {
	size, err := o.Stat()
	if err != nil {
		return 0, err
	}
	switch {
	case size < offset:
		return 0, fmt.Errorf("%w: generation %d ends before its receipts", ErrData, o.Number)
	case size == offset:
		return 0, nil
	}
	if err := o.file.Truncate(offset); err != nil {
		return 0, err
	}
	return size - offset, o.file.Sync()
}

func (o *Object) Read(ref receipt.Ref) ([]byte, error) {
	length := ref.End - ref.Start
	if ref.Generation != o.Number || ref.Start < 0 || length <= 0 || length > MaxSampleBytes {
		return nil, fmt.Errorf("%w: invalid extent for sequence %d", ErrData, ref.Sequence)
	}
	data := make([]byte, length)
	if _, err := o.file.ReadAt(data, ref.Start); err != nil {
		return nil, fmt.Errorf("%w: read sequence %d: %v", ErrData, ref.Sequence, err)
	}
	if receipt.Digest(data) != ref.Hash {
		return nil, fmt.Errorf("%w: checksum mismatch for sequence %d", ErrData, ref.Sequence)
	}
	return data, nil
}

func (o *Object) ReadSample(ref receipt.Ref) (Sample, error) {
	data, err := o.Read(ref)
	if err != nil {
		return Sample{}, err
	}
	sample, err := Decode(data)
	if err != nil {
		return Sample{}, fmt.Errorf("%w: sequence %d: %v", ErrData, ref.Sequence, err)
	}
	if sample.Sequence != ref.Sequence {
		return Sample{}, fmt.Errorf("%w: record sequence mismatch", ErrData)
	}
	return sample, nil
}

func (o *Object) Close() error {
	return o.file.Close()
}
