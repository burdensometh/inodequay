package spool

import (
	"errors"
	"fmt"
	"io"
	"os"

	"inodequay/internal/receipt"
)

// Errors for the copytruncate recovery path. Each sentinel maps to a stable
// operator-facing problem code and every one of them means "do not mutate".
var (
	// ErrCopyUnavailable means the supplied rotation copy cannot be opened or
	// stat'ed as a regular file.
	ErrCopyUnavailable = errors.New("rotation copy unavailable")
	// ErrCopyIncomplete means the copy ends before a confirmed receipt extent:
	// the rotation copy is missing one or more records.
	ErrCopyIncomplete = errors.New("rotation copy is missing confirmed bytes")
	// ErrCopyMismatch means a confirmed extent present in the copy fails the
	// receipt hash or record framing: the copy content changed.
	ErrCopyMismatch = errors.New("rotation copy content does not match receipts")
	// ErrExternalBytes means the truncated live inode already carries bytes
	// that are not the confirmed prefix, so restoring would destroy a scene.
	ErrExternalBytes = errors.New("external bytes present after truncation")
)

// CopyImage is a read-only external rotation copy that survived a
// copy-then-truncate field rotation.
type CopyImage struct {
	file     *os.File
	Identity receipt.Identity
	Size     int64
}

// OpenCopy opens the operator-supplied rotation copy. The path is trusted local
// operator input on a loopback-only service; symlinks are followed so that a
// rotated artifact moved by the field tooling remains usable.
func OpenCopy(path string) (*CopyImage, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: empty copy path", ErrCopyUnavailable)
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("%w: open %s: %v", ErrCopyUnavailable, path, err)
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("%w: stat %s: %v", ErrCopyUnavailable, path, err)
	}
	id, size, err := identity(info)
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("%w: %s: %v", ErrCopyUnavailable, path, err)
	}
	return &CopyImage{file: file, Identity: id, Size: size}, nil
}

func (c *CopyImage) Close() error {
	return c.file.Close()
}

// VerifyRefs checks every confirmed receipt extent against the copy at the
// offsets recorded in the ledger. Extents are contiguous for one generation,
// but each range is validated independently so a single missing or altered
// record produces a precise rejection. The copy is never modified.
func (c *CopyImage) VerifyRefs(refs []receipt.Ref) (uint64, error) {
	var checked uint64
	for _, ref := range refs {
		length := ref.End - ref.Start
		if ref.Start < 0 || length <= 0 || length > MaxSampleBytes {
			return checked, fmt.Errorf("%w: invalid extent for sequence %d", ErrCopyMismatch, ref.Sequence)
		}
		if ref.End > c.Size {
			return checked, fmt.Errorf("%w: sequence %d extent ends at byte %d but copy is %d bytes",
				ErrCopyIncomplete, ref.Sequence, ref.End, c.Size)
		}
		data := make([]byte, length)
		n, err := c.file.ReadAt(data, ref.Start)
		if err != nil && !errors.Is(err, io.EOF) {
			return checked, fmt.Errorf("%w: read sequence %d: %v", ErrCopyUnavailable, ref.Sequence, err)
		}
		if n != len(data) {
			return checked, fmt.Errorf("%w: sequence %d returned %d of %d bytes",
				ErrCopyIncomplete, ref.Sequence, n, length)
		}
		if receipt.Digest(data) != ref.Hash {
			return checked, fmt.Errorf("%w: checksum mismatch for sequence %d",
				ErrCopyMismatch, ref.Sequence)
		}
		sample, err := Decode(data)
		if err != nil {
			return checked, fmt.Errorf("%w: sequence %d: %v", ErrCopyMismatch, ref.Sequence, err)
		}
		if sample.Sequence != ref.Sequence {
			return checked, fmt.Errorf("%w: record carries sequence %d where receipt expects %d",
				ErrCopyMismatch, sample.Sequence, ref.Sequence)
		}
		checked++
	}
	return checked, nil
}

// RestoreConfirmedPrefix materializes the first limit bytes of a verified copy
// into the installed generation's inode through its service pin (a hard link to
// the live pathname). The target inode must currently be empty; the caller has
// already validated the scene and the copy. The write is synced before return.
func (p Partition) RestoreConfirmedPrefix(g receipt.Generation, src *CopyImage, limit int64) (int64, error) {
	if limit < 0 {
		return 0, fmt.Errorf("%w: negative restore extent", ErrData)
	}
	dst, err := p.OpenGeneration(g, true)
	if err != nil {
		return 0, err
	}
	defer dst.Close()
	size, err := dst.Stat()
	if err != nil {
		return 0, err
	}
	if size != 0 {
		return 0, fmt.Errorf("%w: generation %d inode already holds %d bytes",
			ErrExternalBytes, g.Number, size)
	}
	if limit == 0 {
		if err := dst.Sync(); err != nil {
			return 0, err
		}
		return 0, nil
	}
	if _, err := io.CopyN(dst.file, src.file, limit); err != nil {
		return 0, fmt.Errorf("restore generation %d from rotation copy: %w", g.Number, err)
	}
	if err := dst.Sync(); err != nil {
		return 0, fmt.Errorf("sync restored generation %d: %w", g.Number, err)
	}
	after, err := dst.Stat()
	if err != nil {
		return 0, err
	}
	if after != limit {
		return 0, fmt.Errorf("%w: restored generation %d size %d expected %d",
			ErrData, g.Number, after, limit)
	}
	return limit, nil
}
