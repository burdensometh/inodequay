package spool

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"inodequay/internal/receipt"
)

func tempPartition(t *testing.T) Partition {
	t.Helper()
	root, err := OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	p, err := root.Partition("north")
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func generationOf(t *testing.T, path string, number, offset uint64) receipt.Generation {
	t.Helper()
	id := statIdentity(t, path)
	return receipt.Generation{Number: number, Identity: id, After: offset, PublishedAt: "2026-01-02T03:04:05Z"}
}

func statIdentity(t *testing.T, path string) receipt.Identity {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	id, _, err := identity(info)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestAdoptArchiveRejectsCopies(t *testing.T) {
	p := tempPartition(t)
	original := filepath.Join(t.TempDir(), "original.log")
	content := []byte("{\"sequence\":1}\n")
	if err := os.WriteFile(original, content, 0o600); err != nil {
		t.Fatal(err)
	}
	g := generationOf(t, original, 7, 1)
	verify := func(*Object) error { return nil }
	if err := p.AdoptArchive(original, g, int64(len(content)), verify); err != nil {
		t.Fatalf("original rejected: %v", err)
	}

	copyPath := filepath.Join(t.TempDir(), "copy.log")
	if err := os.WriteFile(copyPath, content, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := p.AdoptArchive(copyPath, g, int64(len(content)), verify); !errors.Is(err, ErrObject) {
		t.Fatalf("identical copy accepted: %v", err)
	}

	if err := os.WriteFile(original, append(content, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := p.AdoptArchive(original, g, int64(len(content)), verify); !errors.Is(err, ErrObject) {
		t.Fatalf("extended original accepted: %v", err)
	}
}

func TestAdoptArchiveRejectsFailedVerification(t *testing.T) {
	p := tempPartition(t)
	original := filepath.Join(t.TempDir(), "original.log")
	content := []byte("0123456789")
	if err := os.WriteFile(original, content, 0o600); err != nil {
		t.Fatal(err)
	}
	g := generationOf(t, original, 8, 0)
	verify := func(*Object) error { return errors.New("checksum mismatch") }
	if err := p.AdoptArchive(original, g, 10, verify); !errors.Is(err, ErrObject) {
		t.Fatalf("failed verification accepted: %v", err)
	}
}
