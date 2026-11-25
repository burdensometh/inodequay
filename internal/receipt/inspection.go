package receipt

import (
	"fmt"
	"os"
)

func OpenReadOnly(path string) (*Ledger, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("receipt path is not a regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	actual, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}
	if !os.SameFile(info, actual) {
		file.Close()
		return nil, fmt.Errorf("receipt path changed while opening")
	}
	ledger := &Ledger{file: file, view: newView(), readOnly: true}
	if err := ledger.replay(); err != nil {
		file.Close()
		return nil, err
	}
	return ledger, nil
}
