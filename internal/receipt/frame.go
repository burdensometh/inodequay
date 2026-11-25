package receipt

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

var magic = [4]byte{'I', 'Q', 'R', '1'}

const headerSize = 12
const trailerSize = 4

func encode(tx Commit) ([]byte, error) {
	payload, err := json.Marshal(tx)
	if err != nil {
		return nil, fmt.Errorf("encode receipt frame: %w", err)
	}
	if len(payload) == 0 || len(payload) > MaxFrame {
		return nil, fmt.Errorf("invalid receipt frame size %d", len(payload))
	}
	buf := make([]byte, headerSize+len(payload)+trailerSize)
	copy(buf, magic[:])
	binary.BigEndian.PutUint32(buf[4:8], uint32(len(payload)))
	binary.BigEndian.PutUint32(buf[8:12], ^uint32(len(payload)))
	copy(buf[headerSize:], payload)
	binary.BigEndian.PutUint32(buf[headerSize+len(payload):], crc32.ChecksumIEEE(payload))
	return buf, nil
}

func readFrame(r io.Reader) (Commit, int64, error) {
	var header [headerSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return Commit{}, 0, err
	}
	if !bytes.Equal(header[:4], magic[:]) {
		return Commit{}, 0, fmt.Errorf("%w: bad frame signature", ErrCorrupt)
	}
	size := binary.BigEndian.Uint32(header[4:8])
	inverse := binary.BigEndian.Uint32(header[8:])
	if size != ^inverse || size == 0 || size > MaxFrame {
		return Commit{}, 0, fmt.Errorf("%w: bad frame length", ErrCorrupt)
	}
	body := make([]byte, int(size)+trailerSize)
	if _, err := io.ReadFull(r, body); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return Commit{}, 0, err
	}
	payload := body[:size]
	if crc32.ChecksumIEEE(payload) != binary.BigEndian.Uint32(body[size:]) {
		return Commit{}, 0, fmt.Errorf("%w: receipt checksum mismatch", ErrCorrupt)
	}
	tx, err := decode(payload)
	return tx, int64(headerSize) + int64(size) + int64(trailerSize), err
}

func decode(payload []byte) (Commit, error) {
	var tx Commit
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&tx); err != nil {
		return Commit{}, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return Commit{}, fmt.Errorf("%w: trailing data", ErrCorrupt)
	}
	return tx, nil
}
