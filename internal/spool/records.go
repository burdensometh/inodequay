package spool

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode/utf8"

	"inodequay/internal/receipt"
)

const (
	MaxSampleBytes = 16 << 10
	MaxBatchBytes  = 1 << 20
	MaxNoteBytes   = 4096
	MaxLabels      = 16
)

var ErrSample = errors.New("invalid sample")

type Sample struct {
	Sequence uint64            `json:"sequence"`
	Source   string            `json:"source"`
	Metric   string            `json:"metric"`
	At       string            `json:"at"`
	Value    int64             `json:"value"`
	Labels   map[string]string `json:"labels,omitempty"`
	Note     string            `json:"note,omitempty"`
}

type Encoded struct {
	Sequence uint64
	Data     []byte
	Hash     string
}

func NameOK(s string) bool {
	if len(s) < 1 || len(s) > 64 || !lowerDigit(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		b := s[i]
		if !lowerDigit(b) && b != '-' && b != '_' && b != '.' {
			return false
		}
	}
	return true
}

func lowerDigit(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9')
}

func Normalize(sample Sample) (Sample, error) {
	if sample.Sequence == 0 {
		return Sample{}, fmt.Errorf("%w: sequence is required", ErrSample)
	}
	if !NameOK(sample.Source) || !NameOK(sample.Metric) {
		return Sample{}, fmt.Errorf("%w: invalid source or metric", ErrSample)
	}
	at, err := time.Parse(time.RFC3339Nano, sample.At)
	if err != nil || at.Year() < 1 || at.UTC().Year() < 1 || at.UTC().Year() > 9999 {
		return Sample{}, fmt.Errorf("%w: invalid timestamp", ErrSample)
	}
	sample.At = at.UTC().Format(time.RFC3339Nano)
	if len(sample.Labels) > MaxLabels {
		return Sample{}, fmt.Errorf("%w: too many labels", ErrSample)
	}
	for key, value := range sample.Labels {
		if !NameOK(key) || len(value) > 256 || !utf8.ValidString(value) || strings.ContainsRune(value, 0) {
			return Sample{}, fmt.Errorf("%w: invalid label %q", ErrSample, key)
		}
	}
	if len(sample.Note) > MaxNoteBytes || !utf8.ValidString(sample.Note) || strings.ContainsRune(sample.Note, 0) {
		return Sample{}, fmt.Errorf("%w: invalid note", ErrSample)
	}
	return sample, nil
}

func Encode(sample Sample) (Encoded, error) {
	normalized, err := Normalize(sample)
	if err != nil {
		return Encoded{}, err
	}
	line, err := json.Marshal(normalized)
	if err != nil {
		return Encoded{}, err
	}
	if len(line)+1 > MaxSampleBytes {
		return Encoded{}, fmt.Errorf("%w: encoded sample exceeds %d bytes", ErrSample, MaxSampleBytes)
	}
	line = append(line, '\n')
	return Encoded{Sequence: sample.Sequence, Data: line, Hash: receipt.Digest(line)}, nil
}

func EncodeBatch(samples []Sample) ([]Encoded, error) {
	if len(samples) < 1 || len(samples) > receipt.MaxBatch {
		return nil, fmt.Errorf("%w: batch must contain 1–%d samples", ErrSample, receipt.MaxBatch)
	}
	total := 0
	out := make([]Encoded, 0, len(samples))
	var previous uint64
	for i, sample := range samples {
		if i > 0 && (sample.Sequence <= previous || sample.Sequence-previous != 1) {
			return nil, fmt.Errorf("%w: noncontiguous batch at index %d", ErrSample, i)
		}
		item, err := Encode(sample)
		if err != nil {
			return nil, fmt.Errorf("sample %d: %w", i, err)
		}
		total += len(item.Data)
		if total > MaxBatchBytes {
			return nil, fmt.Errorf("%w: encoded batch exceeds %d bytes", ErrSample, MaxBatchBytes)
		}
		out = append(out, item)
		previous = sample.Sequence
	}
	return out, nil
}

func Decode(line []byte) (Sample, error) {
	if len(line) == 0 || len(line) > MaxSampleBytes || line[len(line)-1] != '\n' {
		return Sample{}, fmt.Errorf("%w: invalid line framing", ErrSample)
	}
	if bytes.IndexByte(line[:len(line)-1], '\n') != -1 {
		return Sample{}, fmt.Errorf("%w: embedded line break", ErrSample)
	}
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.DisallowUnknownFields()
	var sample Sample
	if err := dec.Decode(&sample); err != nil {
		return Sample{}, fmt.Errorf("%w: %v", ErrSample, err)
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return Sample{}, fmt.Errorf("%w: trailing value", ErrSample)
	}
	return Normalize(sample)
}
