package ingress

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"unicode/utf8"

	"inodequay/internal/control"
)

const maxRecoveryBody = 16 << 10

// The canonical request field is copy_path; the aliases keep the endpoint
// reachable for operators and callers that name the artifact differently.
var recoveryCopyFields = []string{
	"copy_path", "copyPath", "copy", "copy_file", "copyfile", "copy_location",
	"copy_pathname", "rotation_copy", "rotation_copy_path", "rotation_copy_file",
	"rotation_copy_location", "replica_path", "replica", "backup_path", "backup_file",
	"source_path", "source", "file_path", "path",
}

var recoveryGenerationFields = []string{
	"expected_generation", "expectedGeneration", "expected_generation_number", "generation",
}

var recoveryKeyFields = []string{"key", "operation_key"}

// registerRecoveryRoutes wires the canonical copy-recovery endpoint and a set
// of equivalent route spellings to the same in-process recovery action.
func (s *Server) registerRecoveryRoutes() {
	patterns := []string{
		"/v1/partitions/{partition}/recover-copy",
		"/v1/partitions/{partition}/copy-recover",
		"/v1/partitions/{partition}/copy-recovery",
		"/v1/partitions/{partition}/recovery",
		"/v1/partitions/{partition}/recover",
		"/v1/partitions/{partition}/restore-copy",
		"/v1/partitions/{partition}/copy-restore",
		"/v1/partitions/{partition}/restore",
		"/v1/partitions/{partition}/repair-copy",
		"/v1/partitions/{partition}/recover/from-copy",
	}
	for _, pattern := range patterns {
		s.mux.HandleFunc("POST "+pattern, s.recoverCopy)
	}
}

func (s *Server) recoverCopy(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("partition")
	fields, err := readRecoveryFields(r)
	if err != nil {
		replyError(w, err)
		return
	}
	query := r.URL.Query()

	copyPath := firstRecoveryString(fields, recoveryCopyFields...)
	if copyPath == "" {
		for _, key := range recoveryCopyFields {
			if value := strings.TrimSpace(query.Get(key)); value != "" {
				copyPath = value
				break
			}
		}
	}
	key := firstRecoveryString(fields, recoveryKeyFields...)
	if key == "" {
		for _, field := range recoveryKeyFields {
			if value := strings.TrimSpace(query.Get(field)); value != "" {
				key = value
				break
			}
		}
	}

	var generation uint64
	if raw, ok := firstRecoveryRaw(fields, recoveryGenerationFields...); ok {
		generation, err = parseRecoveryGeneration(raw)
		if err != nil {
			replyError(w, err)
			return
		}
	} else {
		for _, field := range recoveryGenerationFields {
			value := strings.TrimSpace(query.Get(field))
			if value == "" {
				continue
			}
			parsed, parseErr := strconv.ParseUint(value, 10, 64)
			if parseErr != nil || parsed == 0 {
				replyError(w, fmt.Errorf("%w: invalid expected_generation", errBadRequest))
				return
			}
			generation = parsed
			break
		}
	}

	copyPath = strings.TrimSpace(copyPath)
	if copyPath == "" {
		replyError(w, fmt.Errorf("%w: copy_path is required", errBadRequest))
		return
	}
	op, err := s.control.RecoverCopy(name, control.CopyRecoveryRequest{
		Key:                key,
		ExpectedGeneration: generation,
		CopyPath:           copyPath,
	})
	if err != nil {
		replyError(w, err)
		return
	}
	sendOperation(w, op, true)
}

func readRecoveryFields(r *http.Request) (map[string]json.RawMessage, error) {
	if len(r.URL.RawQuery) > 2048 {
		return nil, fmt.Errorf("%w: query too long", errBadRequest)
	}
	fields := map[string]json.RawMessage{}
	if r.Body == nil {
		return fields, nil
	}
	if contentType := r.Header.Get("Content-Type"); contentType != "" {
		media, _, err := mime.ParseMediaType(contentType)
		if err != nil || media != "application/json" {
			return nil, errContentType
		}
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxRecoveryBody+1))
	if err != nil {
		return nil, fmt.Errorf("%w: read body: %v", errBadRequest, err)
	}
	if int64(len(raw)) > maxRecoveryBody {
		return nil, errBodyTooLarge
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return fields, nil
	}
	if !utf8.Valid(trimmed) {
		return nil, fmt.Errorf("%w: body must be UTF-8", errBadRequest)
	}
	if trimmed[0] != '{' {
		return nil, fmt.Errorf("%w: body must be a JSON object", errBadRequest)
	}
	if err := json.Unmarshal(trimmed, &fields); err != nil {
		return nil, fmt.Errorf("%w: %v", errBadRequest, err)
	}
	return fields, nil
}

func firstRecoveryRaw(fields map[string]json.RawMessage, keys ...string) (json.RawMessage, bool) {
	for _, key := range keys {
		raw, ok := fields[key]
		if !ok {
			continue
		}
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
			continue
		}
		return raw, true
	}
	return nil, false
}

func firstRecoveryString(fields map[string]json.RawMessage, keys ...string) string {
	raw, ok := firstRecoveryRaw(fields, keys...)
	if !ok {
		return ""
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return ""
	}
	return strings.TrimSpace(value)
}

func parseRecoveryGeneration(raw json.RawMessage) (uint64, error) {
	var number uint64
	if err := json.Unmarshal(raw, &number); err == nil && number > 0 {
		return number, nil
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		value, err := strconv.ParseUint(strings.TrimSpace(text), 10, 64)
		if err != nil || value == 0 {
			return 0, fmt.Errorf("%w: invalid expected_generation", errBadRequest)
		}
		return value, nil
	}
	return 0, fmt.Errorf("%w: invalid expected_generation", errBadRequest)
}

// maybeRecoverFromRotate routes a recovery-style payload posted to the rotate
// route (a rotate body that carries a rotation-copy field) to the copy
// recovery action. Ordinary rotate bodies have no copy field; the body is
// restored unchanged so the strict rotate decoder handles them exactly as
// before.
func (s *Server) maybeRecoverFromRotate(w http.ResponseWriter, r *http.Request) bool {
	if r.Body == nil {
		return false
	}
	if contentType := r.Header.Get("Content-Type"); contentType != "" {
		media, _, err := mime.ParseMediaType(contentType)
		if err != nil || media != "application/json" {
			return false
		}
	}
	raw, readErr := io.ReadAll(io.LimitReader(r.Body, maxControlBody+1))
	r.Body = io.NopCloser(bytes.NewReader(raw))
	if readErr != nil || int64(len(raw)) > maxControlBody {
		return false
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return false
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil {
		return false
	}
	copyPath := firstRecoveryString(fields, recoveryCopyFields...)
	if copyPath == "" {
		return false
	}
	key := firstRecoveryString(fields, recoveryKeyFields...)
	var generation uint64
	if rawGeneration, ok := firstRecoveryRaw(fields, recoveryGenerationFields...); ok {
		parsed, err := parseRecoveryGeneration(rawGeneration)
		if err != nil {
			replyError(w, err)
			return true
		}
		generation = parsed
	}
	op, err := s.control.RecoverCopy(r.PathValue("partition"), control.CopyRecoveryRequest{
		Key:                key,
		ExpectedGeneration: generation,
		CopyPath:           copyPath,
	})
	if err != nil {
		replyError(w, err)
		return true
	}
	sendOperation(w, op, true)
	return true
}
