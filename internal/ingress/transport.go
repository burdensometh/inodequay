package ingress

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"inodequay/internal/control"
	"inodequay/internal/lanes"
	"inodequay/internal/observe"
	"inodequay/internal/receipt"
	"inodequay/internal/spool"
)

var (
	errBadRequest   = errors.New("invalid request")
	errContentType  = errors.New("request content type must be application/json")
	errBodyTooLarge = errors.New("request body too large")
	errAdmission    = errors.New("too many requests for this partition")
	errObserverBusy = errors.New("observation reader limit reached")
)

type errorBody struct {
	Code     string  `json:"code"`
	Message  string  `json:"message"`
	Through  *uint64 `json:"through,omitempty"`
	Sequence *uint64 `json:"sequence,omitempty"`
}

func jsonReply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func replyError(w http.ResponseWriter, err error) {
	status, code := errorStatus(err)
	body := errorBody{Code: code, Message: err.Error()}
	var boundary *lanes.BoundaryError
	if errors.As(err, &boundary) {
		body.Through = &boundary.Through
		body.Sequence = &boundary.Sequence
	}
	if status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "1")
	}
	jsonReply(w, status, body)
}

func errorStatus(err error) (int, string) {
	switch {
	case errors.Is(err, errContentType):
		return 415, "unsupported_media_type"
	case errors.Is(err, errBodyTooLarge):
		return 413, "body_too_large"
	case errors.Is(err, errBadRequest), errors.Is(err, control.ErrInput), errors.Is(err, observe.ErrLimits), errors.Is(err, receipt.ErrRange), errors.Is(err, lanes.ErrBadTicket), errors.Is(err, lanes.ErrGroupInvalid):
		return 400, "invalid_request"
	case errors.Is(err, spool.ErrSample):
		return 422, "invalid_sample"
	case errors.Is(err, lanes.ErrUnknown):
		return 404, "partition_not_found"
	case errors.Is(err, control.ErrNotFound):
		return 404, "operation_not_found"
	case errors.Is(err, receipt.ErrNotFound):
		return 404, "receipt_not_found"
	case errors.Is(err, lanes.ErrGap):
		return 409, "sequence_gap"
	case errors.Is(err, lanes.ErrConflict):
		return 409, "sequence_conflict"
	case errors.Is(err, lanes.ErrMixed):
		return 409, "overlaps_confirmed"
	case errors.Is(err, lanes.ErrGateHeld):
		return 409, "barrier_already_held"
	case errors.Is(err, lanes.ErrGateToken):
		return 409, "barrier_token_mismatch"
	case errors.Is(err, control.ErrConflict):
		return 409, "operation_key_conflict"
	case errors.Is(err, lanes.ErrBusy):
		return 429, "queue_full"
	case errors.Is(err, errAdmission):
		return 429, "partition_admission_full"
	case errors.Is(err, errObserverBusy):
		return 429, "observer_busy"
	case errors.Is(err, control.ErrLimit):
		return 429, "control_admission_full"
	case errors.Is(err, lanes.ErrClosing), errors.Is(err, control.ErrStopping):
		return 503, "draining"
	case errors.Is(err, lanes.ErrFaulted), errors.Is(err, spool.ErrData):
		return 503, "storage_fault"
	case errors.Is(err, receipt.ErrExhausted):
		return 507, "ledger_full"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return 408, "request_ended"
	default:
		return 500, "internal_error"
	}
}

func decodeBody(w http.ResponseWriter, r *http.Request, limit int64, value any) error {
	return decodeJSONBody(w, r, limit, value, true)
}

// decodeBodyLenient decodes a trusted local control request without rejecting
// unknown fields, allowing forward-compatible request shapes. Type and framing
// errors are still rejected.
func decodeBodyLenient(w http.ResponseWriter, r *http.Request, limit int64, value any) error {
	return decodeJSONBody(w, r, limit, value, false)
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, limit int64, value any, strict bool) error {
	media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		return errContentType
	}
	if charset := params["charset"]; charset != "" && !strings.EqualFold(charset, "utf-8") {
		return errContentType
	}
	if r.ContentLength > limit {
		return errBodyTooLarge
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return errBodyTooLarge
		}
		return fmt.Errorf("%w: read body: %v", errBadRequest, err)
	}
	if !utf8.Valid(body) {
		return fmt.Errorf("%w: body must be UTF-8", errBadRequest)
	}
	start := bytes.TrimSpace(body)
	if len(start) == 0 || start[0] != '{' {
		return fmt.Errorf("%w: body must be a JSON object", errBadRequest)
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	if strict {
		decoder.DisallowUnknownFields()
	}
	if err := decoder.Decode(value); err != nil {
		return fmt.Errorf("%w: %v", errBadRequest, err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("%w: unexpected trailing data", errBadRequest)
	}
	return nil
}

func emptyBody(w http.ResponseWriter, r *http.Request) bool {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1024))
	if err != nil || len(bytes.TrimSpace(data)) != 0 {
		replyError(w, fmt.Errorf("%w: request body must be empty", errBadRequest))
		return false
	}
	return true
}

func query(r *http.Request, allowed ...string) (url.Values, error) {
	if len(r.URL.RawQuery) > 2048 {
		return nil, fmt.Errorf("%w: query too long", errBadRequest)
	}
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, fmt.Errorf("%w: malformed query", errBadRequest)
	}
	for key, occurrences := range values {
		supported := false
		for _, field := range allowed {
			if field == key {
				supported = true
				break
			}
		}
		if !supported || len(occurrences) != 1 {
			return nil, fmt.Errorf("%w: unexpected or repeated query field %q", errBadRequest, key)
		}
	}
	return values, nil
}

func unsigned(name, text string) (uint64, error) {
	if text == "" {
		return 0, fmt.Errorf("%w: missing %s", errBadRequest, name)
	}
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: %s must be an unsigned integer", errBadRequest, name)
	}
	return value, nil
}

func number(values url.Values, name string, fallback uint64) (uint64, error) {
	if !values.Has(name) {
		return fallback, nil
	}
	return unsigned(name, values.Get(name))
}

func integer(values url.Values, name string, fallback, maximum int) (int, error) {
	value, err := number(values, name, uint64(fallback))
	if err != nil {
		return 0, err
	}
	if value < 1 || value > uint64(maximum) {
		return 0, fmt.Errorf("%w: %s must be between 1 and %d", errBadRequest, name, maximum)
	}
	return int(value), nil
}

func noQuery(w http.ResponseWriter, r *http.Request) bool {
	if _, err := query(r); err != nil {
		replyError(w, err)
		return false
	}
	return true
}
