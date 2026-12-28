package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/emmansun/execyra/internal/scheduler"
)

func invalidRequest(message string) *scheduler.Error {
	return scheduler.NewError(http.StatusUnprocessableEntity, scheduler.CodeInvalidRequest, message, nil)
}

func payloadTooLarge() *scheduler.Error {
	return scheduler.NewError(http.StatusRequestEntityTooLarge, CodePayloadTooLarge,
		"request body exceeds the maximum allowed size", nil)
}

// decodeJSONBody enforces the strict JSON contract shared by every endpoint:
// body <= maxBytes (413), JSON object root, duplicate keys rejected at any
// depth, unknown fields rejected, single JSON value. Every failure is either a
// 413 PAYLOAD_TOO_LARGE or 422 INVALID_REQUEST.
func decodeJSONBody(r *http.Request, maxBytes int64, dst any) *scheduler.Error {
	if maxBytes <= 0 {
		maxBytes = defaultMaxBodyBytes
	}
	if r.Body == nil {
		return invalidRequest("request body is required")
	}
	if r.ContentLength > maxBytes {
		return payloadTooLarge()
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil {
		return invalidRequest("request body could not be read")
	}
	if int64(len(data)) > maxBytes {
		return payloadTooLarge()
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return invalidRequest("request body is required")
	}
	if trimmed[0] != '{' {
		return invalidRequest("request body must be a JSON object")
	}
	if apiErr := validateStrictJSONObject(trimmed); apiErr != nil {
		return apiErr
	}
	return decodeTypedJSON(trimmed, dst)
}

// validateStrictJSONObject walks the token stream to reject malformed JSON,
// trailing data and duplicate object keys before typed decoding.
func validateStrictJSONObject(data []byte) *scheduler.Error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return invalidRequest("request body is not valid JSON")
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return invalidRequest("request body must be a JSON object")
	}
	if apiErr := walkJSONObject(dec); apiErr != nil {
		return apiErr
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return invalidRequest("request body is not valid JSON")
	}
	return nil
}

func walkJSONObject(dec *json.Decoder) *scheduler.Error {
	seen := make(map[string]struct{})
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return invalidRequest("request body is not valid JSON")
		}
		key, ok := tok.(string)
		if !ok {
			return invalidRequest("request body is not valid JSON")
		}
		if _, dup := seen[key]; dup {
			return invalidRequest("request body contains duplicate JSON keys")
		}
		seen[key] = struct{}{}
		if apiErr := walkJSONValue(dec); apiErr != nil {
			return apiErr
		}
	}
	tok, err := dec.Token()
	if err != nil {
		return invalidRequest("request body is not valid JSON")
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '}' {
		return invalidRequest("request body is not valid JSON")
	}
	return nil
}

func walkJSONArray(dec *json.Decoder) *scheduler.Error {
	for dec.More() {
		if apiErr := walkJSONValue(dec); apiErr != nil {
			return apiErr
		}
	}
	tok, err := dec.Token()
	if err != nil {
		return invalidRequest("request body is not valid JSON")
	}
	if delim, ok := tok.(json.Delim); !ok || delim != ']' {
		return invalidRequest("request body is not valid JSON")
	}
	return nil
}

func walkJSONValue(dec *json.Decoder) *scheduler.Error {
	tok, err := dec.Token()
	if err != nil {
		return invalidRequest("request body is not valid JSON")
	}
	if delim, ok := tok.(json.Delim); ok {
		switch delim {
		case '{':
			return walkJSONObject(dec)
		case '[':
			return walkJSONArray(dec)
		default:
			return invalidRequest("request body is not valid JSON")
		}
	}
	return nil
}

func decodeTypedJSON(data []byte, dst any) *scheduler.Error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &typeErr) {
			return invalidRequest("request body has an invalid field type")
		}
		if strings.HasPrefix(err.Error(), "json: unknown field ") {
			return invalidRequest("request body contains unknown fields")
		}
		return invalidRequest("request body is not valid JSON")
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return invalidRequest("request body is not valid JSON")
	}
	return nil
}

// validationError builds a 422 INVALID_REQUEST carrying the offending field.
func validationError(field, message string) *scheduler.Error {
	return scheduler.NewError(http.StatusUnprocessableEntity, scheduler.CodeInvalidRequest, message,
		map[string]any{"field": field})
}
