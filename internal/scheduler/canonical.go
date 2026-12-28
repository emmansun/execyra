package scheduler

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
)

// CanonicalCapabilities normalizes a capabilities JSON object into compact
// canonical JSON with sorted keys (encoding/json sorts map keys). An absent
// value becomes {}. Non-object values and malformed JSON are rejected.
func CanonicalCapabilities(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return json.RawMessage(`{}`), nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, errors.New("capabilities contains trailing JSON data")
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, errors.New("capabilities must be a JSON object")
	}
	data, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(data), nil
}
