package store

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// jsonMarshal encodes v deterministically enough for storage: map keys sorted
// by encoding/json and no HTML escaping. Numbers embedded as json.Number are
// preserved verbatim.
func jsonMarshal(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

func mustJSON(v any) string {
	b, err := jsonMarshal(v)
	if err != nil {
		return "null"
	}
	return string(b)
}

// decodeUseNumber decodes JSON keeping numbers as json.Number so node config
// maps survive a round trip without float formatting drift.
func decodeUseNumber(data []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("decode json: %w", err)
	}
	return nil
}
