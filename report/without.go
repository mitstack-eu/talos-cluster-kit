package report

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"
)

// WithoutNodes is r with the nodes named by gone taken out of its node list, and the rest of its body as it was.
func (r Read) WithoutNodes(gone func(name string) bool) (Read, error) {
	var body map[string]json.RawMessage
	if err := json.Unmarshal(r.Body, &body); err != nil {
		return Read{}, fmt.Errorf("the node report read at %s cannot be read: %w", r.At.UTC().Format(time.RFC3339), err)
	}
	var nodes []json.RawMessage
	if raw, ok := body["nodes"]; ok {
		if err := json.Unmarshal(raw, &nodes); err != nil {
			return Read{}, fmt.Errorf("the nodes of the node report read at %s cannot be read: %w", r.At.UTC().Format(time.RFC3339), err)
		}
	}
	kept := slices.DeleteFunc(slices.Clone(nodes), func(raw json.RawMessage) bool {
		var n struct {
			Name string `json:"name"`
		}
		return json.Unmarshal(raw, &n) == nil && gone(n.Name)
	})
	if len(kept) == len(nodes) {
		return r, nil
	}
	encoded, err := json.Marshal(kept)
	if err != nil {
		return Read{}, err
	}
	body["nodes"] = encoded
	if r.Body, err = json.Marshal(body); err != nil {
		return Read{}, err
	}
	return r, nil
}
