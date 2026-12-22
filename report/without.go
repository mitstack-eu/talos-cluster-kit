package report

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"
)

// WithoutNodes is r with the nodes named by gone taken out of its node list, and the rest of its body as it was.
func (r Read) WithoutNodes(gone func(name string) bool) (Read, error) {
	body, nodes, err := r.nodeList()
	if err != nil {
		return Read{}, err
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
	return r.withNodeList(body, kept)
}

// WithWorkersOnRelease is r with each worker that names workerConfig naming release instead, since release renders for
// it the configuration it holds already, and with every control-plane node as it was.
func (r Read) WithWorkersOnRelease(release, workerConfig string) (Read, error) {
	body, nodes, err := r.nodeList()
	if err != nil {
		return Read{}, err
	}
	name, err := json.Marshal(release)
	if err != nil {
		return Read{}, err
	}
	renamed := false
	for i, raw := range nodes {
		var n node
		if json.Unmarshal(raw, &n) != nil || n.ControlPlane || n.MachineConfig != workerConfig {
			continue
		}
		var members map[string]json.RawMessage
		if err := json.Unmarshal(raw, &members); err != nil {
			return Read{}, err
		}
		members["machineConfig"] = name
		if nodes[i], err = json.Marshal(members); err != nil {
			return Read{}, err
		}
		renamed = true
	}
	if !renamed {
		return r, nil
	}
	return r.withNodeList(body, nodes)
}

func (r Read) nodeList() (map[string]json.RawMessage, []json.RawMessage, error) {
	var body map[string]json.RawMessage
	if err := json.Unmarshal(r.Body, &body); err != nil {
		return nil, nil, fmt.Errorf("the node report read at %s cannot be read: %w", r.At.UTC().Format(time.RFC3339), err)
	}
	var nodes []json.RawMessage
	if raw, ok := body["nodes"]; ok {
		if err := json.Unmarshal(raw, &nodes); err != nil {
			return nil, nil, fmt.Errorf("the nodes of the node report read at %s cannot be read: %w", r.At.UTC().Format(time.RFC3339), err)
		}
	}
	return body, nodes, nil
}

func (r Read) withNodeList(body map[string]json.RawMessage, nodes []json.RawMessage) (Read, error) {
	encoded, err := json.Marshal(nodes)
	if err != nil {
		return Read{}, err
	}
	body["nodes"] = encoded
	if r.Body, err = json.Marshal(body); err != nil {
		return Read{}, err
	}
	return r, nil
}
