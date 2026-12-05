package report

import (
	"encoding/json"
	"fmt"
	"regexp"

	"go.yaml.in/yaml/v4"
)

// ScaleUpRefusal is one node group the cluster autoscaler backs off from, since its last order failed: Code is the
// error code Hetzner answered, or the autoscaler's own where its message names none.
type ScaleUpRefusal struct {
	Group, Code, Message string
}

// hetznerCode finds the code the Hetzner provider puts in brackets, before the request's ID, in a failed order's message.
var hetznerCode = regexp.MustCompile(`\(([a-z_]+)[,)]`)

// ScaleUpRefusals are the node groups the autoscaler's status, as the report carries it, reads backing off from a
// failed order, none when the report carries no status.
func (r Read) ScaleUpRefusals() ([]ScaleUpRefusal, error) {
	var b struct {
		AutoscalerStatus string `json:"autoscalerStatus"`
	}
	if err := json.Unmarshal(r.Body, &b); err != nil {
		return nil, fmt.Errorf("the node report cannot be read: %w", err)
	}
	if b.AutoscalerStatus == "" {
		return nil, nil
	}
	var status struct {
		NodeGroups []struct {
			Name    string `yaml:"name"`
			ScaleUp struct {
				Status      string `yaml:"status"`
				BackoffInfo struct {
					ErrorCode    string `yaml:"errorCode"`
					ErrorMessage string `yaml:"errorMessage"`
				} `yaml:"backoffInfo"`
			} `yaml:"scaleUp"`
		} `yaml:"nodeGroups"`
	}
	if err := yaml.Unmarshal([]byte(b.AutoscalerStatus), &status); err != nil {
		return nil, fmt.Errorf("the autoscaler's status the node report carries cannot be read: %w", err)
	}
	var refusals []ScaleUpRefusal
	for _, g := range status.NodeGroups {
		if g.ScaleUp.Status != "Backoff" {
			continue
		}
		info := g.ScaleUp.BackoffInfo
		code := info.ErrorCode
		if m := hetznerCode.FindStringSubmatch(info.ErrorMessage); m != nil {
			code = m[1]
		}
		refusals = append(refusals, ScaleUpRefusal{Group: g.Name, Code: code, Message: info.ErrorMessage})
	}
	return refusals, nil
}
