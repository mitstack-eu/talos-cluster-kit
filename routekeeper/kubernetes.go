package routekeeper

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

// Kubernetes is the cluster's own API, called as the account whose token Token reads anew for each call.
type Kubernetes struct {
	URL   string
	HTTP  *http.Client
	Token func() (string, error)
}

// SecretItem reads one item of a Secret, whose value no error it returns holds.
func (k Kubernetes) SecretItem(ctx context.Context, namespace, name, item string) (string, error) {
	var secret struct {
		Data map[string][]byte `json:"data"`
	}
	path := "/api/v1/namespaces/" + namespace + "/secrets/" + name
	status, err := k.call(ctx, http.MethodGet, path, nil, &secret)
	if err != nil {
		return "", err
	}
	if status != http.StatusOK {
		return "", refused(http.MethodGet, path, status)
	}
	if len(secret.Data[item]) == 0 {
		return "", fmt.Errorf("the Secret %s/%s holds no %s", namespace, name, item)
	}
	return string(secret.Data[item]), nil
}

// call leaves an answer of 300 or above to its caller, since a missing Lease or a conflicting write is no failure.
func (k Kubernetes) call(ctx context.Context, method, path string, in, out any) (int, error) {
	token, err := k.Token()
	if err != nil {
		return 0, fmt.Errorf("reading the account's token: %w", err)
	}
	var body io.Reader
	if in != nil {
		sent, err := json.Marshal(in)
		if err != nil {
			return 0, fmt.Errorf("encoding the body of %s %s: %w", method, path, err)
		}
		body = bytes.NewReader(sent)
	}
	request, err := http.NewRequestWithContext(ctx, method, k.URL+path, body)
	if err != nil {
		return 0, fmt.Errorf("asking the Kubernetes API: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	response, err := k.HTTP.Do(request)
	if err != nil {
		return 0, fmt.Errorf("asking the Kubernetes API: %w", err)
	}
	defer response.Body.Close()
	if response.StatusCode >= http.StatusMultipleChoices {
		return response.StatusCode, nil
	}
	if err := json.NewDecoder(response.Body).Decode(out); err != nil {
		return 0, fmt.Errorf("reading the Kubernetes API's answer to %s %s: %w", method, path, err)
	}
	return response.StatusCode, nil
}

func refused(method, path string, status int) error {
	return fmt.Errorf("the Kubernetes API answered %s %s with %d", method, path, status)
}
