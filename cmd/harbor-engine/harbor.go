package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

const (
	robotsPath = "/api/v2.0/robots"
	// robotDays is the life the engine gives a robot, so one whose answer or lease was lost stops logging in.
	robotDays = 2
	// answerLimit holds any answer to the calls below many times over.
	answerLimit = 1 << 20
)

// errorCode is the form of Harbor's error codes, the one part of an error answer that repeats nothing it was sent.
var errorCode = regexp.MustCompile(`^[A-Z_]+$`)

// harborClient calls the robot operations of Harbor's API, and no host but the one of the account it is given.
type harborClient struct {
	http *http.Client
}

func newHarborClient(timeout time.Duration) *harborClient {
	return &harborClient{http: &http.Client{
		Timeout: timeout,
		// A Transport with no Proxy leaves out the one the environment names.
		Transport:     &http.Transport{IdleConnTimeout: time.Minute},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// harborError is an answer of Harbor other than the one a call succeeds with.
type harborError struct {
	call   string
	status int
	// code is Harbor's error code, empty when the answer holds none, as one of a proxy in front of Harbor.
	code string
}

func (e *harborError) Error() string {
	return fmt.Sprintf("Harbor answered %s to %s", strings.TrimSpace(fmt.Sprintf("%d %s", e.status, e.code)), e.call)
}

// refusesAccount takes Harbor's own code, since a proxy's 401 or 403 says nothing of the account.
func (e *harborError) refusesAccount() bool {
	return e.code == "UNAUTHORIZED" || e.code == "FORBIDDEN"
}

// robot is a robot account as Harbor answers its creation.
type robot struct {
	ID     int64  `json:"id"`
	Name   string `json:"name"`
	Secret string `json:"secret"`
}

// check has Harbor list one robot, which it does only for an account it takes.
func (c *harborClient) check(ctx context.Context, as harborAccount) error {
	answer, err := c.call(ctx, as, http.MethodGet, robotsPath+"?page_size=1", nil, http.StatusOK)
	if err != nil {
		return err
	}
	var robots []json.RawMessage
	if json.Unmarshal(answer, &robots) != nil {
		return errors.New("the answer holds no list of robots, so the address may not be Harbor's")
	}
	return nil
}

func (c *harborClient) createRobot(ctx context.Context, as harborAccount, name, project string, push bool) (robot, error) {
	type access struct {
		Resource string `json:"resource"`
		Action   string `json:"action"`
	}
	allowed := []access{{"repository", "pull"}}
	if push {
		allowed = append(allowed, access{"repository", "push"})
	}
	answer, err := c.call(ctx, as, http.MethodPost, robotsPath, map[string]any{
		"name": name, "description": "One login through OpenBao, which deletes this robot once the login ends.",
		"level": "project", "duration": robotDays, "disable": false,
		"permissions": []map[string]any{{"kind": "project", "namespace": project, "access": allowed}},
	}, http.StatusCreated)
	if err != nil {
		return robot{}, err
	}
	var made robot
	if json.Unmarshal(answer, &made) != nil || made.ID <= 0 {
		return robot{}, fmt.Errorf("Harbor's answer to creating %s holds no robot, so one it made can log in for %d days", name, robotDays)
	}
	if made.Name == "" || made.Secret == "" {
		unusable := fmt.Errorf("Harbor's answer to creating %s holds no name or secret", name)
		return robot{}, errors.Join(unusable, c.deleteRobot(ctx, as, made.ID))
	}
	return made, nil
}

// deleteRobot succeeds once Harbor holds no robot of that id, which only Harbor's own code in a 404 proves.
func (c *harborClient) deleteRobot(ctx context.Context, as harborAccount, id int64) error {
	_, err := c.call(ctx, as, http.MethodDelete, fmt.Sprintf("%s/%d", robotsPath, id), nil, http.StatusOK)
	var answered *harborError
	if errors.As(err, &answered) && answered.status == http.StatusNotFound && answered.code == "NOT_FOUND" {
		return nil
	}
	return err
}

// call sends one request as the account and returns the answer's body once its status is want.
func (c *harborClient) call(ctx context.Context, as harborAccount, method, path string, body any, want int) ([]byte, error) {
	call := method + " " + path
	var sent io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("encoding %s: %w", call, err)
		}
		sent = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, as.URL+path, sent)
	if err != nil {
		return nil, fmt.Errorf("building %s: %w", call, withoutURL(err))
	}
	request.SetBasicAuth(as.Username, as.Password)
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Content-Type", "application/json")
	response, err := c.http.Do(request)
	if err != nil {
		return nil, fmt.Errorf("Harbor did not answer %s: %w", call, withoutURL(err))
	}
	defer response.Body.Close()
	answer, err := io.ReadAll(io.LimitReader(response.Body, answerLimit))
	if err != nil {
		return nil, fmt.Errorf("reading Harbor's answer to %s: %w", call, err)
	}
	if response.StatusCode != want {
		return nil, &harborError{call: call, status: response.StatusCode, code: codeIn(answer)}
	}
	return answer, nil
}

func withoutURL(err error) error {
	var wrapped *url.Error
	if errors.As(err, &wrapped) {
		return wrapped.Err
	}
	return err
}

func codeIn(answer []byte) string {
	var body struct {
		Errors []struct {
			Code string `json:"code"`
		} `json:"errors"`
	}
	if json.Unmarshal(answer, &body) != nil || len(body.Errors) == 0 || !errorCode.MatchString(body.Errors[0].Code) {
		return ""
	}
	return body.Errors[0].Code
}
