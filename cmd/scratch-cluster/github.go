package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const githubAPI = "https://api.github.com"

// gitHub calls GitHub with the scratch token, which no message the run prints ever holds; owner is the test organisation.
type gitHub struct {
	owner, token string
	http         *http.Client
}

func newGitHub(in inputs) gitHub {
	return gitHub{owner: in.githubOwner, token: in.githubToken, http: &http.Client{Timeout: 30 * time.Second}}
}

func (g gitHub) call(ctx context.Context, method, path string, into any) (int, error) {
	return g.send(ctx, method, path, "application/vnd.github+json", nil, into)
}

func (g gitHub) put(ctx context.Context, path string, body any) error {
	_, err := g.send(ctx, http.MethodPut, path, "application/vnd.github+json", body, nil)
	return err
}

// raw asks for a file's content as it stands, since the JSON form wraps it in base64.
func (g gitHub) raw(ctx context.Context, path string, into *string) error {
	_, err := g.send(ctx, http.MethodGet, path, "application/vnd.github.raw+json", nil, into)
	return err
}

func (g gitHub) send(ctx context.Context, method, path, accept string, sent, into any) (int, error) {
	var content io.Reader
	if sent != nil {
		data, err := json.Marshal(sent)
		if err != nil {
			return 0, err
		}
		content = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, githubAPI+path, content)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+g.token)
	req.Header.Set("Accept", accept)
	resp, err := g.http.Do(req)
	if err != nil {
		return 0, fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return resp.StatusCode, err
	}
	if resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("%s %s answered %d: %s", method, path, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if s, ok := into.(*string); ok {
		*s = string(body)
		return resp.StatusCode, nil
	}
	if into != nil && len(body) > 0 {
		return resp.StatusCode, json.Unmarshal(body, into)
	}
	return resp.StatusCode, nil
}

func (g gitHub) org() string { return "/orgs/" + url.PathEscape(g.owner) }

// repositories lists the organisation's repositories with their topics, read from each one's own endpoint.
func (g gitHub) repositories(ctx context.Context) ([]repository, error) {
	var repos []repository
	for page := 1; ; page++ {
		var listed []struct {
			Name string `json:"name"`
		}
		if _, err := g.call(ctx, http.MethodGet, fmt.Sprintf("%s/repos?per_page=100&page=%d", g.org(), page), &listed); err != nil {
			return nil, err
		}
		for _, r := range listed {
			var topics struct {
				Names []string `json:"names"`
			}
			if _, err := g.call(ctx, http.MethodGet, "/repos/"+url.PathEscape(g.owner)+"/"+url.PathEscape(r.Name)+"/topics", &topics); err != nil {
				return nil, err
			}
			repos = append(repos, repository{Name: r.Name, Topics: topics.Names})
		}
		if len(listed) < 100 {
			return repos, nil
		}
	}
}

// guardOwner refuses, before the run makes anything, an owner already holding a repository of the run's name it never made.
func guardOwner(ctx context.Context, g gitHub, l runLabel) error {
	repos, err := g.repositories(ctx)
	if err != nil {
		return refuse("reading the repositories of the organisation %s names: %v", keyGitHubOwner, err)
	}
	if err := refuseTakenRepository(l, repos); err != nil {
		return refuse("%v", err)
	}
	return nil
}

type packageVersion struct {
	ID       int64 `json:"id"`
	Metadata struct {
		Container struct {
			Tags []string `json:"tags"`
		} `json:"container"`
	} `json:"metadata"`
}

func (g gitHub) toolsPackagePath() string {
	return "/orgs/" + url.PathEscape(toolsOwner) + "/packages/container/" + toolsPackage
}

// toolsVersions lists the versions of the kit's tools package, which always exists, so a 404 is a token that cannot see
// it.
func (g gitHub) toolsVersions(ctx context.Context) ([]packageVersion, error) {
	var versions []packageVersion
	for page := 1; ; page++ {
		var listed []packageVersion
		if _, err := g.call(ctx, http.MethodGet, fmt.Sprintf("%s/versions?per_page=100&page=%d", g.toolsPackagePath(), page), &listed); err != nil {
			return nil, err
		}
		versions = append(versions, listed...)
		if len(listed) < 100 {
			return versions, nil
		}
	}
}
