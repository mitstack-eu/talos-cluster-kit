package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/rollout"
)

const (
	slowPushBytes      = 32 << 20
	slowPushChunk      = 64 << 10
	traefikApplication = rollout.ApplicationPrefix + "traefik"
)

func parseSlowPush(value string) (time.Duration, error) {
	lasting, err := time.ParseDuration(value)
	if err != nil || lasting <= 0 {
		return 0, errors.New("it takes a time above zero, such as 90s")
	}
	return lasting, nil
}

// checkSlowPush sends the run's Harbor one slow layer over its public name, once Traefik runs what the cluster
// repository holds, since a kit that reads the cluster present may do so before an upgraded Traefik rolled out.
func checkSlowPush(ctx context.Context, in inputs, a *access, host string) error {
	err := awaitTraefik(ctx, a, func(ctx context.Context) (string, error) { return repositoryHead(ctx, in) })
	if err != nil {
		return err
	}
	say("sending one layer to %s, over at least %s", host, in.harborSlowPush)
	lines, err := pushSlowly(ctx, a, "https://"+host, &http.Client{}, in.harborSlowPush)
	for _, line := range lines {
		say("%s", line)
	}
	return err
}

func awaitTraefik(ctx context.Context, a *access, head func(context.Context) (string, error)) error {
	return awaitApplication(ctx, a, traefikApplication, head)
}

func repositoryHead(ctx context.Context, in inputs) (string, error) {
	var head struct {
		SHA string `json:"sha"`
	}
	repo := "/repos/" + url.PathEscape(in.githubOwner) + "/" + url.PathEscape(string(in.label)+"-cluster")
	_, err := newGitHub(in).call(ctx, http.MethodGet, repo+"/commits/HEAD", &head)
	return head.SHA, err
}

// awaitApplication reads the head again on each event, since the cluster's own Jobs commit to the repository too.
func awaitApplication(ctx context.Context, a *access, name string, head func(context.Context) (string, error)) error {
	return a.watch(ctx, applicationsPath, "Application "+name, name, checkJobWait, func(object json.RawMessage) (bool, error) {
		var app struct{ Status applicationStatus }
		if err := json.Unmarshal(object, &app); err != nil || !app.Status.wellAndSynced() {
			return false, err
		}
		want, err := head(ctx)
		if err != nil {
			return false, fmt.Errorf("reading the head of the cluster repository: %w", err)
		}
		return app.Status.Sync.Revision == want, nil
	})
}

// pushSlowly uploads one layer of random bytes to the registry at origin over at least lasting, reads it back by its
// digest, and returns a line for each reading, those up to the failure included.
func pushSlowly(ctx context.Context, a *access, origin string, client *http.Client, lasting time.Duration) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, lasting+checkJobWait)
	defer cancel()
	project, password, err := readCheckLogin(ctx, a)
	if err != nil {
		return nil, err
	}
	r := registryClient{http: client, origin: origin, repository: project + "/slow-push", actions: "push,pull", user: "admin", password: password}
	layer := make([]byte, slowPushBytes)
	if _, err := rand.Read(layer); err != nil {
		return nil, err
	}
	lines := []string{fmt.Sprintf("the slow push's layer holds %d bytes", len(layer))}
	uploaded, err := r.upload(ctx, layer, lasting)
	lines = append(lines, uploaded.lines()...)
	if err != nil {
		return lines, fmt.Errorf("the slow push failed: %w", err)
	}
	digest := fmt.Sprintf("sha256:%x", sha256.Sum256(layer))
	if err := r.finish(ctx, uploaded.next, digest); err != nil {
		return lines, fmt.Errorf("the slow push failed after its upload: %w", err)
	}
	return append(lines, "the registry gave the layer back whole, by its digest "+digest), nil
}

// readCheckLogin is the project Harbor's own check makes and pushes to, and the admin's password the check logs in with.
func readCheckLogin(ctx context.Context, a *access) (project, password string, err error) {
	var check struct {
		Spec struct {
			JobTemplate struct {
				Spec struct {
					Template struct {
						Spec struct {
							Containers []struct {
								Env          []struct{ Name, Value string }
								VolumeMounts []struct{ Name, MountPath string }
							}
							Volumes []struct {
								Name   string
								Secret struct{ SecretName string }
							}
						}
					}
				}
			}
		}
	}
	if err := a.get(ctx, "/apis/batch/v1/namespaces/"+components.HarborNamespace+"/cronjobs/"+components.HarborCheckJob, &check); err != nil {
		return "", "", fmt.Errorf("reading Harbor's check: %w", err)
	}
	var directory, key, volume, name string
	pod := check.Spec.JobTemplate.Spec.Template.Spec
	for _, container := range pod.Containers {
		for _, env := range container.Env {
			switch env.Name {
			case "HARBOR_ADMIN_PASSWORD_FILE":
				directory, key = path.Split(env.Value)
			case "MITSTACK_CHECK_PROJECT":
				project = env.Value
			}
		}
		for _, mount := range container.VolumeMounts {
			if mount.MountPath == path.Clean(directory) {
				volume = mount.Name
			}
		}
	}
	for _, v := range pod.Volumes {
		if v.Name == volume {
			name = v.Secret.SecretName
		}
	}
	if project == "" || name == "" {
		return "", "", errors.New("reading Harbor's check: it names no project, or no Secret that holds the admin's password")
	}
	var secret struct {
		Data map[string][]byte `json:"data"`
	}
	if err := a.get(ctx, "/api/v1/namespaces/"+components.HarborNamespace+"/secrets/"+name, &secret); err != nil {
		return "", "", fmt.Errorf("reading the login of Harbor's check: %w", err)
	}
	if len(secret.Data[key]) == 0 {
		return "", "", fmt.Errorf("the Secret %s holds no %s, which Harbor's check logs in with", name, key)
	}
	return project, string(secret.Data[key]), nil
}

// readPullLogin is the login the cluster's own nodes pull from host with.
func readPullLogin(ctx context.Context, a *access, host string) (user, password string, err error) {
	var secret struct {
		Data map[string][]byte `json:"data"`
	}
	if err := a.get(ctx, "/api/v1/namespaces/"+components.HarborNamespace+"/secrets/"+components.HarborPullSecret, &secret); err != nil {
		return "", "", err
	}
	var config struct {
		Auths map[string]struct {
			Auth []byte `json:"auth"`
		} `json:"auths"`
	}
	// The parser's own error could quote the login.
	if json.Unmarshal(secret.Data[".dockerconfigjson"], &config) != nil {
		return "", "", errors.New("its Secret holds no login a container runtime reads")
	}
	user, password, held := strings.Cut(string(config.Auths[host].Auth), ":")
	if !held {
		return "", "", errors.New("its Secret holds no login for " + host)
	}
	return user, password, nil
}

// uploadAnswer is what came back of an upload; proto and status are empty when its connection broke with no answer.
type uploadAnswer struct {
	proto, status, next string
	took                time.Duration
}

func (u uploadAnswer) lines() []string {
	ended := fmt.Sprintf("the upload ended after %.1f seconds", u.took.Seconds())
	switch {
	case u.took == 0:
		return nil
	case u.status == "":
		return []string{ended}
	}
	return []string{"the upload used " + u.proto, ended, "the upload was answered " + u.status}
}

// registryClient calls a registry under one login, whose password and tokens reach no message it returns.
type registryClient struct {
	http                                        *http.Client
	origin, repository, actions, user, password string
}

// pull reads the manifest under tag, with a token of its own as each image pull has.
func (r registryClient) pull(ctx context.Context, tag string) error {
	token, err := r.token(ctx)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.origin+"/v2/"+r.repository+"/manifests/"+tag, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/vnd.oci.image.manifest.v1+json")
	resp, err := r.do(req)
	if err != nil {
		return fmt.Errorf("reading the image's manifest: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("reading the image's manifest was answered %s", resp.Status)
	}
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return fmt.Errorf("reading the image's manifest: %w", unaddressed(err))
	}
	return nil
}

// upload opens an upload and sends layer into it over at least lasting.
func (r registryClient) upload(ctx context.Context, layer []byte, lasting time.Duration) (uploadAnswer, error) {
	token, err := r.token(ctx)
	if err != nil {
		return uploadAnswer{}, err
	}
	opened, err := r.send(ctx, token, http.MethodPost, "/v2/"+r.repository+"/blobs/uploads/", nil, 0)
	if err != nil {
		return uploadAnswer{}, fmt.Errorf("opening the upload: %w", err)
	}
	opened.Body.Close()
	if opened.StatusCode != http.StatusAccepted {
		return uploadAnswer{}, fmt.Errorf("opening the upload was answered %s", opened.Status)
	}
	next, err := nextPath(opened)
	if err != nil {
		return uploadAnswer{}, err
	}
	began := time.Now()
	resp, err := r.send(ctx, token, http.MethodPatch, next, &pacedReader{ctx: ctx, layer: layer, began: began, lasting: lasting}, int64(len(layer)))
	answer := uploadAnswer{took: time.Since(began)}
	if err != nil {
		return answer, fmt.Errorf("its upload got no status and ended after %.1f of the %.1f seconds it was to last: %w",
			answer.took.Seconds(), lasting.Seconds(), err)
	}
	defer resp.Body.Close()
	answer.proto, answer.status = resp.Proto, resp.Status
	if resp.StatusCode != http.StatusAccepted {
		// The body tells the ingress's own answer from the registry's, which a status alone does not.
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		said := strings.TrimSpace(strings.ReplaceAll(string(body), token, "<token>"))
		answer.status = strings.TrimSuffix(resp.Status+": "+said[:min(len(said), 200)], ": ")
		return answer, fmt.Errorf("its upload was answered %s after %.1f of the %.1f seconds it was to last",
			answer.status, answer.took.Seconds(), lasting.Seconds())
	}
	answer.next, err = nextPath(resp)
	return answer, err
}

// finish closes the upload under digest and reads the layer back by it, with a token of its own, since the one the upload
// began with may have lapsed.
func (r registryClient) finish(ctx context.Context, next, digest string) error {
	token, err := r.token(ctx)
	if err != nil {
		return err
	}
	separator := "?"
	if strings.Contains(next, "?") {
		separator = "&"
	}
	closed, err := r.send(ctx, token, http.MethodPut, next+separator+"digest="+url.QueryEscape(digest), nil, 0)
	if err != nil {
		return fmt.Errorf("closing the upload: %w", err)
	}
	closed.Body.Close()
	if closed.StatusCode != http.StatusCreated {
		return fmt.Errorf("closing the upload was answered %s", closed.Status)
	}
	blob, err := r.send(ctx, token, http.MethodGet, "/v2/"+r.repository+"/blobs/"+digest, nil, 0)
	if err != nil {
		return fmt.Errorf("reading the layer back: %w", err)
	}
	defer blob.Body.Close()
	if blob.StatusCode != http.StatusOK {
		return fmt.Errorf("reading the layer back was answered %s", blob.Status)
	}
	sum := sha256.New()
	if _, err := io.Copy(sum, blob.Body); err != nil {
		return fmt.Errorf("reading the layer back: %w", unaddressed(err))
	}
	if got := fmt.Sprintf("sha256:%x", sum.Sum(nil)); got != digest {
		return fmt.Errorf("the registry gave back a layer of the digest %s, and the push sent %s", got, digest)
	}
	return nil
}

func (r registryClient) send(ctx context.Context, token, method, path string, body io.Reader, size int64) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, r.origin+path, body)
	if err != nil {
		return nil, err
	}
	req.ContentLength = size
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/octet-stream")
	return r.do(req)
}

func (r registryClient) token(ctx context.Context) (string, error) {
	query := url.Values{"service": {"harbor-registry"}, "scope": {"repository:" + r.repository + ":" + r.actions}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.origin+"/service/token?"+query.Encode(), nil)
	if err != nil {
		return "", err
	}
	req.SetBasicAuth(r.user, r.password)
	resp, err := r.do(req)
	if err != nil {
		return "", fmt.Errorf("asking the registry for a token: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("asking the registry for a token was answered %s", resp.Status)
	}
	var answer struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&answer); err != nil || answer.Token == "" {
		return "", errors.New("the registry's answer holds no token")
	}
	return answer.Token, nil
}

// do keeps the request's address out of the error, since an upload's address carries the state that lets anyone resume it.
func (r registryClient) do(req *http.Request) (*http.Response, error) {
	resp, err := r.http.Do(req)
	return resp, unaddressed(err)
}

// nextPath leaves out the host a registry names, since the login goes to the run's own Harbor alone.
func nextPath(resp *http.Response) (string, error) {
	next, err := resp.Location()
	if err != nil {
		return "", errors.New("the registry named no address to go on at")
	}
	return next.RequestURI(), nil
}

// pacedReader hands the layer out evenly, so its last byte leaves no sooner than lasting after began.
type pacedReader struct {
	ctx     context.Context
	layer   []byte
	sent    int
	began   time.Time
	lasting time.Duration
}

func (p *pacedReader) Read(into []byte) (int, error) {
	if p.sent == len(p.layer) {
		return 0, io.EOF
	}
	n := copy(into[:min(len(into), slowPushChunk)], p.layer[p.sent:])
	p.sent += n
	due := p.began.Add(time.Duration(float64(p.lasting) * float64(p.sent) / float64(len(p.layer))))
	return n, askAgain(p.ctx, time.Until(due))
}
