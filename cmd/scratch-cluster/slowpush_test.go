// A run asked for a slow push sends the cluster's Harbor one layer over its public name for at least the time given, and reports what came back.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	testHarborPassword = "Ha7bor9Admin3Password1Of32Letters"
	testUploadPath     = "/v2/" + slowPushRepository + "/blobs/uploads/"
)

// clusterWithHarborLogin answers the read of Harbor's admin login as the cluster's API does.
func clusterWithHarborLogin(t *testing.T) *access {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/namespaces/harbor/secrets/harbor-admin", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, `{"data":{"HARBOR_ADMIN_PASSWORD":%q}}`, base64.StdEncoding.EncodeToString([]byte(testHarborPassword)))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &access{kube: srv.Client(), base: srv.URL}
}

// fakeRegistry takes one layer in the steps a registry client takes, each with the token the admin's login buys.
type fakeRegistry struct {
	*httptest.Server
	layer []byte
	// halfAt and wholeAt are when half of the layer and all of it had arrived.
	halfAt, wholeAt time.Time
	// upload answers the layer's upload in place of storing it, when set.
	upload http.HandlerFunc
	// stored replaces the layer the registry gives back, when set.
	stored []byte
}

func startFakeRegistry(t *testing.T, http2 bool) *fakeRegistry {
	t.Helper()
	r := &fakeRegistry{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /service/token", func(w http.ResponseWriter, req *http.Request) {
		user, password, _ := req.BasicAuth()
		if user != "admin" || password != testHarborPassword ||
			req.URL.Query().Get("scope") != "repository:"+slowPushRepository+":push,pull" || req.URL.Query().Get("service") != "harbor-registry" {
			http.Error(w, "no such login or scope", http.StatusUnauthorized)
			return
		}
		fmt.Fprint(w, `{"token":"push-token"}`)
	})
	withToken := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, req *http.Request) {
			if req.Header.Get("Authorization") != "Bearer push-token" {
				http.Error(w, "no token", http.StatusUnauthorized)
				return
			}
			next(w, req)
		}
	}
	mux.HandleFunc("POST "+testUploadPath, withToken(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "http://registry.internal"+testUploadPath+"one?_state=first")
		w.WriteHeader(http.StatusAccepted)
	}))
	mux.HandleFunc("PATCH "+testUploadPath+"one", withToken(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Query().Get("_state") != "first" {
			http.Error(w, "an upload with no state", http.StatusBadRequest)
			return
		}
		if r.upload != nil {
			r.upload(w, req)
			return
		}
		half := make([]byte, slowPushBytes/2)
		if _, err := io.ReadFull(req.Body, half); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		r.halfAt = time.Now()
		rest, err := io.ReadAll(req.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		r.wholeAt, r.layer = time.Now(), append(half, rest...)
		w.Header().Set("Location", testUploadPath+"one?_state=second")
		w.WriteHeader(http.StatusAccepted)
	}))
	mux.HandleFunc("PUT "+testUploadPath+"one", withToken(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Query().Get("_state") != "second" || req.URL.Query().Get("digest") != digestOf(r.layer) {
			http.Error(w, "a digest or state of another upload", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusCreated)
	}))
	mux.HandleFunc("GET /v2/"+slowPushRepository+"/blobs/{digest}", withToken(func(w http.ResponseWriter, req *http.Request) {
		if req.PathValue("digest") != digestOf(r.layer) {
			http.NotFound(w, req)
			return
		}
		if r.stored != nil {
			_, _ = w.Write(r.stored)
			return
		}
		_, _ = w.Write(r.layer)
	}))
	r.Server = httptest.NewUnstartedServer(mux)
	r.EnableHTTP2 = http2
	r.StartTLS()
	t.Cleanup(r.Close)
	return r
}

func digestOf(content []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(content)) }

func TestPushSlowly_SendsOneLayerEvenlyOverTheTimeGivenAndReportsWhatTheRegistryAnswered(t *testing.T) {
	for proto, http2 := range map[string]bool{"HTTP/2.0": true, "HTTP/1.1": false} {
		t.Run(proto, func(t *testing.T) {
			registry := startFakeRegistry(t, http2)
			const lasting = 600 * time.Millisecond
			began := time.Now()

			lines, err := pushSlowly(context.Background(), clusterWithHarborLogin(t), registry.URL, registry.Client(), lasting)

			require.NoError(t, err, "a push the registry takes; it reported %q", lines)
			assert.Len(t, registry.layer, slowPushBytes, "the layer the registry took")
			assert.GreaterOrEqual(t, registry.halfAt.Sub(began), lasting/2, "how long half of the layer took to arrive")
			assert.GreaterOrEqual(t, registry.wholeAt.Sub(began), lasting, "how long the layer took to arrive")
			require.Len(t, lines, 5, "one line for each reading")
			assert.Equal(t, fmt.Sprintf("the slow push's layer holds %d bytes", slowPushBytes), lines[0])
			assert.Equal(t, "the upload used "+proto, lines[1])
			assert.Regexp(t, `^the upload ended after \d+\.\d seconds$`, lines[2])
			assert.Equal(t, "the upload was answered 202 Accepted", lines[3])
			assert.Equal(t, "the registry gave the layer back whole, by its digest "+digestOf(registry.layer), lines[4])
		})
	}
}

func TestPushSlowly_SendsAnotherLayerEachTimeSoTheRegistryNeverHoldsItAlready(t *testing.T) {
	registry, cluster := startFakeRegistry(t, true), clusterWithHarborLogin(t)
	digests := map[string]bool{}

	for range 2 {
		_, err := pushSlowly(context.Background(), cluster, registry.URL, registry.Client(), time.Millisecond)
		require.NoError(t, err, "a push the registry takes")
		digests[digestOf(registry.layer)] = true
	}

	assert.Len(t, digests, 2, "the digests of two pushes' layers")
}

func TestPushSlowly_FailsWithTheStatusAndTheSecondWhenTheUploadIsCutOffMidway(t *testing.T) {
	registry := startFakeRegistry(t, true)
	registry.upload = func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.ReadFull(req.Body, make([]byte, 1024))
		w.WriteHeader(http.StatusBadGateway)
		fmt.Fprint(w, "Bad Gateway")
	}

	lines, err := pushSlowly(context.Background(), clusterWithHarborLogin(t), registry.URL, registry.Client(), time.Minute)

	require.Error(t, err, "an upload cut off midway")
	assert.Regexp(t, `^the slow push failed: its upload was answered 502 Bad Gateway: Bad Gateway after \d\.\d of the 60\.0 seconds it was to last$`, err.Error())
	require.Len(t, lines, 4, "the readings up to the status")
	assert.Equal(t, fmt.Sprintf("the slow push's layer holds %d bytes", slowPushBytes), lines[0])
	assert.Equal(t, "the upload used HTTP/2.0", lines[1])
	assert.Regexp(t, `^the upload ended after \d\.\d seconds$`, lines[2])
	assert.Equal(t, "the upload was answered 502 Bad Gateway: Bad Gateway", lines[3])
}

func TestPushSlowly_FailsWithTheSecondWhenTheConnectionBreaksWithNoStatus(t *testing.T) {
	registry := startFakeRegistry(t, true)
	registry.upload = func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }

	lines, err := pushSlowly(context.Background(), clusterWithHarborLogin(t), registry.URL, registry.Client(), time.Minute)

	require.Error(t, err, "an upload whose connection broke")
	assert.Regexp(t, `^the slow push failed: its upload got no status and ended after \d\.\d of the 60\.0 seconds it was to last: .+`, err.Error())
	assert.NotContains(t, err.Error(), "_state", "the upload's own address")
	assert.Len(t, lines, 2, "the layer's size and the second the upload ended, since no answer names a version or a status")
}

func TestPushSlowly_FailsWhenTheRegistryGivesOtherBytesBack(t *testing.T) {
	registry := startFakeRegistry(t, true)
	registry.stored = []byte("half a layer")

	lines, err := pushSlowly(context.Background(), clusterWithHarborLogin(t), registry.URL, registry.Client(), time.Millisecond)

	require.Error(t, err, "a layer that came back changed")
	assert.Contains(t, err.Error(), digestOf(registry.stored), "the digest read back")
	assert.Contains(t, err.Error(), digestOf(registry.layer), "the digest sent")
	assert.Len(t, lines, 4, "the readings up to the status")
}

func TestPushSlowly_NeverReportsTheLoginOrTheTokenItBuys(t *testing.T) {
	refusing := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, password, _ := req.BasicAuth()
		http.Error(w, "refused "+password+" push-token", http.StatusUnauthorized)
	}))
	t.Cleanup(refusing.Close)
	taking := startFakeRegistry(t, true)
	for name, srv := range map[string]*httptest.Server{"a registry that takes the login": taking.Server, "one that echoes it in a refusal": refusing} {
		t.Run(name, func(t *testing.T) {
			lines, err := pushSlowly(context.Background(), clusterWithHarborLogin(t), srv.URL, srv.Client(), time.Millisecond)

			said := strings.Join(lines, "\n") + fmt.Sprint(err)
			assert.NotContains(t, said, testHarborPassword, "Harbor's admin password")
			assert.NotContains(t, said, "push-token", "the registry token")
			assert.Equal(t, srv == refusing, err != nil, "whether the push failed; it answered %v", err)
		})
	}
}

func TestSlowPushLogin_IsTheOneHarborsOwnCheckPushesWithIntoTheProjectItMakes(t *testing.T) {
	setup, err := os.ReadFile("../../components/harbor/setup.yaml")
	require.NoError(t, err, "reading Harbor's setup manifest")

	assert.Contains(t, string(setup), "secretName: "+harborAdminSecret+"\n", "the Secret the check mounts")
	assert.Contains(t, string(setup), "/"+harborAdminKey+"\n", "the key the check reads")
	project, _, _ := strings.Cut(slowPushRepository, "/")
	assert.Contains(t, string(setup), "- name: MITSTACK_CHECK_PROJECT\n                  value: "+project+"\n", "the project the check makes")
}

// clusterWithTraefikEvents answers a watch of Traefik's Application with each event in turn, then ends the watch.
func clusterWithTraefikEvents(t *testing.T, events ...string) *access {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /apis/argoproj.io/v1alpha1/namespaces/argocd/applications", func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Query().Get("fieldSelector") != "metadata.name="+traefikApplication || req.URL.Query().Get("watch") != "true" {
			http.Error(w, "no watch of Traefik's Application", http.StatusBadRequest)
			return
		}
		fmt.Fprint(w, strings.Join(events, "\n"))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &access{kube: srv.Client(), base: srv.URL}
}

func traefikEvent(revision, sync, health string) string {
	return fmt.Sprintf(`{"object":{"status":{"sync":{"status":%q,"revision":%q},"health":{"status":%q}}}}`, sync, revision, health)
}

func TestAwaitTraefik_WaitsUntilTraefikRunsWhatTheRepositoryHolds(t *testing.T) {
	head := func(context.Context) (string, error) { return "new", nil }
	for name, c := range map[string]struct {
		events  []string
		settled bool
	}{
		"synced and healthy on the head":                    {events: []string{traefikEvent("new", "Synced", "Healthy")}, settled: true},
		"the last release first, then the head rolling out": {events: []string{traefikEvent("old", "Synced", "Healthy"), traefikEvent("new", "Synced", "Progressing"), traefikEvent("new", "Synced", "Healthy")}, settled: true},
		"never past the last release":                       {events: []string{traefikEvent("old", "Synced", "Healthy")}},
		"the head never healthy":                            {events: []string{traefikEvent("new", "Synced", "Degraded")}},
		"the head never synced":                             {events: []string{traefikEvent("new", "OutOfSync", "Healthy")}},
	} {
		t.Run(name, func(t *testing.T) {
			err := awaitTraefik(context.Background(), clusterWithTraefikEvents(t, c.events...), head)

			if c.settled {
				assert.NoError(t, err, "awaitTraefik over %q", c.events)
				return
			}
			assert.ErrorContains(t, err, traefikApplication, "awaitTraefik over %q", c.events)
		})
	}
}

func TestAwaitTraefik_FailsWhenTheRepositorysHeadCannotBeRead(t *testing.T) {
	unread := errors.New("GitHub answered 500")

	err := awaitTraefik(context.Background(), clusterWithTraefikEvents(t, traefikEvent("new", "Synced", "Healthy")),
		func(context.Context) (string, error) { return "", unread })

	assert.ErrorIs(t, err, unread)
}
