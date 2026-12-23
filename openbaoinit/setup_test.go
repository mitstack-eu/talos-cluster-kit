package openbaoinit_test

// The setup Job runs with bash against the same fake OpenBao and repository as the init, logging in as its service
// account, so each test reads which token every call carried and what the Job committed.

import (
	"bytes"
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ProtonMail/go-crypto/openpgp"
	"github.com/ProtonMail/go-crypto/openpgp/armor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/openbaoinit"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	setupSubscription = "sub_000000000000"
	recoveryHeading   = "OpenBao recovery key:"
)

func setupPod(t *testing.T, harbor ...*components.HarborInputs) any {
	t.Helper()
	manifests, err := components.HostingServed().OpenBaoSetup(setupSubscription, testutil.InitRepository, testutil.ToolsImage, append(harbor, nil)[0])
	require.NoError(t, err)
	require.Len(t, manifests, 1, "the manifests the setup renders")
	cronJob := testutil.Named(t, testutil.Documents(t, manifests[0].Bytes), "CronJob", components.OpenBaoSetupName)
	return testutil.Field(t, cronJob, "spec", "jobTemplate", "spec", "template")
}

// runSetup runs the setup CronJob's script as its service account, with the root token Sealed Secrets opened when
// f.opened holds one.
func (f *fakes) runSetup(t *testing.T, recipient []byte) (string, error) {
	t.Helper()
	dir := t.TempDir()
	set := map[string]string{
		"MITSTACK_OPENBAO_JWT_FILE": writeFile(t, dir, "jwt", []byte(fakeSetupJWT)),
		"MITSTACK_ROOT_TOKEN_FILE":  filepath.Join(dir, "unopened", openbaoinit.RootTokenItem),
	}
	if f.opened != "" {
		set["MITSTACK_ROOT_TOKEN_FILE"] = writeFile(t, dir, openbaoinit.RootTokenItem, []byte(f.opened))
	}
	if f.declared != "" {
		set["MITSTACK_OPENBAO_DECLARED"] = f.declared
	}
	return f.runContainer(t, testutil.Field(t, setupPod(t, f.harbor), "spec", "containers", "0"), "openbao-setup", recipient, set)
}

var firstInit struct {
	sync.Once
	policies, roles map[string]string
}

// declaredState is the policies and roles the first init writes, the set the setup Job keeps OpenBao at.
func declaredState(t *testing.T) (policies, roles map[string]string) {
	t.Helper()
	firstInit.Do(func() {
		_, recipient := testutil.Recipient(t)
		f := newFakes(t)
		out, err := f.run(t, recipient)
		require.NoError(t, err, out)
		firstInit.policies, firstInit.roles = f.state()
	})
	require.NotEmpty(t, firstInit.roles, "the first init wrote no role")
	return maps.Clone(firstInit.policies), maps.Clone(firstInit.roles)
}

func pgpMessage(t *testing.T, text string) string {
	t.Helper()
	owner, _ := testutil.Recipient(t)
	var out bytes.Buffer
	armored, err := armor.Encode(&out, "PGP MESSAGE", nil)
	require.NoError(t, err)
	plain, err := openpgp.Encrypt(armored, []*openpgp.Entity{owner}, nil, nil, nil)
	require.NoError(t, err)
	_, err = io.WriteString(plain, text)
	require.NoError(t, err)
	require.NoError(t, plain.Close())
	require.NoError(t, armored.Close())
	return out.String() + "\n"
}

// earlierStore is a store an earlier kit release initialised: kv and Kubernetes auth enabled, every declared policy
// and role written but the setup's, and its init file committed.
func earlierStore(t *testing.T) *fakes {
	t.Helper()
	policies, roles := declaredState(t)
	delete(policies, openbaoinit.SetupRole)
	delete(roles, openbaoinit.SetupRole)
	f := newFakes(t)
	f.initialised, f.policies, f.roles = true, policies, roles
	f.enabled["/v1/sys/mounts/kv"], f.enabled["/v1/sys/auth/kubernetes"] = true, true
	f.commit(openbaoinit.InitFile, "OpenBao root token:\n"+pgpMessage(t, fakeRootToken)+recoveryHeading+"\n"+pgpMessage(t, fakeRecoveryKey))
	return f
}

// withSealedRootToken commits the repository's Sealed Secrets certificate and the root token sealed to sealedTo under
// cluster/, as the owner's step does.
func (f *fakes) withSealedRootToken(t *testing.T, certificate, sealedTo []byte) {
	t.Helper()
	sealed, err := components.SealRootToken(sealedTo, []byte(fakeRootToken))
	require.NoError(t, err)
	f.commit(openbaoinit.CertificateFile, string(certificate))
	f.commit(openbaoinit.RootTokenFile, string(sealed))
}

// adoptingStore is an earlier store whose repository holds the root token sealed to its certificate, which Sealed
// Secrets has opened into the setup Job's Secret.
func adoptingStore(t *testing.T) *fakes {
	t.Helper()
	f := earlierStore(t)
	_, _, certificate := testutil.SealedSecretsKeyPair(t)
	f.withSealedRootToken(t, certificate, certificate)
	f.opened = fakeRootToken
	return f
}

func recoveryPart(t *testing.T, file string) string {
	t.Helper()
	at := strings.Index(file, recoveryHeading)
	require.GreaterOrEqual(t, at, 0, "the init file holds no recovery key:\n%s", file)
	return file[at:]
}

// held lists the method, path and query of each call the token named holder carried.
func held(calls []call, holder string) []string {
	var out []string
	for _, c := range calls {
		if c.holder == holder {
			out = append(out, strings.TrimSuffix(c.method+" "+strings.TrimPrefix(c.path, "/v1/")+"?"+c.query, "?"))
		}
	}
	return out
}

// assertSetUpWithTheSetupTokenAlone checks every call but the login carried the setup token, which the fake refuses
// on any path but the three its policy grants.
func assertSetUpWithTheSetupTokenAlone(t *testing.T, calls []call) {
	t.Helper()
	require.NotEmpty(t, calls, "the setup Job reached no OpenBao")
	assert.Equal(t, http.MethodPost+" "+loginPath, calls[0].method+" "+calls[0].path, "the setup Job's first call")
	var login struct{ Role, JWT string }
	require.NoError(t, json.Unmarshal([]byte(calls[0].body), &login))
	assert.Equal(t, openbaoinit.SetupRole, login.Role, "the role the setup Job logs in through")
	for _, c := range calls[1:] {
		assert.Equal(t, "setup", c.holder, "%s %s carried a token other than the setup token", c.method, c.path)
	}
}

// declaration is the kit's declaration retiring the policies and roles named.
func declaration(t *testing.T, retiredPolicies, retiredRoles []string) string {
	t.Helper()
	var d map[string]any
	require.NoError(t, json.Unmarshal([]byte(openbaoinit.Declared()), &d))
	d["retired"] = map[string]any{"policies": retiredPolicies, "roles": retiredRoles}
	out, err := json.Marshal(d)
	require.NoError(t, err)
	return string(out)
}

func TestSetup_AfterTheFirstInitTheJobLogsInAsItsServiceAccountAndWritesTheDeclaredSetWithTheSetupTokenAlone(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := newFakes(t)
	out, err := f.run(t, recipient)
	require.NoError(t, err, out)
	initialised := len(f.callsSoFar())
	policies, roles := f.state()

	out, err = f.runSetup(t, recipient)

	require.NoError(t, err, out)
	calls := f.callsSoFar()[initialised:]
	assertSetUpWithTheSetupTokenAlone(t, calls)
	assert.Equal(t, []string{
		"GET sys/auth",
		"POST sys/policies/acl/app-secrets-reader",
		"POST sys/policies/acl/app-secrets-writer",
		"POST sys/policies/acl/" + components.OpenBaoSnapshotRole,
		"POST sys/policies/acl/" + openbaoinit.SetupRole,
		"POST sys/policies/acl/" + openbaoinit.KnownValueRole,
		"POST auth/kubernetes/role/app-secrets-reader",
		"POST auth/kubernetes/role/app-secrets-writer",
		"POST auth/kubernetes/role/" + components.OpenBaoSnapshotRole,
		"POST auth/kubernetes/role/" + openbaoinit.SetupRole,
		"POST auth/kubernetes/role/" + openbaoinit.KnownValueRole,
		"GET kv/metadata/" + openbaoinit.KnownValuePath,
		"POST kv/data/" + openbaoinit.KnownValuePath,
		"LIST kv/metadata/apps/",
	}, held(calls, "setup"), "the setup Job read the accessor, wrote every declared policy and role and the known value, then asked which apps hold secrets")
	f.assertHolds(t, policies, roles)
	for _, secret := range []string{fakeSetupJWT, fakeSetupToken, fakeRootToken} {
		assert.NotContains(t, out, secret, "the setup Job or a fake logged a token")
	}
}

func TestSetup_WritesTheKnownValueOnceAndAnHourLaterWritesNoSecondVersionOfIt(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := setUpWith(t, recipient, nil)

	out, err := f.runSetup(t, recipient)

	require.NoError(t, err, out)
	writes := slices.DeleteFunc(f.callsSoFar(), func(c call) bool { return !strings.HasPrefix(c.path, "/v1/kv/data/") })
	require.Len(t, writes, 1, "the values two setup runs wrote")
	assert.Equal(t, http.MethodPost+" /v1/kv/data/"+openbaoinit.KnownValuePath, writes[0].method+" "+writes[0].path)
	assert.JSONEq(t, `{"data":{"value":"`+openbaoinit.KnownValue+`"},"options":{"cas":0}}`, writes[0].body, "a write that OpenBao refuses once a version exists")
}

func TestSetup_ARefusedReadOfTheKnownValueFailsTheRunOnceAListedRepositoryHoldsItsHarborRole(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := setUpWith(t, recipient, nil)
	f.harbor, f.refuse, f.status = pushing(shopPusher), "GET kv/metadata/"+openbaoinit.KnownValuePath, http.StatusForbidden

	out, err := f.runSetup(t, recipient)

	require.Error(t, err, out)
	assert.Contains(t, f.stored, "harbor/roles/github-123456789", "what OpenBao holds after the failed run")
}

const appSecrets, aWeek = "kv/metadata/apps/", 7 * 24 * time.Hour

// namespaceList is a fake kubectl that lists the cluster's namespaces as kubectl names them.
func namespaceList(names ...string) string {
	return `[ "$1 $2" = "get namespaces" ] || exit 1
printf 'namespace/%s\n' ` + strings.Join(names, " ")
}

// declaringFile is the file through which the cluster repository declares an app's namespace.
func declaringFile(namespace string) string { return "cluster/" + namespace + "-namespace.json" }

// declareApp commits the file that declares the app's namespace and has OpenBao hold the app's secrets.
func (f *fakes) declareApp(namespace string, secrets ...string) {
	f.commit(declaringFile(namespace), `{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"`+namespace+`"}}`)
	for _, secret := range secrets {
		f.stored[appSecrets+namespace+"/"+secret] = "{}"
	}
}

// commitAged runs each git command in one clone, its commits as old as age, and pushes the default branch.
func (f *fakes) commitAged(age time.Duration, commands ...string) {
	work := f.t.TempDir()
	testutil.Git(f.t, work, "clone", "--quiet", f.repo, ".")
	f.t.Setenv("GIT_COMMITTER_DATE", fmt.Sprintf("@%d +0000", time.Now().Add(-age).Unix()))
	for _, command := range append(commands, "push --quiet --force origin HEAD:"+defaultBranch) {
		testutil.Git(f.t, work, strings.Fields(command)...)
	}
}

func (f *fakes) removeApp(namespace string, age time.Duration) {
	f.commitAged(age, "rm --quiet "+declaringFile(namespace), "commit --quiet -m Remove")
}

func (f *fakes) secretsLeft() []string {
	return slices.DeleteFunc(slices.Sorted(maps.Keys(f.stored)), func(path string) bool { return !strings.HasPrefix(path, appSecrets) })
}

func TestSetup_DeletesEverySecretOfAnAppTheRepositoryDroppedMoreThanADayAgoAndNoneOfItsNeighbours(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := setUpWith(t, recipient, nil)
	f.declareApp("app-shop", ".npmrc", "API_TOKEN", "shop-db-password")
	f.declareApp("app-shop-api", "api-key")
	f.commit("cluster/app-shop-api-quota.json", "{}")
	f.declareApp("app-bakery", "bakery-db-password")
	f.removeApp("app-shop", 25*time.Hour)
	f.tools = map[string]string{"kubectl": namespaceList("app-bakery", "app-shop-api", "kube-system")}
	before := len(f.callsSoFar())

	out, err := f.runSetup(t, recipient)

	require.NoError(t, err, out)
	calls := f.callsSoFar()[before:]
	assertSetUpWithTheSetupTokenAlone(t, calls)
	assert.Equal(t, []string{appSecrets + "app-bakery/bakery-db-password", appSecrets + "app-shop-api/api-key"}, f.secretsLeft(), "the secrets OpenBao holds once app-shop is gone:\n%s", out)
	assert.Equal(t, []string{"DELETE kv/metadata/apps/app-shop/.npmrc", "DELETE kv/metadata/apps/app-shop/API_TOKEN", "DELETE kv/metadata/apps/app-shop/shop-db-password"},
		slices.DeleteFunc(held(calls, "setup"), func(c string) bool { return !strings.HasPrefix(c, http.MethodDelete) }), "each delete names a secret's metadata, which removes every version")
	assert.Contains(t, out, "app-shop", "the Job names the app whose secrets it deleted")
}

func TestSetup_ARemovedAppHoldingASecretBelowASecretKeepsItsOwnAndFailsTheRunOnceTheNextAppsSecretsAreDeleted(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := setUpWith(t, recipient, nil)
	f.declareApp("app-attic", "key", "nested/key")
	f.declareApp("app-shop", "shop-db-password")
	f.commitAged(aWeek, "rm --quiet "+declaringFile("app-attic")+" "+declaringFile("app-shop"), "commit --quiet -m Remove")
	f.tools = map[string]string{"kubectl": namespaceList("kube-system")}

	out, err := f.runSetup(t, recipient)

	require.Error(t, err, out)
	assert.Equal(t, []string{appSecrets + "app-attic/key", appSecrets + "app-attic/nested/key"}, f.secretsLeft(), "the secrets OpenBao still holds:\n%s", out)
	assert.Contains(t, out, "app-attic", "the Job names the app whose secrets it kept")
}

func TestSetup_NamesTheFileForWhichItKeepsTheSecretsOfARemovedApp(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := setUpWith(t, recipient, nil)
	f.declareApp("app-shop", "shop-db-password")
	f.commit("docs/app-shop.md", "# Shop\n")
	f.removeApp("app-shop", aWeek)
	f.tools = map[string]string{"kubectl": namespaceList("kube-system")}

	out, err := f.runSetup(t, recipient)

	require.NoError(t, err, out)
	assert.Contains(t, out, "docs/app-shop.md", "the log of a run that kept app-shop's secrets")
}

func TestSetup_DeletesNoSecretOfAnAppThatIsLiveOrMissingForAMomentOrWhoseRemovalItCannotProve(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	removedAWeekAgo := func(f *fakes) { f.removeApp("app-shop", aWeek) }
	unlisted := func(f *fakes) { removedAWeekAgo(f); f.refuse, f.status = "LIST "+appSecrets, 500 }
	// returning has the repository declare the app again, from the fake command it is part of.
	returning := `(cd "$(mktemp -d)" && git clone "$FAKE_REPO" . && git -c user.name=o -c user.email=o@example.com revert --no-edit HEAD && git push) > /dev/null 2>&1 < /dev/null`
	returnsAfterTheAttic := `case " $* " in *" LIST "*/app-attic/*) ` + returning + " ;; esac\nPATH=${PATH#*:} exec curl \"$@\""
	for _, tc := range []struct {
		name    string
		arrange func(f *fakes)
		// An empty kubectl lists no app's namespace, and fails is what the Job says of a state it cannot read.
		kubectl, fails string
	}{
		{"a live app", func(*fakes) {}, namespaceList("app-shop", "kube-system"), ""},
		{"an app whose namespace is missing while the repository declares it, as during a rebuild", func(*fakes) {}, "", ""},
		{"an app the repository dropped whose namespace still stands", removedAWeekAgo, namespaceList("app-shop", "kube-system"), ""},
		{"an app dropped a week ago, declared again and dropped within the day", func(f *fakes) { removedAWeekAgo(f); f.declareApp("app-shop"); f.removeApp("app-shop", 23*time.Hour) }, "", ""},
		{"an app dropped and declared again", func(f *fakes) { removedAWeekAgo(f); f.declareApp("app-shop") }, "", ""},
		{"an app whose file moved to another folder", func(f *fakes) {
			f.commitAged(aWeek, "mv "+declaringFile("app-shop")+" app-shop-namespace.json", "commit -m Move")
		}, "", ""},
		{"an app whose folder still stands", func(f *fakes) { removedAWeekAgo(f); f.commit("apps/app-shop/site.yaml", "{}") }, "", ""},
		{"an app whose Application still stands", func(f *fakes) { removedAWeekAgo(f); f.commit("apps/app-shop.json", "{}") }, "", ""},
		{"an app whose quota still stands", func(f *fakes) { removedAWeekAgo(f); f.commit("cluster/app-shop-quota.json", "{}") }, "", ""},
		{"a removed name outside the apps' own", func(f *fakes) { f.declareApp("tools", "key"); f.removeApp("tools", aWeek) }, "", ""},
		{"an app whose week-old removal reached the default branch within the day", func(f *fakes) {
			f.commitAged(aWeek, "branch declared", "rm --quiet "+declaringFile("app-shop"), "commit --quiet -m Remove", "push --quiet origin HEAD:removal declared")
			f.commitAged(time.Hour, "reset --quiet --hard origin/declared", "merge --quiet --no-ff -m Merge origin/removal")
		}, "", ""},
		{"an app a repository made anew never declared", func(f *fakes) { f.stored[appSecrets+"app-orphan/key"] = "{}" }, "", ""},
		{"a cluster whose namespaces cannot be read", removedAWeekAgo, "echo 'Unable to connect to the server' >&2\nexit 1", "namespaces"},
		{"a cluster that answers with no namespace at all", removedAWeekAgo, "exit 0", "namespaces"},
		{"a store that does not answer which apps hold secrets", unlisted, "", "LIST " + appSecrets},
		{"an app declared again while the Job runs", removedAWeekAgo, returning + "\n" + namespaceList("kube-system"), ""},
		{"an app declared again while the Job goes through another's secrets", func(f *fakes) {
			f.declareApp("app-attic", "nested/key")
			f.removeApp("app-attic", aWeek)
			removedAWeekAgo(f)
			f.tools["curl"] = returnsAfterTheAttic
		}, "", "app-attic"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := setUpWith(t, recipient, nil)
			f.declareApp("app-shop", "shop-db-password")
			f.tools = map[string]string{"kubectl": cmp.Or(tc.kubectl, namespaceList("kube-system"))}
			tc.arrange(f)
			want := f.secretsLeft()

			out, err := f.runSetup(t, recipient)

			assert.Equal(t, tc.fails == "", err == nil, "the setup Job ended with %v, and only a state it cannot read fails it:\n%s", err, out)
			assert.Contains(t, out, tc.fails, "the reason the Job ends with")
			assert.Equal(t, want, f.secretsLeft(), "the secrets OpenBao holds after the Job met %s:\n%s", tc.name, out)
		})
	}
}

var shopPusher, toolsPusher = components.HarborPusher{Repository: "123456789", Project: "shop"},
	components.HarborPusher{Repository: "987654321", Project: "tools"}

func pushing(pushers ...components.HarborPusher) *components.HarborInputs {
	return &components.HarborInputs{Host: "registry.example.com", Bucket: "registry-layers", Region: "nl-ams",
		Endpoint: "https://s3.storage.example.com", LeaseResource: "storage.registry-bucket", Pushers: pushers}
}

func setUpWith(t *testing.T, recipient []byte, harbor *components.HarborInputs) *fakes {
	t.Helper()
	f := newFakes(t)
	out, err := f.run(t, recipient)
	require.NoError(t, err, out)
	f.harbor = harbor
	out, err = f.runSetup(t, recipient)
	require.NoError(t, err, out)
	return f
}

func assertJSON(t *testing.T, want map[string]any, got, what string) {
	t.Helper()
	var decoded map[string]any
	require.NoError(t, json.Unmarshal([]byte(got), &decoded), "%s holds no JSON object: %q", what, got)
	assert.Equal(t, want, decoded, what)
}

// GitHub's login takes only a token addressed to Harbor's host, and the engine is registered at the pinned hash.
func TestSetup_AListedRepositoryGetsALoginBoundToPushesToItsMainBranchAndAHarborRoleThatPushesToItsProjectForTenMinutes(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := setUpWith(t, recipient, nil)
	before := len(f.callsSoFar())
	f.harbor = pushing(shopPusher)

	out, err := f.runSetup(t, recipient)

	require.NoError(t, err, out)
	assertSetUpWithTheSetupTokenAlone(t, f.callsSoFar()[before:])
	issuer := "https://token.actions.githubusercontent.com"
	assertJSON(t, map[string]any{"type": "jwt"}, f.stored["sys/auth/jwt"], "GitHub's login")
	assertJSON(t, map[string]any{"oidc_discovery_url": issuer, "bound_issuer": issuer}, f.stored["auth/jwt/config"], "the login's issuer")
	assertJSON(t, map[string]any{"sha256": "9752ab89c1731da885956273eba0b65c9e4d401bd8fb81bbe6b0dce0eea204b9", "command": "vault-plugin-secrets-harbor",
		"version": "v1.4.1"}, f.stored["sys/plugins/catalog/secret/vault-plugin-secrets-harbor"], "the engine's catalog entry")
	assertJSON(t, map[string]any{"type": "vault-plugin-secrets-harbor", "plugin_version": "v1.4.1"}, f.stored["sys/mounts/harbor"], "the engine's mount")
	assertJSON(t, map[string]any{"project": "shop", "push": true, "ttl": "10m", "max_ttl": "10m"}, f.stored["harbor/roles/github-123456789"],
		"the robot the repository's run reads")
	assertJSON(t, map[string]any{"role_type": "jwt", "user_claim": "repository", "bound_audiences": []any{"https://registry.example.com"},
		"bound_claims": map[string]any{"repository_id": "123456789", "ref": "refs/heads/main", "event_name": "push"}, "token_policies": []any{
			"harbor-push-123456789"}, "token_ttl": "15m", "token_max_ttl": "15m"}, f.stored["auth/jwt/role/github-123456789"], "the repository's login role")
	policies, roles := f.state()
	assert.Equal(t, "path \"harbor/creds/github-123456789\" {\n  capabilities = [\"read\"]\n}\n", policies["harbor-push-123456789"])
	assert.Equal(t, "path \"harbor/config\" {\n  capabilities = [\"create\", \"update\", \"read\"]\n}\n", policies[components.HarborEngineRole])
	assertJSON(t, map[string]any{"bound_service_account_names": []any{components.HarborEngineJob}, "bound_service_account_namespaces": []any{"harbor"},
		"token_policies": []any{components.HarborEngineRole}, "token_ttl": "5m"}, roles[components.HarborEngineRole], "the engine account Job's role")
}

func TestSetup_ADroppedRepositoryLosesItsRolesAndAnEmptiedListOrHarborSwitchedOffRemovesTheLoginAndTheEngine(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	everything := []string{"auth/jwt/config", "auth/jwt/role/github-123456789", "harbor/roles/github-123456789", "sys/auth/jwt",
		"sys/mounts/harbor", "sys/plugins/catalog/secret/vault-plugin-secrets-harbor"}
	for _, tc := range []struct {
		name, running             string
		stored, policies, catalog []string
		then                      *components.HarborInputs
		endsAtUnmount             bool
	}{
		{name: "one of two repositories dropped", then: pushing(shopPusher), stored: everything,
			policies: []string{components.HarborEngineRole, "harbor-push-123456789"}, catalog: []string{"v1.4.1"}},
		{name: "the list emptied", then: pushing()},
		{name: "Harbor switched off"},
		{name: "the list emptied while the engine runs an earlier version than the one registered", then: pushing(), running: "v1.4.0"},
		{name: "the list emptied after a run ended at the engine's unmount", then: pushing(), running: "v1.4.0", endsAtUnmount: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := setUpWith(t, recipient, pushing(shopPusher, toolsPusher))
			if tc.running != "" {
				f.engineAt(tc.running)
			}
			f.harbor = tc.then
			if tc.endsAtUnmount {
				f.refuse, f.status = "DELETE sys/mounts/harbor", http.StatusInternalServerError
				out, err := f.runSetup(t, recipient)
				require.Error(t, err, out)
				f.refuse = ""
			}
			before := len(f.callsSoFar())

			out, err := f.runSetup(t, recipient)

			require.NoError(t, err, out)
			assertSetUpWithTheSetupTokenAlone(t, f.callsSoFar()[before:])
			assert.ElementsMatch(t, tc.stored, slices.DeleteFunc(slices.Collect(maps.Keys(f.stored)), func(path string) bool {
				return strings.HasPrefix(path, "kv/") || !storedPath(path) && path != "sys/auth/jwt" && path != "sys/mounts/harbor"
			}), "the login's and the engine's paths left")
			assert.ElementsMatch(t, tc.catalog, slices.Collect(maps.Keys(f.catalog)), "the engine's catalog entries left")
			policies, roles := f.state()
			assert.ElementsMatch(t, tc.policies, slices.DeleteFunc(slices.Collect(maps.Keys(policies)), func(name string) bool {
				return !strings.HasPrefix(name, "harbor-")
			}), "the Harbor policies left")
			_, engineRole := roles[components.HarborEngineRole]
			assert.Equal(t, tc.then != nil && len(tc.then.Pushers) > 0, engineRole, "the engine account Job's role stays while a repository pushes")
		})
	}
}

// Only an enabled login has a later run with an emptied list remove the engine, so a refused login registers none.
func TestSetup_ARefusedGitHubLoginLeavesTheHarborEngineUnregistered(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := setUpWith(t, recipient, nil)
	f.harbor = pushing(shopPusher)
	f.refuse, f.status = "POST sys/auth/jwt", http.StatusForbidden

	out, err := f.runSetup(t, recipient)

	require.Error(t, err, out)
	assert.NotContains(t, f.stored, "sys/plugins/catalog/secret/vault-plugin-secrets-harbor", "the engine's catalog entry")
	assert.NotContains(t, f.stored, "sys/mounts/harbor", "the engine's mount")
}

// engineAt has OpenBao hold the Harbor engine mounted at version and its catalog register it, empty meaning none.
func (f *fakes) engineAt(version string) {
	f.stored["sys/mounts/harbor"] = fmt.Sprintf(`{"type":%q,"plugin_version":%q}`, components.HarborEngine, version)
	f.catalog[version] = true
}

// The second run finds neither the hash nor the version changed, and so reloads nothing.
func TestSetup_AnEngineMountedAtAnotherVersionOrNoneIsTunedToThePinnedOneAndReloadedInPlace(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	for _, from := range []string{"v1.4.0", ""} {
		t.Run("from "+cmp.Or(from, "no version"), func(t *testing.T) {
			f := setUpWith(t, recipient, pushing(shopPusher))
			f.engineAt(from)
			moved, left := []string{"POST sys/mounts/harbor/tune", "POST sys/plugins/reload/backend"}, []string{"", "v1.4.1"}
			if from != "" {
				moved, left = append(moved, "DELETE "+engineCatalog+"?version="+from), left[1:]
			}
			for run, want := range [][]string{moved, {}} {
				before := len(f.callsSoFar())
				out, err := f.runSetup(t, recipient)
				require.NoError(t, err, out)
				assertSetUpWithTheSetupTokenAlone(t, f.callsSoFar()[before:])
				assert.Equal(t, want, slices.DeleteFunc(held(f.callsSoFar()[before:], "setup"), func(c string) bool {
					return !strings.HasPrefix(c, "POST sys/mounts/harbor") && !strings.HasPrefix(c, "POST sys/plugins/reload/") && !strings.HasPrefix(c, "DELETE "+engineCatalog)
				}), "run %d's engine mount, reload and catalog calls", run+1)
			}
			assert.Equal(t, "v1.4.1", f.mountedVersion(), "the version the engine is mounted at")
			assert.ElementsMatch(t, left, slices.Collect(maps.Keys(f.catalog)), "the engine's catalog entries")
		})
	}
}

func TestSetup_KeepsOpenBaoAtTheDeclaredSetAndLeavesEveryRoleTheKitNeverDeclared(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	declaredPolicies, declaredRoles := declaredState(t)
	const legacy, undeclared = "app-secrets-legacy", "shop-reports"
	cases := []struct {
		name, declared            string
		change                    func(policies, roles map[string]string)
		extraPolicies, extraRoles map[string]string
		deleted                   []string
	}{
		{name: "a store already holding every declared policy and role, and a role the kit never declared, stays unchanged",
			change: func(policies, roles map[string]string) {
				policies[undeclared], roles[undeclared] = "its own", `{"its":"own"}`
			},
			extraPolicies: map[string]string{undeclared: "its own"}, extraRoles: map[string]string{undeclared: `{"its":"own"}`}},
		{name: "a store missing a declared policy and role reaches the declared set",
			change: func(policies, roles map[string]string) {
				delete(policies, "app-secrets-writer")
				delete(roles, "app-secrets-writer")
			}},
		{name: "a release that retires a role and its policy by name deletes both, and a role the kit never declared stays",
			change: func(policies, roles map[string]string) {
				policies[legacy], roles[legacy], roles[undeclared] = "retired", `{"retired":true}`, `{"its":"own"}`
			},
			declared:   declaration(t, []string{legacy}, []string{legacy}),
			extraRoles: map[string]string{undeclared: `{"its":"own"}`},
			deleted:    []string{"DELETE sys/policies/acl/" + legacy, "DELETE auth/kubernetes/role/" + legacy}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakes(t)
			f.initialised, f.policies, f.roles, f.declared = true, maps.Clone(declaredPolicies), maps.Clone(declaredRoles), tc.declared
			f.enabled["/v1/sys/mounts/kv"], f.enabled["/v1/sys/auth/kubernetes"] = true, true
			tc.change(f.policies, f.roles)
			wantPolicies, wantRoles := maps.Clone(declaredPolicies), maps.Clone(declaredRoles)
			maps.Copy(wantPolicies, tc.extraPolicies)
			maps.Copy(wantRoles, tc.extraRoles)

			out, err := f.runSetup(t, recipient)

			require.NoError(t, err, out)
			calls := f.callsSoFar()
			assertSetUpWithTheSetupTokenAlone(t, calls)
			f.assertHolds(t, wantPolicies, wantRoles)
			deletes := slices.DeleteFunc(held(calls, "setup"), func(c string) bool { return !strings.HasPrefix(c, http.MethodDelete) })
			assert.ElementsMatch(t, tc.deleted, deletes, "the policies and roles the setup Job deleted")
		})
	}
}

func TestSetup_OnAStoreAnEarlierReleaseInitialisedWithNeitherTheRoleNorASealedFileTheJobOnlyReadsAndFailsNamingTheOwnersStep(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	// What OpenBao answers a login through a missing role is unestablished, so the Job must read each the same way.
	for _, refusal := range []int{http.StatusBadRequest, http.StatusForbidden, http.StatusInternalServerError} {
		t.Run(fmt.Sprintf("a login answered %d", refusal), func(t *testing.T) {
			f := earlierStore(t)
			f.loginRefusal = refusal
			policies, roles := f.state()
			before := f.head()

			out, err := f.runSetup(t, recipient)

			require.Error(t, err, "the setup Job exited 0 on a store it cannot log in to:\n%s", out)
			assert.Contains(t, out, fmt.Sprintf("OpenBao answered %d to POST auth/kubernetes/login", refusal))
			assert.Contains(t, out, "openbao-seal-root", "the failure names the owner's step")
			assert.Contains(t, out, openbaoinit.RootTokenFile, "the failure names the file the owner's step commits")
			for _, c := range f.callsSoFar() {
				assert.True(t, c.method == http.MethodGet || c.path == loginPath, "the setup Job sent %s %s", c.method, c.path)
			}
			assert.Equal(t, before, f.head(), "the setup Job committed to the repository")
			f.assertHolds(t, policies, roles)
		})
	}
}

func TestSetup_WithTheSealedRootTokenWritesTheRoleReplacesTheRootPartKeepsTheRecoveryPartRevokesTheOldTokenAndRemovesTheSealedFile(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := adoptingStore(t)
	earlier, _ := f.file()

	out, err := f.runSetup(t, recipient)

	require.NoError(t, err, out)
	calls := f.callsSoFar()
	minted := f.mintedSoFar()
	require.Len(t, minted, 1, "the root tokens the setup Job minted")
	fresh := minted[0]
	assert.Equal(t, []string{
		"GET auth/token/lookup-self",
		"POST sys/policies/acl/" + openbaoinit.SetupRole,
		"POST auth/kubernetes/role/" + openbaoinit.SetupRole,
		"POST auth/token/create-orphan",
	}, held(calls, "root"), "the old root token checked itself, wrote the setup policy and role, and minted its successor alone")
	assert.Equal(t, []string{"GET auth/token/lookup-self", "POST auth/token/revoke-orphan", "GET auth/token/lookup-self"}, held(calls, "fresh"),
		"the fresh root token checked itself, revoked the old one, then checked it outlived the old one")
	for _, c := range calls {
		switch {
		case c.holder == "root" && c.path == "/v1/sys/policies/acl/"+openbaoinit.SetupRole:
			assert.JSONEq(t, setupPolicyBody, c.body, "the setup policy the old root token wrote")
		case c.holder == "root" && c.path == "/v1/auth/kubernetes/role/"+openbaoinit.SetupRole:
			assert.JSONEq(t, setupRoleBody, c.body, "the setup role the old root token wrote")
		case c.holder == "root" && c.path == "/v1/auth/token/create-orphan":
			assert.JSONEq(t, `{"policies":["root"]}`, c.body, "the token the old root token minted")
		case c.holder == "fresh" && c.path == "/v1/auth/token/revoke-orphan":
			assert.JSONEq(t, fmt.Sprintf(`{"token":%q}`, fakeRootToken), c.body, "the token the fresh one revoked")
			assert.Equal(t, []string{fresh, fakeRecoveryKey}, testutil.RecipientDecryptions(t, c.initFile),
				"the old root token was revoked before the init file opening the fresh one was committed")
		}
	}
	file, ok := f.file()
	require.True(t, ok, "the setup Job removed %s", openbaoinit.InitFile)
	assert.Equal(t, []string{fresh, fakeRecoveryKey}, testutil.RecipientDecryptions(t, file), "the init file opens the fresh root token and the recovery key")
	assert.Equal(t, recoveryPart(t, earlier), recoveryPart(t, file), "the recovery part, byte for byte")
	assert.True(t, f.revoked(fakeRootToken), "the old root token is still valid")
	assert.False(t, f.revoked(fresh), "the fresh root token was revoked")
	_, sealed := f.show(openbaoinit.RootTokenFile)
	assert.False(t, sealed, "the sealed root token is still committed")
	assertSetUpWithTheSetupTokenAlone(t, slices.DeleteFunc(slices.Clone(calls), func(c call) bool { return c.holder == "root" || c.holder == "fresh" }))
	policies, roles := declaredState(t)
	f.assertHolds(t, policies, roles)
	history := testutil.Git(t, "", "--git-dir", f.repo, "log", "--format=%B", defaultBranch)
	for _, secret := range []string{fakeRootToken, fresh, fakeSetupToken, fakeRecoveryKey} {
		assert.NotContains(t, out, secret, "the setup Job or a fake logged a key")
		assert.NotContains(t, history, secret, "a commit message holds a key")
	}
}

func TestSetup_OnARepositoryLargerThanItsMemoryDiskAdoptsTheSealedRootTokenAndChangesItsTwoFilesAloneAfterAnotherWritersPushBeatIts(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := adoptingStore(t)
	testutil.LargeFiles(f.commit)
	f.tools = map[string]string{"git": anotherWriterPushesFirst + testutil.MemoryDiskGit(t, setupPod(t))}
	before := f.head()

	out, err := f.runSetup(t, recipient)

	require.NoError(t, err, out)
	assert.Equal(t, []string{"D " + openbaoinit.RootTokenFile, "M " + openbaoinit.InitFile, "A theirs.yaml"}, f.changedSince(before),
		"the files the setup Job's commits and the other writer's changed")
	assertEverySSHCallPinned(t, out)
}

func TestSetup_ACloneThatFailsSaysWhatGitPrintedOrThatItPrintedNothing(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	testutil.RequireACloneFailureSays(t, func(t *testing.T, git string) (string, error) {
		f := newFakes(t)
		f.tools = map[string]string{"git": git}
		return f.runSetup(t, recipient)
	})
}

// failsPush is a fake git whose every push fails.
const failsPush = `case " $* " in *" push "*) echo 'remote: rejected' >&2; exit 1 ;; esac
exec "$(PATH=${PATH#*:} command -v git)" "$@"`

func TestSetup_AJobThatCannotCommitTheNewRootPartLeavesTheOldTokenUnrevokedUntilANextRunCommitsOne(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := adoptingStore(t)
	earlier, _ := f.file()
	f.tools = map[string]string{"git": failsPush}

	out, err := f.runSetup(t, recipient)

	require.Error(t, err, "the setup Job exited 0 without committing the new root part:\n%s", out)
	minted := f.mintedSoFar()
	require.Len(t, minted, 1, "the root tokens the setup Job minted")
	assert.False(t, f.revoked(fakeRootToken), "the old root token was revoked while the init file opens it alone")
	assert.True(t, f.revoked(minted[0]), "the fresh root token, which nothing records, is still valid")
	assert.Equal(t, []string{"GET auth/token/lookup-self", "POST auth/token/revoke-self"}, held(f.callsSoFar(), "fresh"),
		"the fresh root token checked itself, then revoked itself alone")
	file, _ := f.file()
	assert.Equal(t, earlier, file, "the init file changed")
	_, sealed := f.show(openbaoinit.RootTokenFile)
	assert.True(t, sealed, "the sealed root token was removed while it opens the one valid root token")

	f.tools = nil
	out, err = f.runSetup(t, recipient)

	require.NoError(t, err, out)
	minted = f.mintedSoFar()
	require.Len(t, minted, 2, "the root tokens the setup Jobs minted")
	assert.True(t, f.revoked(fakeRootToken), "the next run left the old root token valid")
	file, _ = f.file()
	assert.Equal(t, []string{minted[1], fakeRecoveryKey}, testutil.RecipientDecryptions(t, file), "the init file the next run committed")
}

func TestSetup_AMintedRootTokenWithAParentOrAnExpiryIsRevokedAndTheInitFileStillOpensTheSealedOne(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	for name, mint := range map[string]func(*fakes){
		"a child of the sealed root token": func(f *fakes) { f.mintsChild = true },
		"a token that expires":             func(f *fakes) { f.mintsTTL = 3600 },
	} {
		t.Run(name, func(t *testing.T) {
			f := adoptingStore(t)
			mint(f)
			earlier, _ := f.file()

			out, err := f.runSetup(t, recipient)

			require.Error(t, err, "the setup Job exited 0 holding a root token the old one's revocation may end:\n%s", out)
			minted := f.mintedSoFar()
			require.Len(t, minted, 1, "the root tokens the setup Job minted")
			assert.False(t, f.revoked(fakeRootToken), "the old root token was revoked")
			assert.True(t, f.revoked(minted[0]), "the fresh root token, which nothing records, is still valid")
			assert.Equal(t, []string{"GET auth/token/lookup-self", "POST auth/token/revoke-self"}, held(f.callsSoFar(), "fresh"),
				"the fresh root token checked itself, then revoked itself alone")
			file, _ := f.file()
			assert.Equal(t, earlier, file, "the init file changed")
			_, sealed := f.show(openbaoinit.RootTokenFile)
			assert.True(t, sealed, "the sealed root token was removed while it opens the one valid root token")
			assert.Contains(t, out, openbaoinit.RootTokenFile, "the failure names the file whose root token stays valid")
		})
	}
}

// failsEncryptingAToken is a fake gpg that encrypts the probe alone.
const failsEncryptingAToken = `in=$(cat)
[ "$in" = probe ] || { echo 'gpg: encryption failed' >&2; exit 2; }
printf '%s' "$in" | "$(PATH=${PATH#*:} command -v gpg)" "$@"`

func TestSetup_AFreshRootTokenTheJobCannotEncryptIsRevokedAndTheInitFileStillOpensTheSealedOne(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := adoptingStore(t)
	earlier, _ := f.file()
	f.tools = map[string]string{"gpg": failsEncryptingAToken}

	out, err := f.runSetup(t, recipient)

	require.Error(t, err, "the setup Job exited 0 without committing the new root part:\n%s", out)
	minted := f.mintedSoFar()
	require.Len(t, minted, 1, "the root tokens the setup Job minted")
	assert.True(t, f.revoked(minted[0]), "the fresh root token, which nothing records, is still valid")
	assert.False(t, f.revoked(fakeRootToken), "the old root token was revoked")
	file, _ := f.file()
	assert.Equal(t, earlier, file, "the init file changed")
	_, sealed := f.show(openbaoinit.RootTokenFile)
	assert.True(t, sealed, "the sealed root token was removed while it opens the one valid root token")
}

func TestSetup_ARunThatCommittedTheFreshRootTokenButLeftTheSealedOneValidHasTheNextRunRevokeItWithoutMintingAnother(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := adoptingStore(t)
	f.refuse, f.status = "POST auth/token/revoke-orphan", http.StatusInternalServerError

	out, err := f.runSetup(t, recipient)

	require.Error(t, err, "the setup Job exited 0 with the sealed root token still valid:\n%s", out)
	minted := f.mintedSoFar()
	require.Len(t, minted, 1, "the root tokens the setup Job minted")
	fresh := minted[0]
	file, _ := f.file()
	assert.Equal(t, []string{fresh, fakeRecoveryKey}, testutil.RecipientDecryptions(t, file), "the init file the failed run committed")
	assert.False(t, f.revoked(fresh), "the fresh root token the init file opens was revoked")
	assert.False(t, f.revoked(fakeRootToken), "the old root token was revoked although OpenBao refused it")

	f.refuse = ""
	out, err = f.runSetup(t, recipient)

	require.NoError(t, err, out)
	assert.Equal(t, []string{fresh}, f.mintedSoFar(), "the root tokens the setup Jobs minted")
	assert.True(t, f.revoked(fakeRootToken), "the sealed root token is still valid")
	assert.False(t, f.revoked(fresh), "the fresh root token the init file opens was revoked")
	file, _ = f.file()
	assert.Equal(t, []string{fresh, fakeRecoveryKey}, testutil.RecipientDecryptions(t, file), "the init file the next run left")
	_, sealed := f.show(openbaoinit.RootTokenFile)
	assert.False(t, sealed, "the sealed root token is still committed")
}

func TestSetup_ASealedTokenOpenBaoRefusesWhileNoRunReplacedTheInitFileFailsAndKeepsTheSealedFile(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := adoptingStore(t)
	f.tokens[fakeRootToken].revoked = true
	before := f.head()

	out, err := f.runSetup(t, recipient)

	require.Error(t, err, "the setup Job exited 0 holding no working token:\n%s", out)
	assert.Contains(t, out, openbaoinit.RootTokenFile, "the failure names the sealed file")
	assert.Equal(t, before, f.head(), "the setup Job committed to the repository")
	assert.Empty(t, f.mintedSoFar(), "the setup Job minted a root token")
}

// setupJobEmail is the author the setup Job commits as.
const setupJobEmail = "openbao-setup@mitstack.dev"

func TestSetup_AnInitFileAPersonReplacedAfterTheSealedFileHasTheJobAdoptTheSealedTokenAsOnAnyRun(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := adoptingStore(t)
	f.commit(openbaoinit.InitFile, "OpenBao root token:\n"+pgpMessage(t, fakeRootToken)+recoveryHeading+"\n"+pgpMessage(t, fakeRecoveryKey))

	out, err := f.runSetup(t, recipient)

	require.NoError(t, err, out)
	minted := f.mintedSoFar()
	require.Len(t, minted, 1, "the root tokens the setup Job minted")
	assert.False(t, f.revoked(minted[0]), "the fresh root token the init file opens was revoked")
	assert.True(t, f.revoked(fakeRootToken), "the sealed root token is still valid")
	file, _ := f.file()
	assert.Equal(t, []string{minted[0], fakeRecoveryKey}, testutil.RecipientDecryptions(t, file), "the init file the setup Job left")
}

func TestSetup_AFreshRootTokenThatFallsWithTheSealedOneFailsSayingTheRecoveryKeyMintsTheNext(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := adoptingStore(t)
	f.revokeCascades = true

	out, err := f.runSetup(t, recipient)

	require.Error(t, err, "the setup Job exited 0 with no working root token:\n%s", out)
	assert.Contains(t, out, "recovery key", "the failure says what mints the next root token")
	_, sealed := f.show(openbaoinit.RootTokenFile)
	assert.True(t, sealed, "the sealed file was removed")
}

func TestSetup_ASealedFileTheJobCannotUseFailsNamingItAndWritesNothing(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	cases := map[string]struct {
		sealedToAnother, unreadableCertificate bool
		want                                   string
	}{
		"a sealed file sealed to another cluster's certificate": {sealedToAnother: true, want: openbaoinit.CertificateFile},
		"a repository whose certificate the Job cannot read":    {unreadableCertificate: true, want: "cannot read"},
		"a sealed file Sealed Secrets has not opened yet":       {want: "Sealed Secrets"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := earlierStore(t)
			_, _, certificate := testutil.SealedSecretsKeyPair(t)
			sealedTo := certificate
			if tc.sealedToAnother {
				_, _, sealedTo = testutil.SealedSecretsKeyPair(t)
			}
			if tc.unreadableCertificate {
				certificate = []byte("no certificate\n")
			}
			f.withSealedRootToken(t, certificate, sealedTo)
			policies, roles := f.state()
			before := f.head()

			out, err := f.runSetup(t, recipient)

			require.Error(t, err, "the setup Job exited 0 with %s:\n%s", name, out)
			assert.Contains(t, out, openbaoinit.RootTokenFile, "the failure names the sealed file")
			assert.Contains(t, out, tc.want)
			for _, c := range f.callsSoFar() {
				assert.Equal(t, http.MethodGet, c.method, "the setup Job sent %s %s", c.method, c.path)
			}
			assert.Equal(t, before, f.head(), "the setup Job committed to the repository")
			f.assertHolds(t, policies, roles)
			assert.Empty(t, f.mintedSoFar(), "the setup Job minted a root token")
		})
	}
}

func TestSetup_ASealedTokenAnEarlierRunRevokedHasTheSealedFileRemovedAndTheDeclaredSetWritten(t *testing.T) {
	_, recipient := testutil.Recipient(t)
	f := adoptingStore(t)
	policies, roles := declaredState(t)
	f.policies[openbaoinit.SetupRole], f.roles[openbaoinit.SetupRole] = policies[openbaoinit.SetupRole], roles[openbaoinit.SetupRole]
	f.tokens[fakeRootToken].revoked = true
	f.commitBy(setupJobEmail, openbaoinit.InitFile, "OpenBao root token:\n"+pgpMessage(t, "s.fresh-root-token-0123456789")+recoveryHeading+"\n"+pgpMessage(t, fakeRecoveryKey))
	earlier, _ := f.file()

	out, err := f.runSetup(t, recipient)

	require.NoError(t, err, out)
	assert.Equal(t, []string{"GET auth/token/lookup-self"}, held(f.callsSoFar(), "root"), "the calls the revoked root token carried")
	assert.Empty(t, f.mintedSoFar(), "the setup Job minted a root token")
	_, sealed := f.show(openbaoinit.RootTokenFile)
	assert.False(t, sealed, "the sealed root token is still committed")
	file, _ := f.file()
	assert.Equal(t, earlier, file, "the init file changed")
	f.assertHolds(t, policies, roles)
}

func TestDeclared_EachRoleNamesADeclaredPolicyAndNoRetiredNameIsDeclared(t *testing.T) {
	var d struct {
		Policies []struct{ Name string }
		Roles    []struct {
			Name string
			Role struct {
				Policies []string `json:"token_policies"`
			}
		}
		Retired struct{ Policies, Roles []string }
	}

	require.NoError(t, json.Unmarshal([]byte(openbaoinit.Declared()), &d))

	var policies, roles []string
	for _, p := range d.Policies {
		policies = append(policies, p.Name)
	}
	for _, r := range d.Roles {
		roles = append(roles, r.Name)
		for _, p := range r.Role.Policies {
			assert.Contains(t, policies, p, "the role %s names an undeclared policy", r.Name)
		}
	}
	assert.Contains(t, roles, openbaoinit.SetupRole, "the declaration keeps the setup Job's own role")
	for _, name := range d.Retired.Policies {
		assert.NotContains(t, policies, name, "a retired policy is declared")
	}
	for _, name := range d.Retired.Roles {
		assert.NotContains(t, roles, name, "a retired role is declared")
	}
}
