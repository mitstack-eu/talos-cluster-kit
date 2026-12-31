package robotclustertest

import (
	"fmt"
	"slices"
	"strings"

	"github.com/mitstack-eu/talos-cluster-kit/controlplane"
	"github.com/mitstack-eu/talos-cluster-kit/operator/robotcluster"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

// OwnersKeys is whether the recovery keys the repository of a cluster that hosts the platform holds, and the deploy
// keys GitHub takes, are those the cluster runs with. It is empty for any other cluster, and until an install has made
// the cluster's image.
func (e *Env) OwnersKeys() []string {
	e.T.Helper()
	if e.Params[robotcluster.ParamHostsPlatform] != "true" {
		return nil
	}
	manifests := e.hostingManifests()
	if manifests == nil {
		return nil
	}
	files := e.GitHub.RepoFiles(e.Repo())
	sealKey, sealedSecretsKey := testutil.RecipientDecryptions(e.T, files[robotcluster.SealKeyFile]), testutil.RecipientDecryptions(e.T, files[robotcluster.SealedSecretsKeyFile])
	if len(sealKey) != 1 || len(sealedSecretsKey) != 1 {
		return []string{fmt.Sprintf("the repository holds %d seal keys and %d Sealed Secrets keys", len(sealKey), len(sealedSecretsKey))}
	}
	runs := func(line string) bool {
		return slices.ContainsFunc(manifests, func(m string) bool { return strings.Contains(m, line) })
	}
	opens := runs(strings.Split(sealedSecretsKey[0], "\n")[1])
	keys := []string{fmt.Sprintf("OpenBao's seal key is the running cluster's: %t", runs("key: "+sealKey[0])),
		fmt.Sprintf("the Sealed Secrets key is the running cluster's: %t", opens)}
	if !opens {
		return keys
	}
	for _, m := range manifests {
		for _, sealed := range testutil.Kind(testutil.Documents(e.T, []byte(m)), "SealedSecret") {
			secret := testutil.Unseal(e.T, []byte(sealedSecretsKey[0]), sealed)
			for _, private := range secret.Data {
				if !strings.Contains(private, "OPENSSH PRIVATE KEY") {
					continue
				}
				public := testutil.AuthorizedKey(e.T, private)
				taken := slices.ContainsFunc(e.GitHub.DeployKeys(e.Repo()), func(k robotcluster.DeployKey) bool { return k.Key == public })
				keys = append(keys, fmt.Sprintf("GitHub takes the deploy key of %s: %t", secret.Name, taken))
			}
		}
	}
	slices.Sort(keys)
	return keys
}

// hostingManifests is each manifest the serving server gave the builder whose snapshot the cluster boots.
func (e *Env) hostingManifests() (manifests []string) {
	for id := range e.Cloud.Snapshots {
		builder := e.Cloud.ImagedFrom[id]
		if builder.Labels[controlplane.KeyRole] != string(controlplane.RoleBuilder) {
			continue
		}
		for _, spec := range e.Cloud.ServerSpecs {
			if spec.Labels[controlplane.KeyRole] != string(controlplane.RoleServing) || spec.Labels[controlplane.KeyMadeBy] != builder.Labels[controlplane.KeyMadeBy] {
				continue
			}
			for path, content := range testutil.UserDataFiles(e.T, spec.UserData) {
				if !strings.HasSuffix(path, "/hosting.yaml") {
					continue
				}
				for _, doc := range testutil.Kind(testutil.Documents(e.T, []byte(content)), "KubeInlineManifestConfig") {
					manifests = append(manifests, doc["manifest"].(string))
				}
			}
		}
	}
	return manifests
}
