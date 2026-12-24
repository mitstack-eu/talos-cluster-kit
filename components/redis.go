package components

import (
	_ "embed"
	"fmt"
	"slices"
	"strings"

	"go.yaml.in/yaml/v4"
)

var (
	//go:embed argocd/redis-ha.yaml
	argoCDRedisServers []byte
	//go:embed harbor/redis.yaml
	harborRedisServers []byte
)

// argoCDRedis runs Argo CD's Redis as three servers behind three proxies where the workers stand in three zones. The
// manifest does not vote, since Argo CD's high-availability guide calls its Redis a disposable cache that can be rebuilt.
var argoCDRedis = spreadManifest{name: "argocd", fewestZones: mostCopies, prepare: withArgoCDRedisServers,
	deployments: []spreadDeployment{{name: "argocd-redis-ha-haproxy"}, {name: "argocd-redis-ha-server", statefulSet: true}}}

// harborRedis keeps three servers on two zones too, since two Sentinels must agree on the one that writes.
var harborRedis = spreadManifest{name: HarborName,
	deployments: []spreadDeployment{{name: "harbor-redis-ha-server", statefulSet: true, fewestCopies: mostCopies, ownBudget: true}}}

// withArgoCDRedisServers is Argo CD's manifest with its single Redis replaced by the servers and their proxies, which
// tolerate the taints the single one does.
func withArgoCDRedisServers(manifest []byte) ([]byte, error) {
	docs := splitDocuments(string(manifest))
	at, single, err := documentIn(docs, placesOf(docs, declaresDeployment), "Deployment", "argocd-redis")
	if err != nil {
		return nil, err
	}
	tolerations := mappingValue(podTemplateSpec(single), "tolerations")
	config, _, err := documentIn(docs, placesOf(docs, func(doc string) bool { return declaresKind(doc, "ConfigMap") }), "ConfigMap", "argocd-redis-health-configmap")
	if err != nil {
		return nil, err
	}
	kept := make([]string, 0, len(docs))
	for i, doc := range docs {
		if i != at && i != config {
			kept = append(kept, doc)
		}
	}
	servers := splitDocuments(string(argoCDRedisServers))
	if tolerations != nil {
		for _, i := range slices.Concat(placesOf(servers, declaresDeployment), placesOf(servers, declaresStatefulSet)) {
			var root yaml.Node
			if err := yaml.Unmarshal([]byte(servers[i]), &root); err != nil {
				return nil, fmt.Errorf("decoding Argo CD's Redis servers: %w", err)
			}
			if err := setValue(podTemplateSpec(root.Content[0]), "tolerations", tolerations); err != nil {
				return nil, err
			}
			placed, err := marshal(root.Content[0])
			if err != nil {
				return nil, err
			}
			servers[i] = string(placed)
		}
	}
	last := len(kept) - 1
	kept[last] = strings.TrimRight(kept[last], "\n") + "\n"
	return []byte(strings.Join(append(kept, servers...), documentSeparator+"\n")), nil
}
