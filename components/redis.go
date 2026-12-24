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

// HarborAcrossZones is manifests with Harbor's Redis placed one server in each of three zones of podZones, or as evenly
// as two allow, and leaves it as it is for fewer.
func HarborAcrossZones(manifests []Manifest, podZones []string) ([]Manifest, error) {
	zones := distinctZones(podZones)
	i := slices.IndexFunc(manifests, func(m Manifest) bool { return m.Name == harborRedis.name })
	if i < 0 || len(zones) < fewestSpreadZones {
		return manifests, nil
	}
	spread, onePerZone, err := harborRedis.spread(manifests[i].Bytes, zones)
	if err != nil {
		return nil, fmt.Errorf("spreading Harbor's Redis over the zones %v: %w", zones, err)
	}
	placed := slices.Clone(manifests)
	placed[i].Bytes, placed[i].Spread = spread, onePerZone
	return placed, nil
}
