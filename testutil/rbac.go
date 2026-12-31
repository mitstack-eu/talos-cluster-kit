package testutil

import (
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// Rights lists each right docs give account of namespace, as "<verbs> <group>/<resource> <names> in <namespace>", and fails
// for a binding that names any other subject.
func Rights(t *testing.T, docs []map[string]any, namespace, account string) []string {
	t.Helper()
	var rights []string
	for _, binding := range slices.Concat(Kind(docs, "RoleBinding"), Kind(docs, "ClusterRoleBinding")) {
		require.Equal(t, []any{map[string]any{"kind": "ServiceAccount", "name": account, "namespace": namespace}}, binding["subjects"])
		kind, name, in := Field(t, binding, "roleRef", "kind").(string), Field(t, binding, "roleRef", "name"), Field(t, binding, "metadata", "namespace")
		role := slices.IndexFunc(Kind(docs, kind), func(doc map[string]any) bool {
			return Field(t, doc, "metadata", "name") == name && Field(t, doc, "metadata", "namespace") == in
		})
		require.GreaterOrEqual(t, role, 0, "the %s %v in %v that a binding names", kind, name, in)
		for _, rule := range ListOf(Kind(docs, kind)[role]["rules"]) {
			for _, group := range Field(t, rule, "apiGroups").([]any) {
				for _, resource := range Field(t, rule, "resources").([]any) {
					right := fmt.Sprintf("%v %v/%v", Field(t, rule, "verbs"), group, resource)
					if names := ListOf(Field(t, rule, "resourceNames")); names != nil {
						right += fmt.Sprintf(" %v", names)
					}
					if in != nil {
						right += fmt.Sprintf(" in %v", in)
					}
					rights = append(rights, right)
				}
			}
		}
	}
	return rights
}

// SecretReaders are the subjects, as namespace/name for a service account, group:name for a group and user:name for a
// user, that a binding of docs lets get, list or watch the Secret named secret in namespace.
func SecretReaders(t *testing.T, docs []map[string]any, namespace, secret string) []string {
	t.Helper()
	rules := map[string][]any{}
	for _, doc := range docs {
		if doc["kind"] == "Role" || doc["kind"] == "ClusterRole" {
			ns, _ := Field(t, doc, "metadata", "namespace").(string)
			key := fmt.Sprintf("%v/%s/%v", doc["kind"], ns, Field(t, doc, "metadata", "name"))
			rules[key] = slices.Concat(rules[key], ListOf(doc["rules"]))
		}
	}
	readers := map[string]bool{}
	for _, doc := range docs {
		ns, _ := Field(t, doc, "metadata", "namespace").(string)
		bindingNamespace := ""
		switch {
		// Argo CD applies a Role or RoleBinding rendered without a namespace to its Application's, which may be namespace.
		case doc["kind"] == "RoleBinding" && (ns == namespace || ns == ""):
			bindingNamespace = namespace
		case doc["kind"] != "ClusterRoleBinding":
			continue
		}
		ref, _ := doc["roleRef"].(map[string]any)
		// A ClusterRole's key has no namespace, and a Role rendered without one counts as one in the binding's.
		granted := rules[fmt.Sprintf("%v//%v", ref["kind"], ref["name"])]
		if ref["kind"] == "Role" {
			granted = slices.Concat(rules[fmt.Sprintf("Role/%s/%v", bindingNamespace, ref["name"])], granted)
		}
		if !grantsSecretRead(granted, secret) {
			continue
		}
		for _, raw := range ListOf(doc["subjects"]) {
			subject, _ := raw.(map[string]any)
			switch subject["kind"] {
			case "Group":
				readers[fmt.Sprintf("group:%v", subject["name"])] = true
			case "User":
				readers[fmt.Sprintf("user:%v", subject["name"])] = true
			default:
				// The API server reads a service account subject with no namespace as one in its binding's namespace.
				subjectNamespace, _ := subject["namespace"].(string)
				if subjectNamespace == "" {
					subjectNamespace = bindingNamespace
				}
				readers[fmt.Sprintf("%s/%v", subjectNamespace, subject["name"])] = true
			}
		}
	}
	return slices.Sorted(maps.Keys(readers))
}

// grantsSecretRead is whether a rule of rules lets its holder get, list or watch the Secret named secret.
func grantsSecretRead(rules []any, secret string) bool {
	for _, raw := range rules {
		rule, _ := raw.(map[string]any)
		groups, resources, verbs, names := ListOf(rule["apiGroups"]), ListOf(rule["resources"]), ListOf(rule["verbs"]), ListOf(rule["resourceNames"])
		core := slices.Contains(groups, any("")) || slices.Contains(groups, any("*"))
		onSecrets := slices.Contains(resources, any("secrets")) || slices.Contains(resources, any("*"))
		reads := slices.ContainsFunc(verbs, func(v any) bool { return v == "get" || v == "list" || v == "watch" || v == "*" })
		named := len(names) == 0 || slices.Contains(names, any(secret))
		if core && onSecrets && reads && named {
			return true
		}
	}
	return false
}
