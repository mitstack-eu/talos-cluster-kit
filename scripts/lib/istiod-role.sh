#!/usr/bin/env bash
# Defines narrow_istiod_role, which replaces the three wildcards of istiod's
# ClusterRole in a rendered file with names the render itself holds: the
# plural of each CRD of the rule's Istio groups that the base render defines,
# each Gateway API resource whose status the role writes, and update alone on
# an Ingress's status. It fails, naming the text or rule it did not find, when
# the chart's text of a wildcard changes or a Gateway API status rule is
# missing, doubled or lists a name not ending in /status.
# Usage: . scripts/lib/istiod-role.sh; narrow_istiod_role <istiod.yaml> <istio-base.yaml>
# It exists because no value of Istio's istiod chart narrows those three
# wildcards, and it reads every name from the render so no second list exists.

narrow_istiod_role() {
  awk -v role=istiod-clusterrole-istio-system -v base="$2" -v rendered="$1" '
    function fail(why) { printf "narrow_istiod_role: %s\n", why > "/dev/stderr"; failed = 1; exit 1 }
    function indent(line) { match(line, /^ */); return RLENGTH }
    function blank(line) { return line ~ /^[ \t]*(#.*)?$/ }
    # flat turns a flow list such as [ "a", "b" ] into a,b.
    function flat(value) { gsub(/[][" \t]/, "", value); return value }
    # flow turns a,b into ["a", "b"].
    function flow(list,   out) { out = list; gsub(/,/, "\", \"", out); return "[\"" out "\"]" }
    # sorted returns the names of list, a,b, in byte order and each once.
    function sorted(list,   names, count, i, j, held, out) {
      count = split(list, names, ",")
      for (i = 2; i <= count; i++) {
        held = names[i]
        for (j = i - 1; j >= 1 && names[j] > held; j--) names[j + 1] = names[j]
        names[j + 1] = held
      }
      out = ""
      for (i = 1; i <= count; i++) if (i == 1 || names[i] != names[i - 1]) out = out (out == "" ? "" : ",") names[i]
      return out
    }
    function end_crd() { if (kind == "CustomResourceDefinition" && group != "" && plural != "") plurals[group] = plurals[group] "," plural }

    FILENAME == base {
      if ($0 ~ /^---([ \t]|$)/) { end_crd(); kind = group = plural = section = ""; in_names = 0; next }
      if ($0 ~ /^kind:/) { kind = $0; sub(/^kind:[ \t]*/, "", kind); sub(/[ \t]+$/, "", kind) }
      if ($0 ~ /^[^ \t#]/) section = $0
      if (section ~ /^spec:/ && $0 ~ /^  group:/) { group = flat(substr($0, index($0, ":") + 1)) }
      if (section ~ /^spec:/ && $0 ~ /^  [^ ]/) in_names = ($0 ~ /^  names:[ \t]*$/)
      if (section ~ /^spec:/ && in_names && $0 ~ /^    plural:/) { plural = flat(substr($0, index($0, ":") + 1)) }
      next
    }
    { line[++n] = $0 }

    # read_rule records the rule whose first line is at, its fields flat and the lines of its flow lists, returning
    # the line after it.
    function read_rule(at, r,   i, key, value) {
      for (i = at; i <= n; i++) {
        if (i > at && (indent(line[i]) <= 2 && !blank(line[i]))) break
        if (blank(line[i])) continue
        if (line[i] ~ /^ *- [^ ]/ && i > at && indent(line[i]) >= 4) {
          field[r, key] = field[r, key] (field[r, key] == "" ? "" : ",") flat(substr(line[i], index(line[i], "-") + 1))
          continue
        }
        key = line[i]; sub(/^ *(- )?/, "", key); value = substr(key, index(key, ":") + 1); sub(/:.*/, "", key)
        field[r, key] = flat(value)
        if (value ~ /^[ \t]*\[/) at_line[r, key] = i
      }
      return i
    }

    # rules_with counts the rules whose key holds value, besides those whose groups each match groups, returning the
    # last one in found.
    function rules_with(groups, key, value, other_key, other_value,   r, count, names, k, i, all) {
      count = 0
      for (r = 1; r <= rules; r++) {
        if (field[r, key] != value || (other_key != "" && field[r, other_key] != other_value)) continue
        k = split(field[r, "apiGroups"], names, ","); all = k > 0
        for (i = 1; i <= k; i++) if (names[i] !~ groups) all = 0
        if (all) { count++; found = r }
      }
      return count
    }

    function replace(r, key, list,   prefix) {
      prefix = line[at_line[r, key]]; sub(/[a-zA-Z]+:.*$/, "", prefix)
      line[at_line[r, key]] = prefix key ": " list
    }

    function istio_names(r,   groups, k, i, names) {
      k = split(field[r, "apiGroups"], groups, ","); names = ""
      for (i = 1; i <= k; i++) if (groups[i] in plurals) names = names plurals[groups[i]]
      if (names == "") fail(base " defines no CustomResourceDefinition of the groups " field[r, "apiGroups"] ", whose names the role would read")
      return sorted(substr(names, 2))
    }

    function status_names(group,   pattern, count, names, k, i, out) {
      pattern = group; gsub(/\./, "\\.", pattern)
      count = rules_with("^" pattern "$", "verbs", "update,patch")
      if (count != 1) fail(role " holds " count " status rules of " group " with verbs [\"update\", \"patch\"], where the step reads its names from exactly one")
      k = split(field[found, "resources"], names, ","); out = ""
      for (i = 1; i <= k; i++) {
        if (names[i] !~ /\/status$/) fail("the status rule of " group " in " role " lists " names[i] ", which does not end in /status")
        out = out "," substr(names[i], 1, length(names[i]) - length("/status"))
      }
      return substr(out, 2)
    }

    # find_role sets start to the line before the one document that is the ClusterRole role, failing on none or more.
    function find_role(   i, doc, in_metadata, kind_of, named, count) {
      doc = 0
      for (i = 1; i <= n; i++) {
        if (line[i] ~ /^---([ \t]|$)/) { doc = i; continue }
        if (line[i] ~ /^[^ \t#]/) in_metadata = (line[i] ~ /^metadata:[ \t]*$/)
        if (line[i] ~ /^kind: ClusterRole[ \t]*$/) kind_of[doc] = 1
        if (in_metadata && line[i] ~ "^  name: " role "[ \t]*$") named[doc] = 1
      }
      count = 0
      for (doc in named) if (doc in kind_of) { count++; start = doc }
      if (count != 1) fail(rendered " holds " count " ClusterRoles " role ", where the step narrows exactly one")
    }

    # read_rules records each rule of the document after start.
    function read_rules(   i) {
      for (i = start + 1; i <= n && line[i] !~ /^---([ \t]|$)/ && line[i] !~ /^rules:/; i++) {}
      for (i++; i <= n && line[i] !~ /^---([ \t]|$)/ && (blank(line[i]) || indent(line[i]) > 0); ) {
        if (line[i] ~ /^  - /) i = read_rule(i, ++rules); else i++
      }
    }

    # only returns the rule found when count is one, and fails naming the text the step looked for otherwise.
    function only(count, text) {
      if (count != 1) fail(role " holds " count " rules granting " text ", where the step narrows exactly one")
      return found
    }

    END {
      if (failed) exit 1
      end_crd()
      find_role()
      read_rules()
      istio = only(rules_with("\\.istio\\.io$", "resources", "*"), "resources: [\"*\"] on the *.istio.io groups")
      ingress = only(rules_with("^networking\\.k8s\\.io$", "resources", "ingresses/status", "verbs", "*"),
        "verbs: [\"*\"] on networking.k8s.io ingresses/status")
      gateway = only(rules_with(".", "resources", "*", "apiGroups", "gateway.networking.k8s.io,gateway.networking.x-k8s.io"),
        "resources: [\"*\"] on [\"gateway.networking.k8s.io\", \"gateway.networking.x-k8s.io\"]")
      gateway_names = status_names("gateway.networking.k8s.io") "," status_names("gateway.networking.x-k8s.io")

      replace(istio, "resources", flow(istio_names(istio)))
      replace(ingress, "verbs", flow("update"))
      replace(gateway, "resources", flow(sorted(gateway_names)))
      for (i = 1; i <= n; i++) print line[i]
    }
  ' "$2" "$1" > "$1.narrowed" || { rm -f "$1.narrowed"; return 1; }
  mv "$1.narrowed" "$1"
}
