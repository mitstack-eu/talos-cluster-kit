package components_test

// The dashboards and alert rules the kit keeps for every Talos cluster, and the coded "Cluster answers" matching Grafana's export.

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v4"

	"github.com/mitstack-eu/talos-cluster-kit/components"
	"github.com/mitstack-eu/talos-cluster-kit/testutil"
)

const (
	answersGroup        = "mitstack-cluster-answers"
	exportedAnswersFile = "testdata/grafana-export/answers.json"
	// ownAlertExcluded is the one rule allowed to differ: a stored rule counting ALERTS would count its own firing state and never resolve.
	ownAlertExcluded = "Stack alert firing"
)

var (
	dashboardFileName = regexp.MustCompile(`^[a-z0-9]+\.json$`)
	ruleGroupFileName = regexp.MustCompile(`^(metrics|logs)/[a-z0-9-]+\.yaml$`)
	alertName         = regexp.MustCompile(`^[A-Z][A-Za-z0-9]*$`)
	alertsSelector    = regexp.MustCompile(`ALERTS\{[^}]*`)
	kindOfSourceType  = map[string]string{"prometheus": "metrics", "loki": "logs", "tempo": "traces"}
	answersRuleKinds  = []string{"metrics", "logs"}
)

// exportedAnswers is a reduced copy of Grafana's export, holding only what the comparison reads.
type exportedAnswers struct {
	Panels []struct {
		Title   string
		Type    string
		Queries []panelQuery
	}
	Rules struct {
		Interval string
		Rules    []exportedRule
	}
}

type panelQuery struct{ Kind, Text string }

type exportedRule struct {
	Title, Kind, Query, Comparison, Pending, NoData string
	Value                                           float64
}

type ruleGroup struct {
	Name     string
	Interval string
	Rules    []rule
}

type rule struct {
	Alert       string
	Expr        string
	For         string
	Labels      map[string]string
	Annotations map[string]string
}

type codedAnswers struct {
	dashboard map[string]any
	groups    map[string]ruleGroup
}

func TestTelemetryAnswers_MatchTheExportApartFromTheOwnAlertExcluded(t *testing.T) {
	golden := readExportedAnswers(t)
	require.Len(t, golden.Panels, 46, "the export's panels")
	require.Len(t, golden.Rules.Rules, 12, "the export's rules")

	differences := answersDifferences(golden, readCodedAnswers(t))

	assert.Empty(t, differences, "the coded Cluster answers differs from the export")
}

func TestTelemetryAnswers_ComparisonNamesEachDrift(t *testing.T) {
	cases := []struct {
		name string
		edit func(t *testing.T, coded *codedAnswers)
		want string
	}{
		{
			name: "a Stack alert firing whose query differs in more than its own alert name fails naming the rule",
			edit: func(t *testing.T, coded *codedAnswers) {
				r := ruleTitled(t, coded.groups["metrics"], ownAlertExcluded)
				r.Expr = strings.Replace(r.Expr, `"NodeSilent"`, `"NodeDown"`, 1)
			},
			want: `rule "Stack alert firing" evaluates`,
		},
		{
			name: "a panel whose query lost its cluster filter fails naming the panel",
			edit: func(t *testing.T, coded *codedAnswers) {
				target := asMaps(panelTitled(t, coded.dashboard, "Error log lines by service")["targets"])[0]
				target["expr"] = strings.Replace(target["expr"].(string), ` | mitstack_subscription_id=~"$cluster"`, "", 1)
			},
			want: `panel "Error log lines by service" reads`,
		},
		{
			name: "a log rule placed in the metrics group fails naming the rule and the kind its exported query reads",
			edit: func(t *testing.T, coded *codedAnswers) {
				logs, metrics := coded.groups["logs"], coded.groups["metrics"]
				metrics.Rules = append(metrics.Rules, *ruleTitled(t, logs, "Error log burst"))
				logs.Rules = slices.DeleteFunc(logs.Rules, func(r rule) bool { return r.Annotations["title"] == "Error log burst" })
				coded.groups["logs"], coded.groups["metrics"] = logs, metrics
			},
			want: `rule "Error log burst" sits in the metrics group, but its exported query reads logs`,
		},
		{
			name: "an admission probe rule that no longer fires when no line arrives fails naming the rule",
			edit: func(t *testing.T, coded *codedAnswers) {
				r := ruleTitled(t, coded.groups["logs"], "Admission probe went quiet")
				r.Expr, _, _ = strings.Cut(r.Expr, " or absent_over_time")
			},
			want: `rule "Admission probe went quiet" evaluates`,
		},
		{
			name: "a panel that names a data source by its id fails naming the panel",
			edit: func(t *testing.T, coded *codedAnswers) {
				panelTitled(t, coded.dashboard, "Pods stuck")["datasource"] = map[string]any{"type": "prometheus", "uid": "a1b2c3d4e5f6g7"}
			},
			want: `panel "Pods stuck" reads data source "a1b2c3d4e5f6g7", which is no data source variable`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			golden, coded := readExportedAnswers(t), readCodedAnswers(t)
			tc.edit(t, &coded)

			differences := answersDifferences(golden, coded)

			assert.Contains(t, strings.Join(differences, "\n"), tc.want, "differences %q", differences)
		})
	}
}

func TestTelemetryDashboards_ReadEverySourceThroughADataSourceVariable(t *testing.T) {
	names, err := fs.Glob(components.TelemetryDashboards(), "*")
	require.NoError(t, err)
	require.NotEmpty(t, names, "the kit's dashboards")

	for _, name := range names {
		assert.Regexp(t, dashboardFileName, name, "a dashboard's file name becomes part of its Grafana uid")
		assert.Empty(t, sourceDifferences(readDashboard(t, name)), "dashboard %s", name)
	}
}

func TestTelemetryDashboards_OneTableReadsTheCallsTimeRowsAndBlocksOfEachDatabaseServersQueriesOnAnyCluster(t *testing.T) {
	table := panelTitled(t, readDashboard(t, "queries.json"), "What the costliest queries cost")

	var read []string
	for _, query := range queriesOf(table, map[string]string{"${datasource}": "metrics"}) {
		cost := regexp.MustCompile(`^sum by \(mitstack_subscription_id, k8s_namespace_name, cnpg_cluster, datname, queryid, query\) \(((?:max by \(mitstack_subscription_id, k8s_namespace_name, cnpg_cluster, datname, queryid, query, role, k8s_pod_name\) \()?(?:increase|last_over_time)\([a-z_]+)\[\$__range]\)\)?\)(?: / on \(mitstack_subscription_id, k8s_namespace_name, cnpg_cluster\) group_left \(\) sum by \(mitstack_subscription_id, k8s_namespace_name, cnpg_cluster\) \((increase\([a-z_]+)\[\$__range]\)\))?$`).FindStringSubmatch(query.Text)
		require.NotNil(t, cost, "%s sums over the pods the primary's role moved between, and names no cluster and no number of queries", query.Text)
		read = append(read, strings.TrimSuffix(cost[1]+" / "+cost[2], " / "))
	}

	assert.Equal(t, "table", table["type"])
	assert.ElementsMatch(t, []string{"increase(postgres_query_blocks_total", "increase(postgres_query_calls_total", "increase(postgres_query_rows_total", "increase(postgres_query_seconds_total",
		"increase(postgres_query_seconds_total / increase(postgres_database_active_seconds_total", "increase(postgres_query_blocks_total / increase(postgres_database_blocks_total", "max by (mitstack_subscription_id, k8s_namespace_name, cnpg_cluster, datname, queryid, query, role, k8s_pod_name) (last_over_time(postgres_query_seconds_total"}, read, "a share is of the whole server's figure, and a query's first figure holds all it cost before, which no increase counts, so the table shows the whole time beside it, once for a pod that moved to another node")
}

func TestTelemetryDashboards_TheGraphsOfADatabasesTimeLeaveNoSampleOutHoweverLongTheChosenTime(t *testing.T) {
	server := "sum by (mitstack_subscription_id, k8s_namespace_name, cnpg_cluster) "
	for title, want := range map[string][]panelQuery{
		"When the costliest queries took their time":                   {{Text: "sum by (mitstack_subscription_id, k8s_namespace_name, cnpg_cluster, datname, queryid) (rate(postgres_query_seconds_total[$__rate_interval]))"}},
		"How much of each server's time the costliest queries explain": {{Text: server + "(rate(postgres_database_active_seconds_total[$__rate_interval]))"}, {Text: server + "(rate(postgres_query_seconds_total[$__rate_interval]))"}},
	} {
		graph := panelTitled(t, readDashboard(t, "queries.json"), title)

		assert.Equal(t, want, queriesOf(graph, nil), "%s: a fixed window misses every sample between two steps longer than it", title)
		assert.Equal(t, "60s", graph["interval"], "%s: the Collector scrapes a database every minute, and Grafana takes the window from this", title)
	}
}

func TestTelemetryRules_HoldOneNamedGroupPerFileUnderTheKindThatEvaluatesIt(t *testing.T) {
	named := map[string]string{}

	err := fs.WalkDir(components.TelemetryRules(), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		require.Regexp(t, ruleGroupFileName, path)
		group := readRuleGroup(t, path)
		kind, _, _ := strings.Cut(path, "/")
		assert.NotEmpty(t, group.Rules, "rule group %s", path)
		assert.NotContains(t, named, kind+"/"+group.Name, "rule group %s repeats the name of %s", path, named[kind+"/"+group.Name])
		named[kind+"/"+group.Name] = path
		return nil
	})

	require.NoError(t, err)
	assert.Contains(t, named, "metrics/mitstack-cluster", "the cluster rule group")
}

func TestTelemetryRules_AScheduledRunThatFailedFiresAnAlertNamingItsCronJobUntilALaterRunCompletes(t *testing.T) {
	group := readRuleGroup(t, "logs/scheduled-jobs.yaml")

	assert.Equal(t, "mitstack-scheduled-jobs", group.Name)
	require.Len(t, group.Rules, 1)
	failed := group.Rules[0]
	assert.Equal(t, "ScheduledRunFailed", failed.Alert)
	assert.Equal(t, "10m", failed.For, "a CronJob that runs every few minutes gets its next run before one failure alerts")
	assert.Contains(t, failed.Expr, "last_over_time(", "the newest run alone decides, so a run that completed a minute after the failure ends the alert for good")
	assert.Contains(t, failed.Expr, `reason=~"BackoffLimitExceeded|DeadlineExceeded|PodFailurePolicy|FailedIndexes|MaxFailedIndexesExceeded|Completed"`, "every reason Kubernetes fails a Job by, beside the one a Job completes by")
	assert.Contains(t, failed.Expr, "failed=`{{ if eq .reason \"Completed\" }}0{{ else }}1{{ end }}` | unwrap failed [2h]) by (mitstack_subscription_id, job_namespace, cronjob) > 0", "two hours keep an hourly job that fails every time as one alert")
	assert.Contains(t, failed.Expr, `job=~".+-(29|3[0-9])[0-9]{6}"`, "a Job named for a date, such as migrate-20261211, is no scheduled run")
	assert.Contains(t, failed.Expr, `service_name=~"unknown_service|kubernetes-events"`, "the events of a Collector that names their service and of one that does not")
	assert.Contains(t, failed.Expr, `watch!="DELETED"`, "an event Kubernetes expires is no second one")
	for _, label := range []string{"job_namespace", "cronjob", "mitstack_subscription_id"} {
		assert.Contains(t, failed.Annotations["summary"], "{{ $labels."+label+" }}", "the summary names where to look")
	}
}

// A data point carries its namespace and no workload's name, so a rule tells a workload by a namespace that holds no other of its kind.
func TestTelemetryRules_ReadTheReadyCountOfOpenBaoAndOfTheClusterCopyInNamespacesThatHoldNoOtherWorkloadOfThatKind(t *testing.T) {
	set := components.HostingServed()
	docs := telemetryDocs(t, testutil.TelemetryExport())
	for _, m := range slices.Concat(set.Served, set.Inline) {
		docs = append(docs, testutil.Documents(t, m.Bytes)...)
	}
	group := readRuleGroup(t, "metrics/cluster.yaml")

	for _, tc := range []struct{ alert, kind, workload, desired, ready string }{
		{"OpenBaoUnreachable", "StatefulSet", "openbao", "k8s_statefulset_desired_pods", "k8s_statefulset_ready_pods"},
		{"ClusterWatchIncomplete", "DaemonSet", "mitstack-telemetry-cluster", "k8s_daemonset_desired_scheduled_nodes", "k8s_daemonset_ready_nodes"},
	} {
		namespace := testutil.Field(t, testutil.Named(t, docs, tc.kind, tc.workload), "metadata", "namespace")
		var beside []any
		for _, doc := range testutil.Kind(docs, tc.kind) {
			if testutil.Field(t, doc, "metadata", "namespace") == namespace {
				beside = append(beside, testutil.Field(t, doc, "metadata", "name"))
			}
		}
		assert.Equal(t, []any{tc.workload}, beside, "each %s in %s", tc.kind, namespace)
		i := slices.IndexFunc(group.Rules, func(r rule) bool { return r.Alert == tc.alert })
		require.GreaterOrEqual(t, i, 0, "the alert %s", tc.alert)
		for _, metric := range []string{tc.desired, tc.ready} {
			assert.Contains(t, group.Rules[i].Expr, fmt.Sprintf(`%s{k8s_namespace_name="%s"}`, metric, namespace), "what %s reads", tc.alert)
		}
	}
}

func TestTelemetryRules_ABurstOfTunnelsTheEgressGuardRefusesFiresAnAlertNamingItsClusterAndReasonPastOneThreshold(t *testing.T) {
	group := readRuleGroup(t, "metrics/egress-guard.yaml")

	assert.Equal(t, "mitstack-egress-guard", group.Name)
	require.Len(t, group.Rules, 1)
	burst := group.Rules[0]
	assert.Equal(t, "EgressGuardRefusingTunnels", burst.Alert)
	assert.Regexp(t, `^sum by \(mitstack_subscription_id, [a-z_]+\) \(increase\([a-z_]+\[5m\]\)\) > [1-9][0-9]*$`, strings.TrimSpace(burst.Expr),
		"both replicas' refusals for one reason summed over five minutes, against the one threshold")
	assert.Empty(t, burst.For, "a burst fires at the evaluation that sees it")
	assert.Equal(t, "warning", burst.Labels["severity"])
	reason := regexp.MustCompile(`mitstack_subscription_id, ([a-z_]+)\)`).FindStringSubmatch(burst.Expr)
	require.Len(t, reason, 2)
	for _, label := range []string{"mitstack_subscription_id", reason[1]} {
		assert.Contains(t, burst.Annotations["summary"], "{{ $labels."+label+" }}", "the summary names the cluster and the reason")
	}
	assert.Contains(t, burst.Annotations["summary"], "egress guard")
}

// promSetAside matches what in a PromQL query names no metric: strings, matchers, ranges, groupings, keywords and ALERTS.
var promSetAside = regexp.MustCompile("\"[^\"]*\"|`[^`]*`|\\{[^}]*}|\\[[^]]*]|\\b(?:by|without|on|ignoring|group_left|group_right)\\s*\\([^)]*\\)|\\b(?:ALERTS|and|or|unless|offset|bool)\\b")
var promName = regexp.MustCompile(`\b([A-Za-z_:][A-Za-z0-9_:]*)(\s*\()?`) // a function's name comes before a bracket, a recorded one holds a colon
var promRange = regexp.MustCompile(`\[([0-9]+)([a-z]+)[]:]`)
var promUnits = map[string]time.Duration{"s": time.Second, "m": time.Minute, "h": time.Hour, "d": 24 * time.Hour}

func TestTelemetryAnswers_APanelOrRuleReadingAMetricOffTheKeepListOrARangeUnderTwoReadsFailsNamingIt(t *testing.T) {
	interval, err := time.ParseDuration(fmt.Sprint(testutil.Field(t, collectorConfig(t, telemetryDocs(t, testutil.TelemetryExport()), "cluster"), "receivers", "k8s_cluster", "collection_interval")))
	require.NoError(t, err)
	var read []string

	for _, query := range metricQueries(t) {
		for _, name := range promName.FindAllStringSubmatch(promSetAside.ReplaceAllString(query, " "), -1) {
			if name[2] == "" && !strings.Contains(name[1], ":") && !slices.Contains(read, name[1]) {
				read = append(read, name[1])
			}
		}
		for _, r := range promRange.FindAllStringSubmatch(query, -1) {
			count, _ := strconv.Atoi(r[1])
			assert.GreaterOrEqual(t, time.Duration(count)*promUnits[r[2]], 2*interval, "a range over reads %s apart misses one: %s", interval, query)
		}
	}

	assert.ElementsMatch(t, read, components.TelemetryReadMetrics, "a name read and dropped shows no data, and one kept and never read costs")
}

// metricQueries is the text of every query a kit dashboard sends its metrics source, and of every metric rule.
func metricQueries(t *testing.T) []string {
	t.Helper()
	var queries []string
	dashboards, _ := fs.Glob(components.TelemetryDashboards(), "*")
	for _, name := range dashboards {
		dashboard := readDashboard(t, name)
		for _, panel := range panelsOf(dashboard) {
			for _, query := range queriesOf(panel, dataSourceKinds(dashboard)) {
				if query.Kind == "metrics" {
					queries = append(queries, query.Text)
				}
			}
		}
	}
	groups, _ := fs.Glob(components.TelemetryRules(), "metrics/*.yaml")
	for _, path := range groups {
		for _, r := range readRuleGroup(t, path).Rules {
			queries = append(queries, r.Expr)
		}
	}
	return queries
}

func answersDifferences(golden exportedAnswers, coded codedAnswers) []string {
	return append(panelDifferences(golden, coded.dashboard), ruleDifferences(golden, coded.groups)...)
}

func panelDifferences(golden exportedAnswers, dashboard map[string]any) []string {
	differences := sourceDifferences(dashboard)
	kinds := dataSourceKinds(dashboard)
	panels := panelsOf(dashboard)
	if len(panels) != len(golden.Panels) {
		differences = append(differences, fmt.Sprintf("the dashboard holds %d panels, want %d", len(panels), len(golden.Panels)))
	}
	coded := map[string]map[string]any{}
	for _, panel := range panels {
		coded[fmt.Sprint(panel["title"])] = panel
	}
	for _, want := range golden.Panels {
		panel, found := coded[want.Title]
		delete(coded, want.Title)
		switch got := queriesOf(panel, kinds); {
		case !found:
			differences = append(differences, fmt.Sprintf("panel %q is missing", want.Title))
		case panel["type"] != want.Type:
			differences = append(differences, fmt.Sprintf("panel %q is a %v, want a %s", want.Title, panel["type"], want.Type))
		case !slices.Equal(got, want.Queries):
			differences = append(differences, fmt.Sprintf("panel %q reads %q, want %q", want.Title, got, want.Queries))
		}
	}
	for _, title := range slices.Sorted(maps.Keys(coded)) {
		differences = append(differences, fmt.Sprintf("panel %q is not in the export", title))
	}
	return differences
}

func ruleDifferences(golden exportedAnswers, groups map[string]ruleGroup) []string {
	var differences []string
	coded, kindOf := map[string]rule{}, map[string]string{}
	for _, kind := range slices.Sorted(maps.Keys(groups)) {
		group := groups[kind]
		if group.Name != answersGroup || group.Interval != golden.Rules.Interval {
			differences = append(differences, fmt.Sprintf("the %s group is %q every %s, want %q every %s", kind, group.Name, group.Interval, answersGroup, golden.Rules.Interval))
		}
		for _, r := range group.Rules {
			coded[r.Annotations["title"]], kindOf[r.Annotations["title"]] = r, kind
		}
	}
	for _, want := range golden.Rules.Rules {
		got, found := coded[want.Title]
		delete(coded, want.Title)
		switch {
		case !found:
			differences = append(differences, fmt.Sprintf("rule %q is missing", want.Title))
		case kindOf[want.Title] != want.Kind:
			differences = append(differences, fmt.Sprintf("rule %q sits in the %s group, but its exported query reads %s", want.Title, kindOf[want.Title], want.Kind))
		default:
			differences = append(differences, ruleDifference(want, got)...)
		}
	}
	for _, title := range slices.Sorted(maps.Keys(coded)) {
		differences = append(differences, fmt.Sprintf("rule %q is not in the export", title))
	}
	return differences
}

func ruleDifference(want exportedRule, got rule) []string {
	var differences []string
	if expr, wantExpr := strings.TrimSpace(got.Expr), expectedExpr(want, got.Alert); expr != wantExpr {
		differences = append(differences, fmt.Sprintf("rule %q evaluates %s, want %s", want.Title, expr, wantExpr))
	}
	if got.For != want.Pending {
		differences = append(differences, fmt.Sprintf("rule %q waits %q before it fires, want %q", want.Title, got.For, want.Pending))
	}
	if !alertName.MatchString(got.Alert) {
		differences = append(differences, fmt.Sprintf("rule %q is named %q, which is no CamelCase alert name", want.Title, got.Alert))
	}
	if len(got.Labels) != 0 || len(got.Annotations) != 2 || got.Annotations["summary"] == "" {
		differences = append(differences, fmt.Sprintf("rule %q carries labels %v and annotations %v, want a title and a summary alone", want.Title, got.Labels, got.Annotations))
	}
	return differences
}

// Grafana's no-data state Alerting becomes an absent_over_time clause, because a count over no lines returns nothing and would never fire.
func expectedExpr(want exportedRule, alert string) string {
	query := want.Query
	if want.Title == ownAlertExcluded {
		query = alertsSelector.ReplaceAllStringFunc(query, func(selector string) string {
			return fmt.Sprintf("%s, alertname!=%q", selector, alert)
		})
	}
	expr := fmt.Sprintf("(%s) %s %s", query, want.Comparison, strconv.FormatFloat(want.Value, 'f', -1, 64))
	if want.NoData == "Alerting" {
		logRange, _ := strings.CutPrefix(want.Query, "sum(count_over_time(")
		expr += " or absent_over_time(" + strings.TrimSuffix(logRange, "))") + ")"
	}
	return expr
}

func sourceDifferences(dashboard map[string]any) []string {
	kinds := dataSourceKinds(dashboard)
	var differences []string
	check := func(owner string, node any) {
		for _, uid := range dataSourceUIDs(node) {
			if _, declared := kinds[uid]; !declared {
				differences = append(differences, fmt.Sprintf("%s reads data source %q, which is no data source variable", owner, uid))
			}
		}
	}
	for _, panel := range panelsOf(dashboard) {
		check(fmt.Sprintf("panel %q", panel["title"]), panel)
	}
	for _, variable := range variablesOf(dashboard) {
		check(fmt.Sprintf("variable %q", variable["name"]), variable)
	}
	return differences
}

func dataSourceKinds(dashboard map[string]any) map[string]string {
	kinds := map[string]string{}
	for _, variable := range variablesOf(dashboard) {
		if variable["type"] == "datasource" {
			kinds[fmt.Sprintf("${%s}", variable["name"])] = kindOfSourceType[fmt.Sprint(variable["query"])]
		}
	}
	return kinds
}

func dataSourceUIDs(node any) []string {
	var uids []string
	switch node := node.(type) {
	case map[string]any:
		for key, value := range node {
			switch source := value.(type) {
			case map[string]any:
				if key == "datasource" {
					uids = append(uids, fmt.Sprint(source["uid"]))
					continue
				}
			case string:
				if key == "datasource" {
					uids = append(uids, source)
					continue
				}
			}
			uids = append(uids, dataSourceUIDs(value)...)
		}
	case []any:
		for _, value := range node {
			uids = append(uids, dataSourceUIDs(value)...)
		}
	}
	slices.Sort(uids)
	return uids
}

func queriesOf(panel map[string]any, kinds map[string]string) []panelQuery {
	var queries []panelQuery
	for _, target := range asMaps(panel["targets"]) {
		source, _ := target["datasource"].(map[string]any)
		if source == nil {
			source, _ = panel["datasource"].(map[string]any)
		}
		text, _ := target["expr"].(string)
		if text == "" {
			text, _ = target["query"].(string)
		}
		queries = append(queries, panelQuery{Kind: kinds[fmt.Sprint(source["uid"])], Text: text})
	}
	return queries
}

// panelsOf is every panel of the dashboard, a collapsed row's own panels included.
func panelsOf(dashboard map[string]any) []map[string]any {
	var panels []map[string]any
	for _, panel := range asMaps(dashboard["panels"]) {
		panels = append(append(panels, panel), asMaps(panel["panels"])...)
	}
	return panels
}

func variablesOf(dashboard map[string]any) []map[string]any {
	templating, _ := dashboard["templating"].(map[string]any)
	return asMaps(templating["list"])
}

func asMaps(list any) []map[string]any {
	entries, _ := list.([]any)
	objects := make([]map[string]any, 0, len(entries))
	for _, entry := range entries {
		if object, ok := entry.(map[string]any); ok {
			objects = append(objects, object)
		}
	}
	return objects
}

func panelTitled(t *testing.T, dashboard map[string]any, title string) map[string]any {
	t.Helper()
	for _, panel := range panelsOf(dashboard) {
		if panel["title"] == title {
			return panel
		}
	}
	require.FailNow(t, "no panel titled "+title)
	return nil
}

func ruleTitled(t *testing.T, group ruleGroup, title string) *rule {
	t.Helper()
	for i := range group.Rules {
		if group.Rules[i].Annotations["title"] == title {
			return &group.Rules[i]
		}
	}
	require.FailNow(t, "no rule titled "+title)
	return nil
}

func readExportedAnswers(t *testing.T) exportedAnswers {
	t.Helper()
	raw, err := os.ReadFile(exportedAnswersFile)
	require.NoError(t, err)
	var golden exportedAnswers
	require.NoError(t, json.Unmarshal(raw, &golden), "%s", exportedAnswersFile)
	return golden
}

func readCodedAnswers(t *testing.T) codedAnswers {
	t.Helper()
	coded := codedAnswers{dashboard: readDashboard(t, "answers.json"), groups: map[string]ruleGroup{}}
	for _, kind := range answersRuleKinds {
		coded.groups[kind] = readRuleGroup(t, kind+"/answers.yaml")
	}
	return coded
}

func readDashboard(t *testing.T, name string) map[string]any {
	t.Helper()
	raw, err := fs.ReadFile(components.TelemetryDashboards(), name)
	require.NoError(t, err)
	var dashboard map[string]any
	require.NoError(t, json.Unmarshal(raw, &dashboard), "dashboard %s", name)
	return dashboard
}

func readRuleGroup(t *testing.T, path string) ruleGroup {
	t.Helper()
	raw, err := fs.ReadFile(components.TelemetryRules(), path)
	require.NoError(t, err)
	var group ruleGroup
	require.NoError(t, yaml.Unmarshal(raw, &group), "rule group %s", path)
	return group
}
