package components

// telemetryQueryMetrics are the backend's names for what a server's costliest queries and each whole database cost,
// naming no kind of cluster and no way of running Postgres so that they fit every server.
var telemetryQueryMetrics = []string{
	"postgres_database_active_seconds_total",
	"postgres_database_blocks_total",
	"postgres_query_blocks_total",
	"postgres_query_calls_total",
	"postgres_query_rows_total",
	"postgres_query_seconds_total",
}

// cloudNativePGQueryMetrics are the same figures as CloudNativePG serves them, since its exporter starts every name with
// cnpg_ whatever the Cluster says.
func cloudNativePGQueryMetrics() []string {
	var served []string
	for _, name := range telemetryQueryMetrics {
		served = append(served, "cnpg_"+name)
	}
	return served
}
