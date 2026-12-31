package components

// telemetryQueryMetrics are the cost figures of a Postgres server's costliest queries as the backend stores them, with
// no name telling the kind of cluster or how Postgres runs there, so that the names fit every server.
var telemetryQueryMetrics = []string{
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
