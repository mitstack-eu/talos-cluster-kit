package components

import (
	"embed"
	"io/fs"
)

//go:embed telemetry/dashboards telemetry/rules
var telemetryViews embed.FS

// TelemetryDashboards holds the Grafana dashboards for every Talos cluster, one JSON file each at its root.
func TelemetryDashboards() fs.FS {
	return subtree("telemetry/dashboards")
}

// TelemetryRules holds the alert rule groups for every Talos cluster, under metrics/ or logs/ by the ruler that evaluates them.
func TelemetryRules() fs.FS {
	return subtree("telemetry/rules")
}

func subtree(dir string) fs.FS {
	sub, err := fs.Sub(telemetryViews, dir)
	if err != nil {
		panic(err)
	}
	return sub
}
