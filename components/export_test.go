package components

// TrustedProxySender is the one host a Traefik render's entry points believe a PROXY header from.
var TrustedProxySender = trustedProxySender

// HarborChart is Harbor's chart as the render writes it.
var HarborChart = string(harborChart)

// HarborOnDisk is chart with the registry storing its layers on its claim.
var HarborOnDisk = harborOnDisk

// HarborScanner is chart with its scanner reading its settings from its environment, and the hosts it downloads from.
var HarborScanner = harborScanner

// TelemetryKeptMetrics are the names under which the Collector sends the cluster's own metrics, and TelemetryReadMetrics
// the kept names a kit dashboard or metric rule reads.
var TelemetryKeptMetrics, TelemetryReadMetrics = telemetryKeptMetrics, telemetryReadMetrics

// SplitDocuments is manifest split into its YAML documents.
var SplitDocuments = splitDocuments

// DeclaresDeployment reports whether doc is a Deployment.
var DeclaresDeployment = declaresDeployment

// ManifestImageSlots is how many manifests the image scan currently remembers.
func ManifestImageSlots() int {
	n := 0
	manifestImages.Range(func(_, _ any) bool { n++; return true })
	return n
}
