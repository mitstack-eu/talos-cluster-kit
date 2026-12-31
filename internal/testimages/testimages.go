// Package testimages pins each image that only the kit's Docker-backed tests start, so CI copies it to GitHub too.
package testimages

const (
	// Dind is the image a job's Docker daemon runs in, which the kit's caller chooses.
	Dind = "docker.io/library/docker:29.10.0-dind@sha256:4bbc7223f81db790097c6dea42fb93e05b8fead4f0431fbe6ccaba6e8473201c"
	// DindProbe looks names up through musl, as Alpine does, which stops at a search domain a name server fails on.
	DindProbe = "docker.io/library/busybox:1.37.0-musl@sha256:ab3c17bffe320906cb217e1ef8d840a2c188a4a133b53216f6f10acb6360981d"
	// Prometheus holds the promtool that evaluates the alert rules.
	Prometheus = "docker.io/prom/prometheus:v3.17.0@sha256:a6f2ddb4d32d78318cb4b13444db5bc15121785be19b74599ae1067a9a20761c"
)

func All() []string { return []string{Dind, DindProbe, Prometheus} }
