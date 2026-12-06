module github.com/sentinel-platform/sentinel/tollgate/gateway

go 1.26

require (
	github.com/prometheus/client_golang v1.21.1
	github.com/sentinel-platform/sentinel/tollgate/gossip v0.0.0
	github.com/sentinel-platform/sentinel/tollgate/sidecar v0.0.0
	github.com/sentinel-platform/sentinel/tollgate/tokenbucket v0.0.0
)

replace (
	github.com/sentinel-platform/sentinel/tollgate/gen => ../gen
	github.com/sentinel-platform/sentinel/tollgate/gossip => ../gossip
	github.com/sentinel-platform/sentinel/tollgate/sidecar => ../sidecar
	github.com/sentinel-platform/sentinel/tollgate/tokenbucket => ../tokenbucket
)
