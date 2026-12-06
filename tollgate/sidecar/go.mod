module github.com/sentinel-platform/sentinel/tollgate/sidecar

go 1.26

require (
	github.com/golang-jwt/jwt/v5 v5.2.1
	github.com/prometheus/client_golang v1.21.1
	github.com/sentinel-platform/sentinel/tollgate/gen v0.0.0
	github.com/sentinel-platform/sentinel/tollgate/gossip v0.0.0
	github.com/sentinel-platform/sentinel/tollgate/tokenbucket v0.0.0
	google.golang.org/grpc v1.71.0
	google.golang.org/protobuf v1.36.5
)

replace (
	github.com/sentinel-platform/sentinel/tollgate/gen => ../gen
	github.com/sentinel-platform/sentinel/tollgate/gossip => ../gossip
	github.com/sentinel-platform/sentinel/tollgate/tokenbucket => ../tokenbucket
)
