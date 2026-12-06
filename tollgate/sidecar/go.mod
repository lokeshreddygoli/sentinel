module github.com/sentinel-platform/sentinel/tollgate/sidecar

go 1.26.0

require (
	github.com/golang-jwt/jwt/v5 v5.4.0
	github.com/prometheus/client_golang v1.21.1
	github.com/sentinel-platform/sentinel/tollgate/gen v0.0.0
	github.com/sentinel-platform/sentinel/tollgate/gossip v0.0.0
	github.com/sentinel-platform/sentinel/tollgate/tokenbucket v0.0.0
	google.golang.org/grpc v1.85.0
	google.golang.org/protobuf v1.36.12
)

require (
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260817212433-ac3dfec99bb1 // indirect
)

replace (
	github.com/sentinel-platform/sentinel/tollgate/gen => ../gen
	github.com/sentinel-platform/sentinel/tollgate/gossip => ../gossip
	github.com/sentinel-platform/sentinel/tollgate/tokenbucket => ../tokenbucket
)
