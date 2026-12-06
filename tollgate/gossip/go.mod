module github.com/sentinel-platform/sentinel/tollgate/gossip

go 1.26

require (
	github.com/hashicorp/memberlist v0.5.3
	github.com/sentinel-platform/sentinel/tollgate/gen v0.0.0
	github.com/sentinel-platform/sentinel/tollgate/tokenbucket v0.0.0
	google.golang.org/grpc v1.71.0
	google.golang.org/protobuf v1.36.5
)

replace (
	github.com/sentinel-platform/sentinel/tollgate/gen => ../gen
	github.com/sentinel-platform/sentinel/tollgate/tokenbucket => ../tokenbucket
)
