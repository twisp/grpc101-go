module github.com/twisp/grpc101

go 1.23.0

toolchain go1.23.1

require (
	buf.build/gen/go/twisp/api/grpc/go v1.5.1-20240710155351-22641f0adbd5.1
	buf.build/gen/go/twisp/api/protocolbuffers/go v1.35.2-20240710155351-22641f0adbd5.1
	github.com/google/uuid v1.6.0
	google.golang.org/grpc v1.68.0
	google.golang.org/protobuf v1.35.2
)

require (
	golang.org/x/net v0.38.0 // indirect
	golang.org/x/sys v0.31.0 // indirect
	golang.org/x/text v0.23.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20241118233622-e639e219e697 // indirect
)
