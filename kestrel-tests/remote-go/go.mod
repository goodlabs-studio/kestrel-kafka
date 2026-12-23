module github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go

go 1.26.0

require (
	github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession v0.0.0
	github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1 v0.0.0
	github.com/twmb/franz-go v1.22.4
	github.com/twmb/franz-go/pkg/kmsg v1.15.2
	google.golang.org/grpc v1.86.0
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/klauspost/compress v1.20.5 // indirect
	github.com/pierrec/lz4/v4 v4.1.34 // indirect
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sys v0.48.0 // indirect
	golang.org/x/text v0.42.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260921155816-b14227669459 // indirect
	google.golang.org/grpc/cmd/protoc-gen-go-grpc v1.6.2 // indirect
)

tool (
	google.golang.org/grpc/cmd/protoc-gen-go-grpc
	google.golang.org/protobuf/cmd/protoc-gen-go
)

// The generated stubs are a module of their own so a consumer can depend on them without the conformance suite. Until one is
// published (nothing is, #122) the suite resolves it from this checkout.
replace github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1 => ./remotev1

// The reusable binding session machinery (consumer binding sessions, journal, reconnection and cleanup), also a module of its own, resolved from this checkout.
replace github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession => ./bindingsession
