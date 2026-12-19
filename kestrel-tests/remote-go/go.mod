module github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go

go 1.26.0

require (
	github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession v0.0.0
	github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1 v0.0.0
	github.com/twmb/franz-go v1.22.3
	github.com/twmb/franz-go/pkg/kmsg v1.15.1
	google.golang.org/grpc v1.68.1
	google.golang.org/protobuf v1.36.0
)

require (
	github.com/klauspost/compress v1.20.3 // indirect
	github.com/pierrec/lz4/v4 v4.1.33 // indirect
	golang.org/x/net v0.55.0 // indirect
	golang.org/x/sys v0.45.0 // indirect
	golang.org/x/text v0.37.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20240903143218-8af14fe29dc1 // indirect
	google.golang.org/grpc/cmd/protoc-gen-go-grpc v1.5.1 // indirect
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
