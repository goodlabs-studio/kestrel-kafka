module github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake

go 1.26.0

require (
	github.com/twmb/franz-go v1.22.3
	github.com/twmb/franz-go/pkg/kfake v0.0.0-20261109062748-d6ea02a174bc
	github.com/twmb/franz-go/pkg/kmsg v1.15.1
	google.golang.org/grpc v1.68.1
	google.golang.org/protobuf v1.36.0
)

require (
	github.com/klauspost/compress v1.20.3 // indirect
	github.com/pierrec/lz4/v4 v4.1.33 // indirect
	golang.org/x/net v0.29.0 // indirect
	golang.org/x/sys v0.25.0 // indirect
	golang.org/x/text v0.18.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20240903143218-8af14fe29dc1 // indirect
	google.golang.org/grpc/cmd/protoc-gen-go-grpc v1.5.1 // indirect
)

// A patched copy of kfake (third_party/kfake/PATCHES.md, ADR-0018 amendment of 2026-11-24).
replace github.com/twmb/franz-go/pkg/kfake => ./third_party/kfake

tool (
	google.golang.org/grpc/cmd/protoc-gen-go-grpc
	google.golang.org/protobuf/cmd/protoc-gen-go
)
