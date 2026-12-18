module github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession

go 1.26.0

require (
	github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1 v0.0.0
	google.golang.org/grpc v1.83.2
)

require (
	golang.org/x/net v0.58.0 // indirect
	golang.org/x/sys v0.47.0 // indirect
	golang.org/x/text v0.41.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260526163538-3dc84a4a5aaa // indirect
	google.golang.org/protobuf v1.36.11 // indirect
)

// The generated stubs are a module of their own and are resolved from this checkout, as the conformance suite does; a consumer of the pin points the
// same requirement at the copy the pin carries.
replace github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1 => ../remotev1
