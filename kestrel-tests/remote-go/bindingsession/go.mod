module github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/bindingsession

go 1.26.0

require (
	github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1 v0.0.0
	google.golang.org/grpc v1.68.1
)

require (
	golang.org/x/net v0.55.0 // indirect
	golang.org/x/sys v0.45.0 // indirect
	golang.org/x/text v0.37.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20240903143218-8af14fe29dc1 // indirect
	google.golang.org/protobuf v1.36.0 // indirect
)

// The generated stubs are a module of their own and are resolved from this checkout, as the conformance suite does; a consumer of the pin points the
// same requirement at the copy the pin carries.
replace github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1 => ../remotev1
