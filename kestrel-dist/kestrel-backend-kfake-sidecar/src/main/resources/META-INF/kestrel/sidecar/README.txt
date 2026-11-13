KESTREL kfake sidecar

This jar only identifies the artifact. The executable of each platform is in the jar with the
classifier of that platform (linux-amd64, linux-arm64, darwin-arm64, darwin-amd64, windows-amd64),
under META-INF/kestrel/sidecar/<platform>/. It is launched and verified by kestrel-backend-kfake.
See docs/adr/0008-consumer-api-distribution-release.md.
