package main

import "testing"

// The control plane has no authentication or TLS. A session may bind its brokers to any interface
// (cluster.endpoints), but that is the data plane: it never moves the control listener, and the
// control listener refuses anything that is not loopback.
func TestTheControlPlaneAcceptsOnlyLoopbackWhateverASessionBinds(t *testing.T) {
	for addr, ok := range map[string]bool{
		"127.0.0.1:0":    true,
		"127.0.0.1:5000": true,
		"[::1]:5000":     true,
		"localhost:5000": true,
		"0.0.0.0:5000":   false,
		":5000":          false,
		"[::]:5000":      false,
		"10.0.0.7:5000":  false,
		"example.org:80": false,
		"no-port":        false,
	} {
		if err := requireLoopback(addr); (err == nil) != ok {
			t.Errorf("requireLoopback(%q) = %v, want accepted=%v", addr, err, ok)
		}
	}
}
