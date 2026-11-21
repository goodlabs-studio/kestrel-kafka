package requestmatch

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// Only a lookup of exactly one group names a group a rule can select by: a transactional id, several keys, or none is
// never matched by group, because naming one of them would be a guess.
func TestAFindCoordinatorNamesAGroupOnlyWhenItAsksForExactlyOne(t *testing.T) {
	mk := func(version int16, typ int8, keys ...string) *kmsg.FindCoordinatorRequest {
		r := kmsg.NewPtrFindCoordinatorRequest()
		r.Version = version
		r.CoordinatorType = typ
		if version < 4 && len(keys) == 1 {
			r.CoordinatorKey = keys[0]
		}
		r.CoordinatorKeys = keys
		return r
	}
	cases := []struct {
		name  string
		req   *kmsg.FindCoordinatorRequest
		group string
		ok    bool
	}{
		{"v3 group", mk(3, 0, "g"), "g", true},
		{"v4 one group", mk(4, 0, "g"), "g", true},
		{"v4 two groups", mk(4, 0, "a", "b"), "", false},
		{"v4 no key", mk(4, 0), "", false},
		{"v3 transactional id", mk(3, 1, "txn"), "", false},
		{"v4 transactional id", mk(4, 1, "txn"), "", false},
	}
	for _, c := range cases {
		group, ok := groupIDOf(c.req)
		if group != c.group || ok != c.ok {
			t.Errorf("%s: got (%q, %v), want (%q, %v)", c.name, group, ok, c.group, c.ok)
		}
	}
	if !hasGroup(int16(kmsg.FindCoordinator)) || hasGroup(int16(kmsg.Metadata)) {
		t.Fatal("FindCoordinator can be selected by group and Metadata cannot")
	}
}
