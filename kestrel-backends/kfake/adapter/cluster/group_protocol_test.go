package cluster

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/requestmatch"
)

func groupRequest(api kmsg.Key, group string) requestmatch.Request {
	return requestmatch.Request{API: int16(api), Group: &requestmatch.GroupMember{Group: group}}
}

func TestAGroupsProtocolIsLearnedFromTheRequestsThatCarryItAndIsUnknownOtherwise(t *testing.T) {
	var p groupProtocols
	if got := p.of("none"); got != "" {
		t.Fatalf("a group nobody joined has protocol %q, want unknown", got)
	}
	for api, want := range map[kmsg.Key]string{
		kmsg.JoinGroup: "classic", kmsg.SyncGroup: "classic", kmsg.Heartbeat: "classic", kmsg.LeaveGroup: "classic",
		kmsg.ConsumerGroupHeartbeat: "consumer",
	} {
		g := "g-" + want + "-" + api.Name()
		p.note(groupRequest(api, g))
		if got := p.of(g); got != want {
			t.Fatalf("%s: protocol %q, want %q", api.Name(), got, want)
		}
	}
}

func TestRequestsThatSayNothingAboutTheProtocolLearnNothing(t *testing.T) {
	var p groupProtocols
	p.note(groupRequest(kmsg.OffsetCommit, "g")) // classic and consumer groups both commit
	p.note(groupRequest(kmsg.OffsetFetch, "g"))
	p.note(requestmatch.Request{API: int16(kmsg.JoinGroup)}) // no group identity
	if got := p.of("g"); got != "" {
		t.Fatalf("an offset commit taught the protocol %q", got)
	}
}

func TestTheLatestProtocolWinsBecauseAnEmptyGroupMayChangeIt(t *testing.T) {
	var p groupProtocols
	p.note(groupRequest(kmsg.JoinGroup, "g"))
	p.note(groupRequest(kmsg.ConsumerGroupHeartbeat, "g"))
	if got := p.of("g"); got != "consumer" {
		t.Fatalf("protocol %q, want consumer", got)
	}
}
