package control_test

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/control"
	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/internal/wire"
)

// initProducerIDExchange sends one InitProducerId v4 request of an idempotent producer (no transactional id) on c and returns
// the correlation id and error code of the response frame as they are on the wire, read without a Kafka client in between.
func initProducerIDExchange(t *testing.T, c net.Conn, corr int32) (int32, int16) {
	t.Helper()
	req := kmsg.NewPtrInitProducerIDRequest()
	req.SetVersion(4)
	req.TransactionalID = nil
	req.TransactionTimeoutMillis = 2147483647
	header := binary.BigEndian.AppendUint16(nil, uint16(req.Key()))
	header = binary.BigEndian.AppendUint16(header, uint16(req.GetVersion()))
	header = binary.BigEndian.AppendUint32(header, uint32(corr))
	header = binary.BigEndian.AppendUint16(header, 0xffff) // null client id
	header = append(header, 0)                             // tagged fields
	body := req.AppendTo(nil)
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(header)+len(body)))
	if _, err := c.Write(append(append(frame, header...), body...)); err != nil {
		t.Fatal(err)
	}
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
	var size [4]byte
	if _, err := io.ReadFull(c, size[:]); err != nil {
		t.Fatal(err)
	}
	resp := make([]byte, binary.BigEndian.Uint32(size[:]))
	if _, err := io.ReadFull(c, resp); err != nil {
		t.Fatal(err)
	}
	// Response header v1 (flexible): correlation id, tagged fields. Body v4: throttle time (int32), error code (int16).
	if len(resp) < 4+1+4+2 || resp[4] != 0 {
		t.Fatalf("unexpected InitProducerId response frame: % x", resp)
	}
	return int32(binary.BigEndian.Uint32(resp[0:4])), int16(binary.BigEndian.Uint16(resp[9:11]))
}

// An InitProducerId error is a single answer on the wire: the response of the first request carries the error and its own
// correlation id, and the connection stays usable, so the next request is answered normally (the rule fired once). What an
// unmodified client then does with an authorization error such as 53 (the Java producer re-initialises, and only fails a record that is already buffered
// when the answer is handled, #282) is the client's recovery and is shown by the contract's fixture, not by this test.
func TestAnInitProducerIdErrorIsAnsweredOnTheWireWithTheCodeOnceAndTheConnectionStaysUsable(t *testing.T) {
	h := newHarness(t, control.Options{})
	started := h.start("s1", spec(1, nil))
	h.arm("s1", &wire.FaultRule{
		RuleId: "initpid-51",
		Selector: &wire.RequestSelector{
			ApiKey: 22, OccurrenceNth: 1, OccurrenceScope: wire.OccurrenceScope_OCCURRENCE_SCOPE_CLUSTER,
		},
		Phase:  wire.RequestPhase_REQUEST_PHASE_BEFORE_APPLY,
		Action: returnError(51),
	})

	c, err := net.Dial("tcp", started.BootstrapAddresses[0])
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	if corr, code := initProducerIDExchange(t, c, 7); corr != 7 || code != 51 {
		t.Fatalf("the first InitProducerId is answered with its own correlation id and error 51, got correlation %d, error %d", corr, code)
	}
	if corr, code := initProducerIDExchange(t, c, 8); corr != 8 || code != 0 {
		t.Fatalf("the rule fired once, so the second InitProducerId is answered with no error, got correlation %d, error %d", corr, code)
	}
}
