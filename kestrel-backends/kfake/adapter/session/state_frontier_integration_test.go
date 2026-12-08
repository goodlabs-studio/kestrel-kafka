// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package session

import (
	"context"
	"encoding/binary"
	"io"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/cluster"
)

// suspendedRecording holds the recording of the first response until the test releases it, so the window between a client having
// read a response and the session having recorded it is as wide as the test needs and is ended by the test, not by a clock.
type suspendedRecording struct {
	cluster.TransportObserver
	s        *Session
	entered  chan struct{}
	release  chan struct{}
	recorded chan uint64 // the sequence at which the response was recorded
	once     sync.Once
}

// resume ends the suspension. It is idempotent and is the first deferred action of the test, so a regression that fails the test
// early still lets the recording goroutine finish and the failure be reported instead of the test hanging.
func (o *suspendedRecording) resume() { o.once.Do(func() { close(o.release) }) }

func (o *suspendedRecording) ResponseWritten(requestID, connection string, code *int16, errs *cluster.ResponseErrors, bytes int, cause uint64) {
	close(o.entered) // the socket write has returned: the client can read the response now
	<-o.release
	o.TransportObserver.ResponseWritten(requestID, connection, code, errs, bytes, cause)
	o.recorded <- o.s.rec.Latest()
}

func metadataFrame() []byte {
	req := kmsg.NewPtrMetadataRequest()
	req.SetVersion(1)
	req.Topics = []kmsg.MetadataRequestTopic{}
	header := binary.BigEndian.AppendUint16(nil, uint16(req.Key()))
	header = binary.BigEndian.AppendUint16(header, uint16(req.GetVersion()))
	header = binary.BigEndian.AppendUint32(header, 1)
	header = binary.BigEndian.AppendUint16(header, 0xffff)
	body := req.AppendTo(nil)
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(header)+len(body)))
	return append(append(frame, header...), body...)
}

// The guarantee a state witness gives its readers: its frontier is not short of any response a client had been given before the
// read. Here a client has read a response whose ResponseWritten is still being recorded; a state read made then must not answer with
// a frontier before that record, and must answer with one at or after it once the recording completes.
func TestAStateReadNeverOvertakesTheRecordOfAResponseAClientHasAlreadyRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		network := new(kfake.VirtualNetwork)
		s, err := New(context.Background(), "frontier", cluster.Spec{
			Brokers:   1,
			Topics:    []cluster.Topic{{Name: "t", Partitions: 1}},
			Major:     3,
			Minor:     7,
			Endpoints: cluster.Endpoints{BasePort: 9092},
			Network:   cluster.Network{Listen: network.Listen, Dial: network.DialContext},
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)

		observer := &suspendedRecording{TransportObserver: transportObserver{s.obs}, s: s,
			entered: make(chan struct{}), release: make(chan struct{}), recorded: make(chan uint64, 1)}
		defer observer.resume() // registered before the observer is installed, so no failure path leaves a recording suspended
		s.cl.Transport().Observe(observer)

		conn, err := network.DialContext(context.Background(), "tcp", s.Addrs()[0])
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }() // ends the client's reader on every path
		// The client reads in its own goroutine: the virtual connection hands bytes over synchronously, so the broker's write returns
		// only as the client reads them.
		received := make(chan error, 1)
		go func() {
			var prefix [4]byte
			if _, err := io.ReadFull(conn, prefix[:]); err != nil {
				received <- err
				return
			}
			_, err := io.CopyN(io.Discard, conn, int64(binary.BigEndian.Uint32(prefix[:]))) // the whole response frame
			received <- err
		}()
		if _, err := conn.Write(metadataFrame()); err != nil {
			t.Fatal(err)
		}
		if err := <-received; err != nil {
			t.Fatalf("the client did not receive the response: %v", err)
		}
		<-observer.entered // the broker's write has returned and the client has the response; its record is suspended
		before := s.rec.Latest()

		type answer struct {
			read StateRead
			err  error
		}
		answered := make(chan answer, 1)
		go func() {
			read, err := s.begin(context.Background())
			answered <- answer{read, err}
		}()
		synctest.Wait() // every goroutine is blocked: the state read is waiting on the suspended recording, not on anything else
		select {
		case a := <-answered:
			t.Fatalf("the state read answered (frontier %d, error %v) while the response a client had read was not yet recorded; "+
				"the latest recorded event was %d", a.read.Frontier, a.err, before)
		default:
		}

		observer.resume()
		recordedAt := <-observer.recorded
		synctest.Wait()
		a := <-answered
		if a.err != nil {
			t.Fatalf("the state read failed after the recording completed: %v", a.err)
		}
		if a.read.Frontier < recordedAt {
			t.Fatalf("the frontier %d is short of the ResponseWritten the client had already read, recorded at %d", a.read.Frontier, recordedAt)
		}
	})
}
