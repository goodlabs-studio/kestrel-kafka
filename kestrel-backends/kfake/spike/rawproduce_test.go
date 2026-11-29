// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package spike

import (
	"encoding/binary"
	"hash/crc32"
	"io"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// A raw Kafka client for the hold experiments. A hold is about what happens to a connection, so the
// tests need to decide exactly when bytes are sent, when the connection is closed and how, which a real
// client library does not allow. The requests are real Produce requests: they are applied to the log.

// batchOf is a v2 record batch holding one record with the value.
func batchOf(value string) []byte {
	var rec []byte
	rec = append(rec, 0)               // attributes
	rec = binary.AppendVarint(rec, 0)  // timestamp delta
	rec = binary.AppendVarint(rec, 0)  // offset delta
	rec = binary.AppendVarint(rec, -1) // null key
	rec = binary.AppendVarint(rec, int64(len(value)))
	rec = append(rec, value...)
	rec = binary.AppendVarint(rec, 0) // no headers
	record := binary.AppendVarint(nil, int64(len(rec)))
	record = append(record, rec...)

	now := uint64(time.Now().UnixMilli())
	var covered []byte
	covered = binary.BigEndian.AppendUint16(covered, 0)          // attributes
	covered = binary.BigEndian.AppendUint32(covered, 0)          // last offset delta
	covered = binary.BigEndian.AppendUint64(covered, now)        // first timestamp
	covered = binary.BigEndian.AppendUint64(covered, now)        // max timestamp
	covered = binary.BigEndian.AppendUint64(covered, ^uint64(0)) // producer id -1
	covered = binary.BigEndian.AppendUint16(covered, 0xffff)     // producer epoch -1
	covered = binary.BigEndian.AppendUint32(covered, 0xffffffff) // base sequence -1
	covered = binary.BigEndian.AppendUint32(covered, 1)          // record count
	covered = append(covered, record...)

	var b []byte
	b = binary.BigEndian.AppendUint64(b, 0)                          // base offset
	b = binary.BigEndian.AppendUint32(b, uint32(4+1+4+len(covered))) // length after this field
	b = binary.BigEndian.AppendUint32(b, 0xffffffff)                 // leader epoch -1
	b = append(b, 2)                                                 // magic
	b = binary.BigEndian.AppendUint32(b, crc32.Checksum(covered, crc32.MakeTable(crc32.Castagnoli)))
	return append(b, covered...)
}

func produceRequestOf(partition int32, value string, acks int16) *kmsg.ProduceRequest {
	req := kmsg.NewPtrProduceRequest()
	req.SetVersion(7) // names topics, so nothing needs the topic id
	req.Acks = acks
	req.TimeoutMillis = 5000
	tp := kmsg.NewProduceRequestTopic()
	tp.Topic = topic
	part := kmsg.NewProduceRequestTopicPartition()
	part.Partition = partition
	part.Records = batchOf(value)
	tp.Partitions = append(tp.Partitions, part)
	req.Topics = append(req.Topics, tp)
	return req
}

func frameOf(corr int32, req kmsg.Request) []byte {
	header := binary.BigEndian.AppendUint16(nil, uint16(req.Key()))
	header = binary.BigEndian.AppendUint16(header, uint16(req.GetVersion()))
	header = binary.BigEndian.AppendUint32(header, uint32(corr))
	header = binary.BigEndian.AppendUint16(header, 0xffff) // null client id
	body := req.AppendTo(nil)
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(header)+len(body)))
	return append(append(frame, header...), body...)
}

func produceFrameOf(corr int32, partition int32, value string) []byte {
	return frameOf(corr, produceRequestOf(partition, value, 1))
}

// rawClient is one TCP connection to a broker.
type rawClient struct {
	t    *testing.T
	conn *net.TCPConn
}

func dialRaw(t *testing.T, addr string) *rawClient {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, settle)
	if err != nil {
		t.Fatal(err)
	}
	rc := &rawClient{t: t, conn: c.(*net.TCPConn)}
	t.Cleanup(func() { _ = rc.conn.Close() })
	return rc
}

func (r *rawClient) send(frames ...[]byte) {
	r.t.Helper()
	for _, f := range frames {
		if _, err := r.conn.Write(f); err != nil {
			r.t.Fatalf("send: %v", err)
		}
	}
}

func (r *rawClient) localPort() int { return r.conn.LocalAddr().(*net.TCPAddr).Port }

// readResponse reads one response frame and returns its correlation id, or an error when the connection
// ended or nothing came within the limit.
func (r *rawClient) readResponse(limit time.Duration) (int32, error) {
	_ = r.conn.SetReadDeadline(time.Now().Add(limit))
	head := make([]byte, 8)
	if _, err := io.ReadFull(r.conn, head); err != nil {
		return 0, err
	}
	rest := make([]byte, binary.BigEndian.Uint32(head[:4])-4)
	if _, err := io.ReadFull(r.conn, rest); err != nil {
		return 0, err
	}
	return int32(binary.BigEndian.Uint32(head[4:8])), nil
}

// closeGracefully ends the connection with a FIN.
func (r *rawClient) closeGracefully() { _ = r.conn.Close() }

// reset ends the connection with a RST, as a crashed or killed client's operating system does.
func (r *rawClient) reset() {
	_ = r.conn.SetLinger(0)
	_ = r.conn.Close()
}

// connFrom returns the wrapper's view of the broker-side end of the client's connection.
func connFrom(t *testing.T, n *holdNet, r *rawClient) *hconn {
	t.Helper()
	var hc *hconn
	if !waitFor(settle, func() bool { hc = n.connByRemotePort(r.localPort()); return hc != nil }) {
		t.Fatalf("the wrapper never saw the connection from port %d", r.localPort())
	}
	return hc
}

// logOf is the values stored in a partition, read by an independent client.
func logOf(t *testing.T, c *kfake.Cluster, partition int32) []string {
	t.Helper()
	return stored(t, c, partition)
}

func firstBroker(c *kfake.Cluster) string { return c.ListenAddrs()[0] }
