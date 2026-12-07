// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"runtime"
	"sort"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// A small, stable partition witness, through the backend's own unobserved Fetch.
// The first implementation refuses logs whose physical coverage cannot be proved
// within one bounded exchange (including compaction gaps; compressed batches are decoded within a size bound).
const maxLogFetchBytes = 1 << 20
const maxLogRecords = 16384

// LogRecord preserves null versus empty keys and values.
type LogRecord struct {
	Offset     int64
	Key, Value []byte
}

type LogRead struct {
	Start, End int64
	Records    []LogRecord
	Complete   bool
}

type logBoundary struct {
	id   [16]byte
	info kfake.PartitionInfo
}

func (c *Cluster) logBoundary(p Partition) (logBoundary, error) {
	var out logBoundary
	found := false
	if err := c.read(func() {
		topic := c.c.TopicInfo(p.Topic)
		info := c.c.PartitionInfo(p.Topic, p.Partition)
		if topic != nil && info != nil {
			out = logBoundary{topic.TopicID, *info}
			found = true
		}
	}); err != nil {
		return logBoundary{}, err
	}
	if !found {
		return out, fmt.Errorf("%w: %s-%d", ErrNotFound, p.Topic, p.Partition)
	}
	return out, nil
}

func (c *Cluster) ReadLog(ctx context.Context, p Partition, maxRecords int, committed bool) (LogRead, error) {
	ctx, cancel := context.WithTimeout(ctx, StateReadTimeout)
	defer cancel()
	before, err := c.logBoundary(p)
	if err != nil {
		return LogRead{}, err
	}
	start, end := before.info.LogStartOffset, before.info.HighWatermark
	if committed {
		end = before.info.LastStableOffset
	}
	if start < 0 || end < start || end-start > maxLogRecords || before.info.NumBytes > maxLogFetchBytes {
		return LogRead{}, fmt.Errorf("%w: log exceeds bounded physical scan", ErrUnavailable)
	}
	// Even an empty witness comes from a real partition, checked again below.
	out := LogRead{Start: start, End: end, Complete: true}
	{
		req := kmsg.NewPtrFetchRequest()
		req.SetVersion(12) // flexible, topic name, no incremental session
		req.ReplicaID = -1
		req.SessionEpoch = -1
		req.MaxWaitMillis = 0
		req.MinBytes = 0
		req.MaxBytes = maxLogFetchBytes
		if committed {
			req.IsolationLevel = 1
		}
		part := kmsg.NewFetchRequestTopicPartition()
		part.Partition = p.Partition
		part.FetchOffset = start
		part.CurrentLeaderEpoch = before.info.Epoch
		part.PartitionMaxBytes = maxLogFetchBytes
		topic := kmsg.NewFetchRequestTopic()
		topic.Topic = p.Topic
		topic.Partitions = []kmsg.FetchRequestTopicPartition{part}
		req.Topics = []kmsg.FetchRequestTopic{topic}
		var fetched *kmsg.FetchResponseTopicPartition
		for i := 0; i < c.tr.ownListeners(); i++ {
			response, e := c.ownRequest(ctx, i, req)
			if e != nil {
				return LogRead{}, fmt.Errorf("%w: internal Fetch: %v", ErrUnavailable, e)
			}
			r := response.(*kmsg.FetchResponse)
			if r.ErrorCode != 0 || len(r.Topics) != 1 || r.Topics[0].Topic != p.Topic || len(r.Topics[0].Partitions) != 1 {
				return LogRead{}, fmt.Errorf("%w: unexpected Fetch response", ErrUnavailable)
			}
			fp := &r.Topics[0].Partitions[0]
			if fp.Partition != p.Partition {
				return LogRead{}, fmt.Errorf("%w: wrong Fetch partition", ErrUnavailable)
			}
			if fp.ErrorCode == 0 {
				fetched = fp
				break
			}
			if fp.ErrorCode != kerr.NotLeaderForPartition.Code {
				return LogRead{}, fmt.Errorf("%w: Fetch error %d", ErrUnavailable, fp.ErrorCode)
			}
		}
		if fetched == nil || fetched.LogStartOffset != start || fetched.HighWatermark != before.info.HighWatermark || fetched.LastStableOffset != before.info.LastStableOffset {
			return LogRead{}, fmt.Errorf("%w: Fetch did not confirm captured boundaries", ErrUnavailable)
		}
		out, err = decodeLog(start, end, maxRecords, committed, fetched)
		if err != nil {
			return LogRead{}, err
		}
	}
	after, err := c.logBoundary(p)
	if err != nil {
		return LogRead{}, err
	}
	// Include incarnation, leader epoch, offsets and byte count. A stable contiguous
	// physical scan is not an atomic snapshot or a claim about future writes.
	if before != after {
		return LogRead{}, fmt.Errorf("%w: log changed during read", ErrUnavailable)
	}
	return out, nil
}

func decodeLog(start, end int64, maxRecords int, committed bool, fetch *kmsg.FetchResponseTopicPartition) (LogRead, error) {
	out := LogRead{Start: start, End: end, Complete: true}
	bad := func() (LogRead, error) {
		// The line names which structural check of the physical log refused it.
		_, _, line, _ := runtime.Caller(1)
		return LogRead{}, fmt.Errorf("%w: incomplete or unsupported physical log coverage (log.go:%d)", ErrUnavailable, line)
	}
	if len(fetch.RecordBatches) > maxLogFetchBytes || maxRecords < 1 {
		return bad()
	}
	// Each aborted transaction starts at its broker-reported first offset and
	// terminates at its actual abort control marker, not at the next data batch.
	aborted := map[int64][]int64{}
	if committed {
		for _, a := range fetch.AbortedTransactions {
			aborted[a.ProducerID] = append(aborted[a.ProducerID], a.FirstOffset)
		}
		for _, offsets := range aborted {
			sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })
		}
	}
	openData := map[int64]bool{}
	cursor := start
	remaining := maxLogFetchBytes
	raw := fetch.RecordBatches
	table := crc32.MakeTable(crc32.Castagnoli)
	for len(raw) != 0 {
		if len(raw) < 61 {
			return bad()
		}
		n := int64(binary.BigEndian.Uint32(raw[8:12])) + 12
		if n < 61 || n > int64(len(raw)) || raw[16] != 2 || crc32.Checksum(raw[21:n], table) != binary.BigEndian.Uint32(raw[17:21]) {
			return bad()
		}
		var batch kmsg.RecordBatch
		if err := batch.ReadFrom(raw[:n]); err != nil {
			return bad()
		}
		raw = raw[n:]
		codec := batch.Attributes & 7
		if codec != 0 && batch.Attributes&0x20 != 0 {
			return bad()
		}
		decoded, err := decodeLogBody(codec, batch.Records, remaining)
		if err != nil {
			return bad()
		}
		remaining -= len(decoded)
		batch.Records = decoded
		if batch.NumRecords < 1 || batch.NumRecords > maxLogRecords || int(batch.NumRecords) > len(batch.Records) || batch.LastOffsetDelta != batch.NumRecords-1 || batch.FirstOffset < 0 || batch.FirstOffset > end || int64(batch.NumRecords) > end-batch.FirstOffset {
			return bad()
		}
		records := make([]kmsg.Record, 0, batch.NumRecords)
		body := batch.Records
		for len(body) > 0 && len(records) < int(batch.NumRecords) {
			length, prefix := binary.Varint(body)
			if prefix <= 0 || length < 0 || length > int64(len(body)-prefix) {
				return bad()
			}
			size := prefix + int(length)
			var record kmsg.Record
			if err := record.ReadFrom(body[:size]); err != nil {
				return bad()
			}
			records = append(records, record)
			body = body[size:]
		}
		if len(body) != 0 || len(records) != int(batch.NumRecords) {
			return bad()
		}
		control := batch.Attributes&0x20 != 0
		txn := batch.Attributes&0x10 != 0
		for i, r := range records {
			if r.OffsetDelta != int32(i) {
				return bad()
			}
			offset := batch.FirstOffset + int64(i)
			if offset < start {
				continue
			}
			if offset != cursor || offset >= end {
				return bad()
			}
			cursor++
			queue := aborted[batch.ProducerID]
			aborting := len(queue) > 0 && queue[0] <= offset
			if control {
				if !txn || len(records) != 1 || len(r.Key) != 4 || binary.BigEndian.Uint16(r.Key[:2]) != 0 {
					return bad()
				}
				marker := binary.BigEndian.Uint16(r.Key[2:])
				// An abort marker closes a transaction that wrote nothing here as legitimately as one that did (a
				// transaction enrols the partition before its first record, and a producer whose only Produce was
				// refused still aborts): it is listed as aborted only when its data was read between its first
				// offset and this marker, and data read since the producer's last marker that is not so listed is
				// refused rather than reported as committed.
				dataSeen := openData[batch.ProducerID]
				delete(openData, batch.ProducerID)
				if marker > 1 || (committed && ((marker == 0 && !aborting && dataSeen) || (marker == 1 && aborting))) {
					return bad()
				}
				if committed && aborting {
					aborted[batch.ProducerID] = queue[1:]
				}
				continue
			}
			if txn {
				openData[batch.ProducerID] = true
			}
			if committed && txn && aborting {
				continue
			}
			if len(out.Records) >= maxRecords {
				out.Complete = false
				continue
			}
			if r.Key != nil {
				r.Key = append([]byte{}, r.Key...)
			}
			if r.Value != nil {
				r.Value = append([]byte{}, r.Value...)
			}
			out.Records = append(out.Records, LogRecord{offset, r.Key, r.Value})
		}
	}
	if cursor != end {
		return bad()
	}
	for _, remaining := range aborted {
		if len(remaining) != 0 {
			return bad()
		}
	}
	return out, nil
}
