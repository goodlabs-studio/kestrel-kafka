// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

// Command spike-broker is spike code: a kfake cluster that an out-of-process client, such as
// the Java client test, can drive. It is NOT the KESTREL sidecar and defines no control
// protocol; it exists to show that an unmodified Java Kafka client works against kfake
// over TCP, and to give that test a handful of faults and state queries.
//
// Protocol, deliberately primitive:
//
//	stdout  "LISTEN host:port,host:port" then "READY"
//	stdin   one command per line; each gets exactly one reply line on stdout
//	          move-leader <topic> <partition> <node>   -> ok | error: ...
//	          leader <topic> <partition>               -> <node>
//	          hw <topic> <partition>                   -> <high watermark>
//	          fired                                    -> <responses withheld by the fault>
//	exit    when stdin closes, the cluster is closed and the process exits
package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/spike/transportfault"
	"github.com/twmb/franz-go/pkg/kfake"
)

func main() {
	var (
		brokers    = flag.Int("brokers", 3, "number of brokers")
		topic      = flag.String("topic", "orders", "topic to create")
		partitions = flag.Int("partitions", 2, "partitions of the topic")
		dropNth    = flag.Int("close-after-apply-on-produce", 0, "close the connection instead of acknowledging the Nth Produce to partition 0 (0 disables)")
	)
	flag.Parse()

	inj := &transportfault.Injector{}
	c, err := kfake.NewCluster(
		kfake.NumBrokers(*brokers),
		kfake.SeedTopics(int32(*partitions), *topic),
		kfake.ListenFn(inj.ListenFn()),
	)
	if err != nil {
		fmt.Fprintln(os.Stderr, "start cluster:", err)
		os.Exit(1)
	}
	defer c.Close()

	if *dropNth > 0 {
		id := c.TopicInfo(*topic).TopicID
		inj.Add(transportfault.ProduceTo(*topic, id, 0), *dropNth, transportfault.CloseInsteadOfResponse)
	}

	fmt.Println("LISTEN " + strings.Join(c.ListenAddrs(), ","))
	fmt.Println("READY")

	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		fmt.Println(handle(c, inj, strings.Fields(in.Text())))
	}
}

func handle(c *kfake.Cluster, inj *transportfault.Injector, f []string) string {
	partition := func(i int) (int32, error) {
		n, err := strconv.Atoi(f[i])
		return int32(n), err
	}
	switch {
	case len(f) == 4 && f[0] == "move-leader":
		p, err1 := partition(2)
		n, err2 := partition(3)
		if err1 != nil || err2 != nil {
			return "error: bad number"
		}
		if err := c.MoveTopicPartition(f[1], p, n); err != nil {
			return "error: " + err.Error()
		}
		return "ok"
	case len(f) == 3 && f[0] == "leader":
		p, err := partition(2)
		if err != nil {
			return "error: bad number"
		}
		return strconv.Itoa(int(c.LeaderFor(f[1], p)))
	case len(f) == 3 && f[0] == "hw":
		p, err := partition(2)
		if err != nil {
			return "error: bad number"
		}
		info := c.PartitionInfo(f[1], p)
		if info == nil {
			return "error: no such partition"
		}
		return strconv.FormatInt(info.HighWatermark, 10)
	case len(f) == 1 && f[0] == "fired":
		return strconv.Itoa(inj.Fired())
	}
	return "error: unknown command"
}
