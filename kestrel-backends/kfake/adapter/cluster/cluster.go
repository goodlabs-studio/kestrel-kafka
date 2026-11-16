// Package cluster runs one kfake cluster for one session and is, with requestmatch, the only
// code that touches kfake and franz-go. Everything above it speaks KESTREL's vocabulary.
//
// A cluster is created for a Kafka target (kfake advertises and accepts the API versions of that
// release), seeded with the requested topics, and gets the request-matching engine before any
// traffic. The decisions a rule makes are executed by a control registered after the engine's, so
// a request is always observed and counted first, then acted on, in kfake's one request loop.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-backends/kfake/adapter/requestmatch"
)

// Topic is a topic to create.
type Topic struct {
	Name       string
	Partitions int32
	Configs    map[string]string
}

// AutoCreate says whether a request for an unknown topic creates it, with how many partitions.
type AutoCreate struct {
	Enabled    bool
	Partitions int32
}

// Endpoints say where the brokers listen and what they tell clients to connect to. Both default to
// loopback with ports the operating system picks. A BasePort pins broker i to BasePort+i, so the node id to
// address mapping does not depend on which listener the system happened to create first.
type Endpoints struct {
	BindHost       string
	AdvertisedHost string
	BasePort       int
}

// Spec is what a session asks of its cluster.
type Spec struct {
	Brokers    int
	Topics     []Topic
	Major      int
	Minor      int
	Settings   map[string]string
	Endpoints  Endpoints
	AutoCreate AutoCreate
}

const loopback = "127.0.0.1"

// Validate reports why the endpoints cannot be used for a cluster of this many brokers, without starting one.
func (e Endpoints) Validate(brokers int) error {
	_, err := e.resolved(brokers)
	return err
}

// resolved fills in the defaults and rejects what cannot work.
func (e Endpoints) resolved(brokers int) (Endpoints, error) {
	if e.BindHost == "" {
		e.BindHost = loopback
	}
	if net.ParseIP(e.BindHost) == nil {
		return e, fmt.Errorf("bind host %q is not an IP address", e.BindHost)
	}
	if e.AdvertisedHost == "" {
		e.AdvertisedHost = e.BindHost
	}
	if strings.ContainsAny(e.AdvertisedHost, " /:[]") {
		return e, fmt.Errorf("advertised host %q is not a host name or an IPv4 address", e.AdvertisedHost)
	}
	if e.BasePort < 0 || e.BasePort+brokers-1 > 65535 {
		return e, fmt.Errorf("ports %d..%d are not valid", e.BasePort, e.BasePort+brokers-1)
	}
	return e, nil
}

// ErrUnsupportedRelease is returned for a Kafka release kfake cannot present.
var ErrUnsupportedRelease = errors.New("kfake cannot present this Kafka release")

// APIRange is the version range of one API a broker presents.
type APIRange struct {
	Key      int16
	Min, Max int16
}

// Cluster is a running kfake cluster with the request-matching engine installed.
type Cluster struct {
	c      *kfake.Cluster
	eng    *requestmatch.Engine
	tr     *Transport
	addrs  []string // what clients are told: the advertised endpoints
	local  []string // where the sidecar itself reaches the brokers, whatever it advertises
	major  int
	minor  int
	closed bool
}

func versions(major, minor int) (*kversion.Versions, error) {
	v := kversion.FromString(fmt.Sprintf("v%d.%d", major, minor))
	if v == nil {
		return nil, fmt.Errorf("%w: %d.%d", ErrUnsupportedRelease, major, minor)
	}
	return v, nil
}

// Start provisions the cluster. It returns only when the brokers are listening.
func Start(spec Spec) (*Cluster, error) {
	if spec.Brokers < 1 {
		return nil, fmt.Errorf("a cluster needs at least one broker, not %d", spec.Brokers)
	}
	v, err := versions(spec.Major, spec.Minor)
	if err != nil {
		return nil, err
	}
	ep, err := spec.Endpoints.resolved(spec.Brokers)
	if err != nil {
		return nil, err
	}
	tr := newTransport()
	opts := []kfake.Opt{kfake.NumBrokers(spec.Brokers), kfake.MaxVersions(v), kfake.SleepOutOfOrder(), kfake.ListenFn(tr.listenFn(ep.BindHost, ep.AdvertisedHost))}
	if ep.BasePort > 0 {
		ports := make([]int, spec.Brokers)
		for i := range ports {
			ports[i] = ep.BasePort + i
		}
		opts = append(opts, kfake.Ports(ports...))
	}
	for _, t := range spec.Topics {
		if len(t.Configs) == 0 {
			opts = append(opts, kfake.SeedTopics(t.Partitions, t.Name))
		}
	}
	if spec.AutoCreate.Enabled {
		opts = append(opts, kfake.AllowAutoTopicCreation(), kfake.DefaultNumPartitions(int(spec.AutoCreate.Partitions)))
	}
	if len(spec.Settings) > 0 {
		opts = append(opts, kfake.BrokerConfigs(spec.Settings))
	}
	c, err := kfake.NewCluster(opts...)
	if err != nil {
		return nil, fmt.Errorf("starting kfake: %w", err)
	}
	// A topic with configurations is created through the cluster, which kfake does outside the request
	// path, so nothing is observed or counted for it.
	for _, t := range spec.Topics {
		if len(t.Configs) > 0 {
			if err := c.CreateTopic(t.Name, t.Partitions, t.Configs); err != nil {
				c.Close()
				return nil, fmt.Errorf("creating topic %q: %w", t.Name, err)
			}
		}
	}
	tr.install(c)
	eng := requestmatch.Install(c)
	eng.Subscribe(func(r requestmatch.Request) { tr.bind(r.ID) })
	tr.SetTopicResolver(eng.TopicName)
	eng.SetRequestSizer(tr.CurrentRequestBytes)
	eng.SetAttributionProbe(tr.CurrentRequestAmbiguous)
	return &Cluster{c: c, eng: eng, tr: tr, addrs: c.ListenAddrs(), local: localAddrs(c.ListenAddrs(), ep.BindHost), major: spec.Major, minor: spec.Minor}, nil
}

// localAddrs are the advertised addresses with the host replaced by one the sidecar can dial: the
// bind host, or loopback when that is a wildcard. An advertised name need not resolve from here.
func localAddrs(advertised []string, bindHost string) []string {
	host := bindHost
	if ip := net.ParseIP(bindHost); host == "" {
		host = loopback
	} else if ip != nil && ip.IsUnspecified() {
		// a wildcard is reached through the loopback of its own family: an IPv6-only listener
		// does not answer on 127.0.0.1
		host = loopback
		if ip.To4() == nil {
			host = "::1"
		}
	}
	out := make([]string, len(advertised))
	for i, a := range advertised {
		_, port, _ := net.SplitHostPort(a)
		out[i] = net.JoinHostPort(host, port)
	}
	return out
}

// Engine is the request-matching engine of this cluster.
func (c *Cluster) Engine() *requestmatch.Engine { return c.eng }

// Transport is the cluster's view of its connections (see transport.go).
func (c *Cluster) Transport() *Transport { return c.tr }

// Addrs are the bootstrap addresses of the brokers.
func (c *Cluster) Addrs() []string { return append([]string(nil), c.addrs...) }

// Close releases the cluster. It is idempotent.
func (c *Cluster) Close() {
	if c.closed {
		return
	}
	c.closed = true
	c.tr.Shutdown()
	c.c.Close()
}

// CreateTopic creates a topic while the cluster runs. kfake does this outside the request path, so it
// is neither observed nor counted by a rule; a topic that exists is an error.
func (c *Cluster) CreateTopic(name string, partitions int32, configs map[string]string) error {
	return c.c.CreateTopic(name, partitions, configs)
}

// DeleteTopic deletes a topic; one that does not exist is an error.
func (c *Cluster) DeleteTopic(name string) error {
	return c.c.DeleteTopic(name)
}

// MoveLeader makes node the leader of the partition.
func (c *Cluster) MoveLeader(topic string, partition, node int32) error {
	return c.c.MoveTopicPartition(topic, partition, node)
}

// Decision is what a rule decided to do with the request being handled.
type Decision struct {
	Kind      DecisionKind
	ErrorCode int16 // for Answer
}

// DecisionKind says what happens to a request before it is applied.
type DecisionKind int

const (
	// Proceed lets the request be processed normally.
	Proceed DecisionKind = iota
	// Answer replies with ErrorCode and does not apply the request.
	Answer
	// Disconnect closes the connection and does not apply the request.
	Disconnect
)

// Request is what the executor knows about the request it is deciding for.
type Request struct {
	// NoResponse is true for a request the broker never answers (a Produce with acks=0), so an
	// error cannot be delivered for it.
	NoResponse bool
}

// Execute registers decide as the executor for requests of api. decide is called in kfake's request
// loop right after the engine counted the request, so it can consult what rule matches the
// engine just reported; it must be quick and must not wait for another request.
func (c *Cluster) Execute(api int16, decide func(Request) Decision) {
	c.c.ControlKey(api, func(r kmsg.Request) (kmsg.Response, error, bool) { //nolint:revive,staticcheck // kfake control signature
		c.c.KeepControl()
		p, isProduce := r.(*kmsg.ProduceRequest)
		d := decide(Request{NoResponse: isProduce && p.Acks == 0})
		switch d.Kind {
		case Answer:
			if p, ok := r.(*kmsg.ProduceRequest); ok && p.Acks == 0 {
				// An acks=0 Produce has no response, so an error cannot be delivered and an unsolicited
				// frame would desynchronise the client. The request is not applied; the connection is closed.
				return nil, errors.New("kestrel: a Produce with acks=0 cannot be answered with an error"), true
			}
			if resp := answerWithError(r, d.ErrorCode); resp != nil {
				return resp, nil, true
			}
			// A request shape the executor cannot answer for would be silently applied: close
			// instead, so it is never applied while looking as if the fault did not happen.
			return nil, errors.New("kestrel: no error response can be built for this request"), true
		case Disconnect:
			return nil, errors.New("kestrel: connection closed by a fault rule"), true
		}
		return nil, nil, false
	})
}

// answerWithError builds the response to r that carries code for every entity r addresses. Only
// Produce is supported; nil means r cannot be answered.
func answerWithError(r kmsg.Request, code int16) kmsg.Response {
	req, ok := r.(*kmsg.ProduceRequest)
	if !ok {
		return nil
	}
	resp := req.ResponseKind().(*kmsg.ProduceResponse)
	resp.SetVersion(req.GetVersion())
	for _, t := range req.Topics {
		rt := kmsg.NewProduceResponseTopic()
		rt.Topic = t.Topic
		rt.TopicID = t.TopicID
		for _, p := range t.Partitions {
			rp := kmsg.NewProduceResponseTopicPartition()
			rp.Partition = p.Partition
			rp.ErrorCode = code
			rp.BaseOffset = -1
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return resp
}

// Compatibility asks each broker of the running cluster which API versions it presents, which is
// the evidence for the effective profile (ADR-0007): what the cluster does, not what was asked.
func (c *Cluster) Compatibility(ctx context.Context) (map[int32][]APIRange, error) {
	out := make(map[int32][]APIRange, len(c.local))
	for id, addr := range c.local {
		ranges, err := apiVersions(ctx, addr)
		if err != nil {
			return nil, fmt.Errorf("asking broker %d for its API versions: %w", id, err)
		}
		out[int32(id)] = ranges
	}
	return out, nil
}

// Release is the Kafka release this cluster was asked to present.
func (c *Cluster) Release() (major, minor int) { return c.major, c.minor }

func apiVersions(ctx context.Context, addr string) ([]APIRange, error) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.ClientID("kestrel-compat"))
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req := kmsg.NewPtrApiVersionsRequest()
	req.ClientSoftwareName = "kestrel"
	req.ClientSoftwareVersion = "1"
	resp, err := cl.Request(ctx, req)
	if err != nil {
		return nil, err
	}
	r := resp.(*kmsg.ApiVersionsResponse)
	if r.ErrorCode != 0 {
		return nil, fmt.Errorf("broker answered ApiVersions with error %d", r.ErrorCode)
	}
	ranges := make([]APIRange, 0, len(r.ApiKeys))
	for _, k := range r.ApiKeys {
		ranges = append(ranges, APIRange{Key: k.ApiKey, Min: k.MinVersion, Max: k.MaxVersion})
	}
	sort.Slice(ranges, func(i, j int) bool { return ranges[i].Key < ranges[j].Key })
	return ranges, nil
}

// Promise is what a throwaway cluster for the same target presents, which is what a session on
// that target will present. It provisions nothing that outlives the call.
func Promise(ctx context.Context, spec Spec) (map[int32][]APIRange, error) {
	probe := spec
	probe.Topics = nil
	probe.Settings = nil
	probe.Endpoints = Endpoints{} // a probe never claims a port of the session it stands for
	c, err := Start(probe)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	return c.Compatibility(ctx)
}
