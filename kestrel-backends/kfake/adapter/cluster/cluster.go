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
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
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
	// TLS, when set, is terminated by the transport on every accepted data-plane connection, below the
	// frame view, so frames stay observable (S7a). kfake's own TLS option is never used: it applies TLS
	// above the listener the transport wraps and would hide every frame.
	TLS *tls.Config
	// SASL, when set, makes the brokers authenticate and, with Authorisation, check ACLs (S7b).
	SASL *SASL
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

// What a mutation refuses, as the sentinels the control layer turns into typed kinds (#160). Every one means
// nothing changed.
var (
	// ErrNotFound: what the mutation names (a topic, a partition, a broker) does not exist.
	ErrNotFound = errors.New("not found")
	// ErrAlreadyExists: what the mutation would create exists (a topic, a broker id).
	ErrAlreadyExists = errors.New("already exists")
	// ErrInvalid: the cluster cannot admit the mutation as it is (the last broker, the controller).
	ErrInvalid = errors.New("invalid for this cluster")
	// ErrClosed: the cluster is closed.
	ErrClosed = errors.New("the cluster is closed")
)

// refusal classifies an error kfake returned for a topic mutation: the Kafka error codes it uses for "the
// topic exists", "there is no such topic" and "the request is not valid" become the sentinels above, and
// anything else is returned as it is (an unexplained failure).
func refusal(err error) error {
	var ke *kerr.Error
	if !errors.As(err, &ke) {
		return err
	}
	switch ke {
	case kerr.TopicAlreadyExists:
		return fmt.Errorf("%w: %v", ErrAlreadyExists, err)
	case kerr.UnknownTopicOrPartition, kerr.UnknownTopicID:
		return fmt.Errorf("%w: %v", ErrNotFound, err)
	case kerr.InvalidTopicException, kerr.InvalidPartitions, kerr.InvalidReplicationFactor,
		kerr.InvalidConfig, kerr.InvalidRequest, kerr.OffsetOutOfRange:
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	return err
}

// APIRange is the version range of one API a broker presents.
type APIRange struct {
	Key      int16
	Min, Max int16
}

// Cluster is a running kfake cluster with the request-matching engine installed.
type Cluster struct {
	c         *kfake.Cluster
	eng       *requestmatch.Engine
	tr        *Transport
	protocols *groupProtocols
	ep        Endpoints
	major     int
	minor     int

	mu sync.Mutex
	// maxMessageBytes is max.message.bytes of the topics created with one, which kfake stores and does not enforce: the executor
	// does, for an acknowledged Produce. A topic whose limit is changed by a client afterwards (IncrementalAlterConfigs) keeps
	// the limit it was created with.
	maxMessageBytes map[string]int
	nodes           map[int32]node // the brokers there are now
	controller      int32          // kfake picks it at start and never elects another
	deleg           delegation     // controller delegation (delegation.go): the switch, and the controller as the request loop reads it
	// probeTLS is how the sidecar dials its own brokers when they speak TLS. It decides no trust: the peer is the
	// listener this process opened, so verification is skipped, and the probe never carries client traffic.
	probeTLS *tls.Config
	closed   bool
}

// node is one broker: what clients are told to connect to, and where the sidecar itself reaches it.
type node struct {
	advertised string
	local      string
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
	tr.tls = spec.TLS
	tr.saslOffered = spec.SASL.mechanisms()
	opts := []kfake.Opt{kfake.NumBrokers(spec.Brokers), kfake.MaxVersions(v), kfake.SleepOutOfOrder(), kfake.ListenFn(tr.listenFn(ep.BindHost, ep.AdvertisedHost))}
	opts = append(opts, spec.SASL.kfakeOptions()...)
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
	protocols := &groupProtocols{}
	eng.Subscribe(func(r requestmatch.Request) { tr.bind(r.ID); protocols.note(r) })
	tr.SetTopicResolver(eng.TopicName)
	eng.SetRequestSizer(tr.CurrentRequestBytes)
	eng.SetConnectionProbe(tr.CurrentRequestConnection)
	eng.SetInternalProbe(tr.CurrentRequestInternal)
	cl := &Cluster{c: c, eng: eng, tr: tr, protocols: protocols, ep: ep, major: spec.Major, minor: spec.Minor, nodes: map[int32]node{}, controller: int32(spec.Brokers - 1)}
	cl.deleg.controller.Store(int32(spec.Brokers - 1))
	for _, t := range spec.Topics {
		cl.noteTopicConfig(t.Name, t.Configs) // created on kfake directly above, so the wrapper learns the limit here
	}
	if spec.TLS != nil {
		cl.probeTLS = &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12} //nolint:gosec // dials its own listener
	}
	// kfake numbers the brokers it starts with from 0, in the order of its listeners.
	advertised := c.ListenAddrs()
	for i, local := range localAddrs(advertised, ep.BindHost) {
		cl.nodes[int32(i)] = node{advertised: advertised[i], local: local}
	}
	return cl, nil
}

// localAddrs are the advertised addresses with the host replaced by one the sidecar can dial: the
// bind host, or loopback when that is a wildcard. An advertised name need not resolve from here.
func localAddrs(advertised []string, bindHost string) []string {
	host := localHost(bindHost)
	out := make([]string, len(advertised))
	for i, a := range advertised {
		_, port, _ := net.SplitHostPort(a)
		out[i] = net.JoinHostPort(host, port)
	}
	return out
}

// localHost is the host the sidecar dials for a listener bound to bindHost: that host, or the loopback
// of its own family when it is a wildcard.
func localHost(bindHost string) string {
	if bindHost == "" {
		return loopback
	}
	if ip := net.ParseIP(bindHost); ip != nil && ip.IsUnspecified() {
		// an IPv6-only listener does not answer on 127.0.0.1
		if ip.To4() == nil {
			return "::1"
		}
		return loopback
	}
	return bindHost
}

// Engine is the request-matching engine of this cluster.
func (c *Cluster) Engine() *requestmatch.Engine { return c.eng }

// Transport is the cluster's view of its connections (see transport.go).
func (c *Cluster) Transport() *Transport { return c.tr }

// Addrs are the bootstrap addresses of the brokers there are now, in the order of their ids.
func (c *Cluster) Addrs() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.nodes))
	for _, id := range c.sortedIDs() {
		out = append(out, c.nodes[id].advertised)
	}
	return out
}

// sortedIDs is the ids of the brokers there are now. The caller holds mu.
func (c *Cluster) sortedIDs() []int32 {
	ids := make([]int32, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// Controller is the broker clients are told is the controller. kfake chooses it when the cluster starts
// and never elects another, which is why that broker cannot be removed.
func (c *Cluster) Controller() int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.controller
}

// AddBroker adds a broker and returns its id: id is -1 for the next free one. kfake gives a new broker
// the highest id plus one, and moves the leader of every partition at random as it does when a broker
// leaves, so a leader is not promised to stay where it was. With a base port the broker listens on
// base port + id, as the brokers the cluster started with do.
func (c *Cluster) AddBroker(id int32) (int32, error) { return c.AddBrokerAt(id, false) }

// AddBrokerAt is AddBroker with the choice of the endpoint: with newEndpoint the broker listens on a port chosen afresh, never the one its
// id maps to under a base port, so a broker added again under an id it had before is a new endpoint (a broker re-homed).
func (c *Cluster) AddBrokerAt(id int32, newEndpoint bool) (int32, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0, ErrClosed
	}
	if _, exists := c.nodes[id]; exists {
		return 0, fmt.Errorf("%w: broker %d is already in the cluster", ErrAlreadyExists, id)
	}
	want := id
	if want < 0 {
		for _, existing := range c.sortedIDs() {
			if existing >= want {
				want = existing + 1
			}
		}
		if want < 0 {
			want = 0
		}
	}
	port := 0
	if c.ep.BasePort > 0 && !newEndpoint {
		port = c.ep.BasePort + int(want)
		if port > 65535 {
			return 0, fmt.Errorf("%w: broker %d would need port %d", ErrInvalid, want, port)
		}
	}
	added, bound, err := c.c.AddNode(want, port)
	if err != nil {
		return 0, err
	}
	p := strconv.Itoa(bound)
	c.nodes[added] = node{
		advertised: net.JoinHostPort(c.ep.AdvertisedHost, p),
		local:      net.JoinHostPort(localHost(c.ep.BindHost), p),
	}
	return added, nil
}

// ControllerMove is a change of the native controller made by a removal.
type ControllerMove struct{ From, To int32 }

// RemoveBrokerMoving ends the incarnation of a broker id: the broker leaves the cluster, its connections are closed (reason BrokerRemoved),
// and its outage, if it had one, goes with it, so the id may be added again as a broker that serves. If it was the native controller,
// the lowest surviving broker id becomes the controller (a deterministic selection, not an election: nothing else moves) and the move
// is returned for the caller to record. An unknown broker and the last one are errors.
func (c *Cluster) RemoveBrokerMoving(id int32) (*ControllerMove, error) {
	return c.removeBroker(id)
}

// RemoveBroker is RemoveBrokerMoving for a caller that does not record a controller move.
func (c *Cluster) RemoveBroker(id int32) error {
	_, err := c.removeBroker(id)
	return err
}

func (c *Cluster) removeBroker(id int32) (*ControllerMove, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	n, ok := c.nodes[id]
	switch {
	case !ok:
		return nil, fmt.Errorf("%w: broker %d is not in the cluster", ErrNotFound, id)
	case len(c.nodes) == 1:
		return nil, fmt.Errorf("%w: broker %d is the last broker of the cluster", ErrInvalid, id)
	}
	var moved *ControllerMove
	if id == c.controller {
		successor := int32(-1)
		for _, other := range c.sortedIDs() {
			if other != id {
				successor = other
				break
			}
		}
		if err := c.c.SetController(successor); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
		}
		moved = &ControllerMove{From: id, To: successor}
	}
	if err := c.c.RemoveNode(id); err != nil {
		if moved != nil {
			_ = c.c.SetController(id)
		}
		return nil, err
	}
	if moved != nil {
		c.controller = moved.To
		c.deleg.controller.Store(moved.To)
	}
	delete(c.nodes, id)
	_, port, _ := net.SplitHostPort(n.local)
	c.tr.CloseConnectionsOn(port)
	// The outage belonged to the broker that left, not to its id: a broker added again at this port serves.
	c.tr.ResetAvailability(port)
	return moved, nil
}

// SetController makes broker id the controller: natively, in kfake (third_party/kfake/PATCHES.md, patch 2), so every answer that
// names the controller and every request only the controller serves follows. An unknown broker is ErrNotFound and nothing changes.
func (c *Cluster) SetController(id int32) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	if _, ok := c.nodes[id]; !ok {
		return fmt.Errorf("%w: broker %d is not in the cluster", ErrNotFound, id)
	}
	if err := c.c.SetController(id); err != nil {
		return fmt.Errorf("%w: %v", ErrNotFound, err)
	}
	c.controller = id
	c.deleg.controller.Store(id)
	return nil
}

// PortOf is the port the listener of broker id is bound to; an unknown broker is ErrNotFound.
func (c *Cluster) PortOf(id int32) (string, error) { return c.portOf(id) }

// portOf is the port the listener of broker id is bound to.
func (c *Cluster) portOf(id int32) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return "", ErrClosed
	}
	n, ok := c.nodes[id]
	if !ok {
		return "", fmt.Errorf("%w: broker %d is not in the cluster", ErrNotFound, id)
	}
	_, port, _ := net.SplitHostPort(n.local)
	return port, nil
}

// SetBrokerAvailability makes a broker that is a member of the cluster available, unavailable or crashed. Membership,
// endpoint, logs, leadership and what Metadata advertises are untouched, which is what distinguishes it from removing the
// broker. It returns once the connections the broker had admitted are closed locally (see Transport.SetAvailability).
func (c *Cluster) SetBrokerAvailability(id int32, a Availability) error {
	port, err := c.portOf(id)
	if err != nil {
		return err
	}
	return c.tr.SetAvailability(port, a)
}

// CloseBrokerConnections closes, in order, the connections a member broker had admitted. Unlike SetBrokerAvailability it
// leaves the broker available (a connection dialled right after is served), and unlike RemoveBroker it leaves it a member.
// Membership, endpoint, logs, leadership and what Metadata advertises are untouched, and so are the connections of every
// other broker. It returns once the connections are closed locally (see Transport.CloseConnections). An unknown broker is
// ErrNotFound, never a no-op.
func (c *Cluster) CloseBrokerConnections(id int32) error {
	port, err := c.portOf(id)
	if err != nil {
		return err
	}
	return c.tr.CloseConnections(port)
}

// SetApiVersionCeiling lowers the maximum version of api that broker (every broker when nil) advertises to max, or restores the
// native maximum when max is nil. See ceiling.go.
func (c *Cluster) SetApiVersionCeiling(broker *int32, api int16, max *int16) error {
	port := ""
	if broker != nil {
		p, err := c.portOf(*broker)
		if err != nil {
			return err
		}
		port = p
	} else {
		c.mu.Lock()
		closed := c.closed
		c.mu.Unlock()
		if closed {
			return ErrClosed
		}
	}
	if max != nil && *max < 0 {
		return fmt.Errorf("%w: a version ceiling is not negative: %d", ErrInvalid, *max)
	}
	limit := int16(-1)
	if max != nil {
		limit = *max
	}
	c.tr.SetCeiling(port, api, limit)
	return nil
}

// BrokerConnectionStats is the connection accounting of a broker (see ConnStats).
func (c *Cluster) BrokerConnectionStats(id int32) (ConnStats, error) {
	port, err := c.portOf(id)
	if err != nil {
		return ConnStats{}, err
	}
	return c.tr.ConnectionStats(port), nil
}

// ConnectionStats is the accounting of each broker named, or of every broker of the cluster when none is named. A broker
// that is not in the cluster is an error, never an absent entry.
func (c *Cluster) ConnectionStats(brokers []int32) (map[int32]ConnStats, error) {
	if len(brokers) == 0 {
		c.mu.Lock()
		brokers = c.sortedIDs()
		c.mu.Unlock()
	}
	out := make(map[int32]ConnStats, len(brokers))
	for _, id := range brokers {
		stats, err := c.BrokerConnectionStats(id)
		if err != nil {
			return nil, err
		}
		out[id] = stats
	}
	return out, nil
}

// Close releases the cluster. It is idempotent.
func (c *Cluster) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	c.mu.Unlock()
	c.tr.Shutdown()
	c.c.Close()
}

// CreateTopic creates a topic while the cluster runs. kfake does this outside the request path, so it
// is neither observed nor counted by a rule; a topic that exists is an error.
func (c *Cluster) CreateTopic(name string, partitions int32, configs map[string]string) error {
	if err := refusal(c.c.CreateTopic(name, partitions, configs)); err != nil {
		return err
	}
	c.noteTopicConfig(name, configs)
	return nil
}

// noteTopicConfig remembers the maximum message size of a topic created with one.
func (c *Cluster) noteTopicConfig(name string, configs map[string]string) {
	v, ok := configs["max.message.bytes"]
	if !ok {
		return
	}
	if limit, err := strconv.Atoi(v); err == nil && limit >= 0 {
		c.mu.Lock()
		if c.maxMessageBytes == nil {
			c.maxMessageBytes = map[string]int{}
		}
		c.maxMessageBytes[name] = limit
		c.mu.Unlock()
	}
}

// DeleteTopic deletes a topic; one that does not exist is an error.
func (c *Cluster) DeleteTopic(name string) error {
	if err := refusal(c.c.DeleteTopic(name)); err != nil {
		return err
	}
	c.mu.Lock()
	delete(c.maxMessageBytes, name)
	c.mu.Unlock()
	return nil
}

// enforceSizeLimits refuses, as the broker does, the partitions of an acknowledged Produce whose records exceed the topic's
// max.message.bytes (MESSAGE_TOO_LARGE), leaving the others to be applied. A request with every partition over the limit is
// answered as a whole and not applied. It records no fault: this is the broker's own behaviour. handled is true when the request
// was answered whole. An acks=0 Produce has no response to carry the error, so it is left as kfake handles it.
func (c *Cluster) enforceSizeLimits(r *kmsg.ProduceRequest) (resp kmsg.Response, handled bool) {
	c.mu.Lock()
	if len(c.maxMessageBytes) == 0 {
		c.mu.Unlock()
		return nil, false
	}
	limits := make(map[string]int, len(c.maxMessageBytes))
	for k, v := range c.maxMessageBytes {
		limits[k] = v
	}
	c.mu.Unlock()
	if id, ok := c.tr.CurrentRequestID(); ok && c.tr.hasPartial(id) {
		return nil, false // a rule already answers part of this request: the rule decides
	}
	res := c.rewriteWhere(r, func(topic string, _ int32, size int) bool {
		limit, ok := limits[topic]
		return ok && size > limit
	})

	switch {
	case !res.OK:
		return nil, false
	case res.Whole:
		return answerWithError(r, 10), true
	}
	id, ok := c.tr.CurrentRequestID()
	if !ok {
		if obs := c.tr.observer(); obs != nil {
			obs.Defect(fmt.Errorf("transport: a Produce over a topic's maximum message size cannot be attributed to a request, so its refusal cannot be recorded"))
		}
		return nil, false
	}
	c.tr.PartialAnswer(id, res.Removed, 10, nil)
	return nil, false
}

// MoveLeader makes node the leader of the partition.
func (c *Cluster) MoveLeader(topic string, partition, node int32) error {
	// kfake refuses only a node, a topic or a partition it does not have.
	if err := c.c.MoveTopicPartition(topic, partition, node); err != nil {
		return fmt.Errorf("%w: %v", ErrNotFound, err)
	}
	return nil
}

// AdvanceLogStart moves the log start of the partition to offset, as a DeleteRecords request would, outside the
// request path (so it is neither observed nor counted by a rule). An offset below the log start or above the high
// watermark is invalid, and a partition kfake does not have is not found; neither changes anything.
func (c *Cluster) AdvanceLogStart(topic string, partition int32, offset int64) error {
	if offset < 0 {
		// kfake reads -1 as "to the high watermark"; that is a different request than the one asked.
		return fmt.Errorf("%w: a log start offset is not negative: %d", ErrInvalid, offset)
	}
	return refusal(c.c.DeleteRecords(topic, partition, offset))
}

// RehashCoordinators recomputes the coordinator of every group and transactional id at once. It is global: kfake
// has no per-key move, so there is no narrower operation here to substitute it for.
func (c *Cluster) RehashCoordinators() {
	c.c.RehashCoordinators()
}

// MoveCoordinator makes another broker the coordinator of the one group or transactional id key, natively, in kfake
// (third_party/kfake/PATCHES.md, patch 4): the coordinator every answer names and every request is served by follows, the
// coordinator of every other key and the state of the group stay where they were, and a request that reaches the old broker
// is answered NOT_COORDINATOR. to is the destination, or negative for the next broker (in id order, wrapping) after the
// current coordinator. A destination that is not a member of the cluster is ErrNotFound; one that already coordinates the key,
// or a cluster of one broker, is ErrInvalid, because nothing would move. It returns the coordinator before and after.
func (c *Cluster) MoveCoordinator(key string, to int32) (from, now int32, err error) {
	if key == "" {
		return 0, 0, fmt.Errorf("%w: a coordinator move names its group or transactional id", ErrInvalid)
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return 0, 0, ErrClosed
	}
	ids := c.sortedIDs()
	_, member := c.nodes[to]
	c.mu.Unlock()
	from = c.c.CoordinatorFor(key)
	if to < 0 {
		if len(ids) < 2 {
			return 0, 0, fmt.Errorf("%w: a cluster of one broker has no other coordinator to move %q to", ErrInvalid, key)
		}
		to = ids[0]
		for _, id := range ids {
			if id > from {
				to = id
				break
			}
		}
	} else if !member {
		return 0, 0, fmt.Errorf("%w: broker %d is not in the cluster", ErrNotFound, to)
	}
	if to == from {
		return 0, 0, fmt.Errorf("%w: broker %d already coordinates %q, so nothing would move", ErrInvalid, to, key)
	}
	if err := c.c.SetCoordinator(key, to); err != nil {
		return 0, 0, fmt.Errorf("%w: %v", ErrNotFound, err)
	}
	return from, to, nil
}

// SetFollowers names the brokers, besides its leader, that serve Fetch for the partition; none restores the leader alone.
// A partition or a broker the cluster does not have is not found, and nothing changes: kfake would ignore a partition it
// does not know, which here is an error and never a no-op.
func (c *Cluster) SetFollowers(topic string, partition int32, followers []int32) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrClosed
	}
	for _, id := range followers {
		if _, ok := c.nodes[id]; !ok {
			c.mu.Unlock()
			return fmt.Errorf("%w: broker %d is not in the cluster", ErrNotFound, id)
		}
	}
	c.mu.Unlock()
	var missing bool
	if err := c.read(func() { missing = c.c.PartitionInfo(topic, partition) == nil }); err != nil {
		return err
	}
	if missing {
		return fmt.Errorf("%w: partition %s-%d does not exist", ErrNotFound, topic, partition)
	}
	c.c.SetFollowers(topic, partition, followers)
	return nil
}

// CompactLogs compacts every compact topic once and applies retention to every topic, now, outside the request path (so it
// is neither observed nor counted by a rule). It is global: kfake has no narrower operation to substitute it for.
func (c *Cluster) CompactLogs() {
	c.c.Compact()
}

// Decision is what a rule decided to do with the request being handled.
type Decision struct {
	Kind      DecisionKind
	ErrorCode int16 // for Answer

	// Wait blocks until a held request is resolved, for Hold. It runs while the request sleeps, so it does not
	// stop kfake from serving any other request, and it must return when the cluster is closed.
	Wait func()
	// Released says, once Wait returned, whether the held request is processed (true) or discarded (false).
	Released func() bool
	// AnswerOnRelease, for a Hold, is the error code the request is answered with when it is released, in place of being processed: it
	// is decided from the request alone, so a change of the cluster while it was held does not reach it.
	AnswerOnRelease *int16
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
	// Hold delays the request until Decision.Wait returns. It is then processed when Decision.Released says so, and
	// otherwise dropped without ever being processed and its connection is closed (ADR-0015 section 3a).
	Hold
)

// Request is what the executor knows about the request it is deciding for.
type Request struct {
	// Rewrite removes the partitions a partial error selects from the request, in place, before kfake handles it (see
	// PartialSpec). It is valid only inside the executor call that received this Request.
	Rewrite func(PartialSpec) PartialResult

	// NoResponse is true for a request the broker never answers (a Produce with acks=0), so an
	// error cannot be delivered for it.
	NoResponse bool
}

// Execute registers decide as the executor for requests of api. decide is called in kfake's request
// loop right after the engine counted the request, so it can consult what rule matches the
// engine just reported; it must be quick and must not wait for another request.
func (c *Cluster) Execute(api int16, decide func(Request) Decision) {
	register := c.c.ControlKey
	if kmsg.Key(api) == kmsg.Fetch {
		// A parked Fetch is decided for again when it wakes, for the rules that asked for it (kfake patch 5).
		register = c.c.ControlKeyOnWake
	}
	register(api, func(r kmsg.Request) (kmsg.Response, error, bool) { //nolint:revive,staticcheck // kfake control signature
		c.c.KeepControl()
		if !c.c.Woken() && c.tr.CurrentRequestInternal() {
			return nil, nil, false // the backend's own request: no executor decides for it
		}
		p, isProduce := r.(*kmsg.ProduceRequest)
		d := decide(Request{NoResponse: isProduce && p.Acks == 0, Rewrite: func(spec PartialSpec) PartialResult { return c.rewritePartial(r, spec) }})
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
		case Hold:
			// Sleep the request: kfake yields to every other connection (and, with SleepOutOfOrder, to later
			// requests on this one) until Wait returns. A release lets kfake process it as if nothing had
			// happened; a discard answers with an error, which closes the connection and never processes it.
			c.c.SleepControl(d.Wait)
			if !d.Released() {
				return nil, errors.New("kestrel: a held request was discarded without being processed"), true
			}
			if d.AnswerOnRelease != nil {
				if resp := answerWithError(r, *d.AnswerOnRelease); resp != nil {
					return resp, nil, true
				}
				// A request shape the executor cannot answer for would be silently processed: close instead.
				return nil, errors.New("kestrel: no error response can be built for this held request"), true
			}
			return nil, nil, false
		}
		if p, ok := r.(*kmsg.ProduceRequest); ok && p.Acks != 0 {
			if resp, handled := c.enforceSizeLimits(p); handled {
				return resp, nil, true
			}
		}
		return nil, nil, false
	})
}

// answerWithError builds the response to r that carries code for every entity r addresses. Produce and
// OffsetCommit are supported; nil means r cannot be answered. An OffsetCommit answered this way is not
// applied: kfake never sees it, so no committed offset moves.
func answerWithError(r kmsg.Request, code int16) kmsg.Response {
	if versions, ok := r.(*kmsg.ApiVersionsRequest); ok {
		resp := versions.ResponseKind().(*kmsg.ApiVersionsResponse)
		resp.SetVersion(versions.GetVersion())
		resp.ErrorCode = code
		if code == 35 { // UNSUPPORTED_VERSION: a real broker lists ApiVersions so the client can retry at a version it knows
			key := kmsg.NewApiVersionsResponseApiKey()
			key.ApiKey, key.MinVersion, key.MaxVersion = int16(kmsg.ApiVersions), 0, 3
			resp.ApiKeys = append(resp.ApiKeys, key)
		}
		return resp
	}
	if commit, ok := r.(*kmsg.OffsetCommitRequest); ok {
		return answerOffsetCommit(commit, code)
	}
	if fetch, ok := r.(*kmsg.FetchRequest); ok {
		resp := fetch.ResponseKind().(*kmsg.FetchResponse)
		resp.SetVersion(fetch.GetVersion())
		// No session is established by an answer that carries no data: the client starts a new one.
		if code == 70 || code == 71 || code == 106 {
			// FETCH_SESSION_ID_NOT_FOUND, INVALID_FETCH_SESSION_EPOCH and FETCH_SESSION_TOPIC_ID_ERROR are about the session, so they are the answer's own
			// error and no partition carries one; before version 7 an answer has no such field and cannot say it.
			if fetch.GetVersion() < 7 {
				return nil
			}
			resp.ErrorCode = code
			return resp
		}
		for _, t := range fetch.Topics {
			rt := kmsg.NewFetchResponseTopic()
			rt.Topic = t.Topic
			rt.TopicID = t.TopicID
			for _, p := range t.Partitions {
				rp := kmsg.NewFetchResponseTopicPartition()
				rp.Partition = p.Partition
				rp.ErrorCode = code
				rp.HighWatermark = -1
				rp.LastStableOffset = -1
				rp.LogStartOffset = -1
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return resp
	}
	if resp := answerTransactionAPI(r, code); resp != nil {
		return resp
	}
	if init, ok := r.(*kmsg.InitProducerIDRequest); ok {
		resp := init.ResponseKind().(*kmsg.InitProducerIDResponse)
		resp.SetVersion(init.GetVersion())
		resp.ErrorCode = code
		resp.ProducerID = -1
		resp.ProducerEpoch = -1
		return resp
	}
	if join, ok := r.(*kmsg.JoinGroupRequest); ok {
		resp := join.ResponseKind().(*kmsg.JoinGroupResponse)
		resp.SetVersion(join.GetVersion())
		resp.ErrorCode = code
		resp.Generation = -1
		resp.MemberID = join.MemberID
		return resp
	}
	if sync, ok := r.(*kmsg.SyncGroupRequest); ok {
		resp := sync.ResponseKind().(*kmsg.SyncGroupResponse)
		resp.SetVersion(sync.GetVersion())
		resp.ErrorCode = code
		return resp
	}
	if beat, ok := r.(*kmsg.HeartbeatRequest); ok {
		resp := beat.ResponseKind().(*kmsg.HeartbeatResponse)
		resp.SetVersion(beat.GetVersion())
		resp.ErrorCode = code
		return resp
	}
	if list, ok := r.(*kmsg.ListOffsetsRequest); ok {
		return answerListOffsets(list, code)
	}
	if fetch, ok := r.(*kmsg.OffsetFetchRequest); ok {
		return answerOffsetFetch(fetch, code)
	}
	if find, ok := r.(*kmsg.FindCoordinatorRequest); ok {
		return answerFindCoordinator(find, code)
	}
	if resp := answerAdmin(r, code); resp != nil {
		return resp
	}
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

// answerAdmin answers a topic administration request (CreateTopics, DeleteTopics, CreatePartitions) with code for every
// topic it names, before anything is applied: a broker that is not the controller changes nothing. A DeleteTopics asked by
// topic id is answered by id, and nil means r is not one of the three.
func answerAdmin(r kmsg.Request, code int16) kmsg.Response {
	switch req := r.(type) {
	case *kmsg.CreateTopicsRequest:
		resp := req.ResponseKind().(*kmsg.CreateTopicsResponse)
		resp.SetVersion(req.GetVersion())
		for _, t := range req.Topics {
			rt := kmsg.NewCreateTopicsResponseTopic()
			rt.Topic = t.Topic
			rt.ErrorCode = code
			resp.Topics = append(resp.Topics, rt)
		}
		return resp
	case *kmsg.DeleteTopicsRequest:
		resp := req.ResponseKind().(*kmsg.DeleteTopicsResponse)
		resp.SetVersion(req.GetVersion())
		add := func(name *string, id [16]byte) {
			rt := kmsg.NewDeleteTopicsResponseTopic()
			rt.Topic = name
			rt.TopicID = id
			rt.ErrorCode = code
			resp.Topics = append(resp.Topics, rt)
		}
		for _, t := range req.Topics {
			add(t.Topic, t.TopicID)
		}
		for _, name := range req.TopicNames {
			name := name
			add(&name, [16]byte{})
		}
		return resp
	case *kmsg.PushTelemetryRequest:
		resp := req.ResponseKind().(*kmsg.PushTelemetryResponse)
		resp.SetVersion(req.GetVersion())
		resp.ErrorCode = code
		return resp
	case *kmsg.CreatePartitionsRequest:
		resp := req.ResponseKind().(*kmsg.CreatePartitionsResponse)
		resp.SetVersion(req.GetVersion())
		for _, t := range req.Topics {
			rt := kmsg.NewCreatePartitionsResponseTopic()
			rt.Topic = t.Topic
			rt.ErrorCode = code
			resp.Topics = append(resp.Topics, rt)
		}
		return resp
	}
	return nil
}

// answerListOffsets answers every partition of a ListOffsets with code and no offset (-1), as a broker that cannot
// answer for a partition does.
func answerListOffsets(req *kmsg.ListOffsetsRequest, code int16) kmsg.Response {
	resp := req.ResponseKind().(*kmsg.ListOffsetsResponse)
	resp.SetVersion(req.GetVersion())
	for _, t := range req.Topics {
		rt := kmsg.NewListOffsetsResponseTopic()
		rt.Topic = t.Topic
		for _, p := range t.Partitions {
			rp := kmsg.NewListOffsetsResponseTopicPartition()
			rp.Partition = p.Partition
			rp.ErrorCode = code
			rp.Timestamp = -1
			rp.Offset = -1
			rp.LeaderEpoch = -1
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return resp
}

// answerOffsetFetch answers an OffsetFetch with code and no offsets, in the shape of the request's version: one error
// for the request from version 2 to 7 (before version 2 the response has none, so the request cannot be answered with
// an error and is refused), one per group from version 8.
func answerOffsetFetch(req *kmsg.OffsetFetchRequest, code int16) kmsg.Response {
	resp := req.ResponseKind().(*kmsg.OffsetFetchResponse)
	resp.SetVersion(req.GetVersion())
	switch {
	case req.GetVersion() >= 8:
		for _, g := range req.Groups {
			rg := kmsg.NewOffsetFetchResponseGroup()
			rg.Group = g.Group
			rg.ErrorCode = code
			resp.Groups = append(resp.Groups, rg)
		}
	case req.GetVersion() >= 2:
		resp.ErrorCode = code
	default:
		return nil
	}
	return resp
}

// answerFindCoordinator answers a coordinator lookup with code and no coordinator, in the shape of the request's
// version: one error for the request before version 4, one per key from it. No broker is named (-1, no host), as
// a broker that cannot say who coordinates a key answers.
func answerFindCoordinator(req *kmsg.FindCoordinatorRequest, code int16) kmsg.Response {
	resp := req.ResponseKind().(*kmsg.FindCoordinatorResponse)
	resp.SetVersion(req.GetVersion())
	if req.GetVersion() < 4 {
		resp.ErrorCode = code
		resp.NodeID = -1
		resp.Port = -1
		return resp
	}
	for _, key := range req.CoordinatorKeys {
		c := kmsg.NewFindCoordinatorResponseCoordinator()
		c.Key = key
		c.NodeID = -1
		c.Port = -1
		c.ErrorCode = code
		resp.Coordinators = append(resp.Coordinators, c)
	}
	return resp
}

// answerOffsetCommit answers every partition of an OffsetCommit with code, in the shape of the request's version
// (a topic by name, or by id from version 10).
func answerOffsetCommit(req *kmsg.OffsetCommitRequest, code int16) kmsg.Response {
	resp := req.ResponseKind().(*kmsg.OffsetCommitResponse)
	resp.SetVersion(req.GetVersion())
	for _, t := range req.Topics {
		rt := kmsg.NewOffsetCommitResponseTopic()
		rt.Topic = t.Topic
		rt.TopicID = t.TopicID
		for _, p := range t.Partitions {
			rp := kmsg.NewOffsetCommitResponseTopicPartition()
			rp.Partition = p.Partition
			rp.ErrorCode = code
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	return resp
}

// Compatibility asks each broker of the running cluster which API versions it presents, which is
// the evidence for the effective profile (ADR-0007): what the cluster does, not what was asked.
func (c *Cluster) Compatibility(ctx context.Context) (map[int32][]APIRange, error) {
	c.mu.Lock()
	local := make(map[int32]string, len(c.nodes))
	for id, n := range c.nodes {
		local[id] = n.local
	}
	c.mu.Unlock()
	out := make(map[int32][]APIRange, len(local))
	for id, addr := range local {
		ranges, err := apiVersions(ctx, addr, c.probeTLS)
		if err != nil {
			return nil, fmt.Errorf("asking broker %d for its API versions: %w", id, err)
		}
		out[id] = ranges
	}
	return out, nil
}

// Release is the Kafka release this cluster was asked to present.
func (c *Cluster) Release() (major, minor int) { return c.major, c.minor }

// Serves reports whether the Kafka release this cluster presents has the API at all. A rule on an API the release does not have
// could never match, and an armed rule that cannot fire must not look armed.
func (c *Cluster) Serves(api int16) bool {
	v, err := versions(c.major, c.minor)
	if err != nil {
		return false
	}
	_, ok := v.LookupMaxKeyVersion(api)
	return ok
}

func apiVersions(ctx context.Context, addr string, probeTLS *tls.Config) ([]APIRange, error) {
	opts := []kgo.Opt{kgo.SeedBrokers(addr), kgo.ClientID("kestrel-compat")}
	if probeTLS != nil {
		opts = append(opts, kgo.DialTLSConfig(probeTLS))
	}
	cl, err := kgo.NewClient(opts...)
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

// answerTransactionAPI answers a transaction API request (AddPartitionsToTxn, AddOffsetsToTxn, EndTxn, TxnOffsetCommit)
// with code for everything it addresses; nil means r is not one of them. Nothing is applied: kfake never sees the request.
func answerTransactionAPI(r kmsg.Request, code int16) kmsg.Response {
	switch req := r.(type) {
	case *kmsg.EndTxnRequest:
		resp := req.ResponseKind().(*kmsg.EndTxnResponse)
		resp.SetVersion(req.GetVersion())
		resp.ErrorCode = code
		return resp
	case *kmsg.AddOffsetsToTxnRequest:
		resp := req.ResponseKind().(*kmsg.AddOffsetsToTxnResponse)
		resp.SetVersion(req.GetVersion())
		resp.ErrorCode = code
		return resp
	case *kmsg.AddPartitionsToTxnRequest:
		resp := req.ResponseKind().(*kmsg.AddPartitionsToTxnResponse)
		resp.SetVersion(req.GetVersion())
		resp.ErrorCode = code // v4+, a request only a broker makes
		for _, t := range req.Topics {
			rt := kmsg.NewAddPartitionsToTxnResponseTopic()
			rt.Topic = t.Topic
			for _, p := range t.Partitions {
				rp := kmsg.NewAddPartitionsToTxnResponseTopicPartition()
				rp.Partition = p
				rp.ErrorCode = code
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		for _, tx := range req.Transactions {
			rtx := kmsg.NewAddPartitionsToTxnResponseTransaction()
			rtx.TransactionalID = tx.TransactionalID
			for _, t := range tx.Topics {
				rt := kmsg.NewAddPartitionsToTxnResponseTransactionTopic()
				rt.Topic = t.Topic
				for _, p := range t.Partitions {
					rp := kmsg.NewAddPartitionsToTxnResponseTransactionTopicPartition()
					rp.Partition = p
					rp.ErrorCode = code
					rt.Partitions = append(rt.Partitions, rp)
				}
				rtx.Topics = append(rtx.Topics, rt)
			}
			resp.Transactions = append(resp.Transactions, rtx)
		}
		return resp
	case *kmsg.TxnOffsetCommitRequest:
		resp := req.ResponseKind().(*kmsg.TxnOffsetCommitResponse)
		resp.SetVersion(req.GetVersion())
		for _, t := range req.Topics {
			rt := kmsg.NewTxnOffsetCommitResponseTopic()
			rt.Topic = t.Topic
			for _, p := range t.Partitions {
				rp := kmsg.NewTxnOffsetCommitResponseTopicPartition()
				rp.Partition = p.Partition
				rp.ErrorCode = code
				rt.Partitions = append(rt.Partitions, rp)
			}
			resp.Topics = append(resp.Topics, rt)
		}
		return resp
	}
	return nil
}
