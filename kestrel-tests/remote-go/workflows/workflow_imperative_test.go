// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package workflows

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/metadata"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// W10, imperative control (design/consumer-api-consolidation.md section 14.1): a harness that drives its own system under test arms
// faults through the tracked lifecycle of the Faults service, awaits what it armed with the service's own bounded waits, cleans up by
// scope with a report that names what is left, and finishes with the evidence. It is the remote form of the Java workflow
// ImperativeClusterWorkflowTest, and it uses the generated bindings alone.

const (
	faultFeature          = "fault.v1"
	connectionFeature     = "fault.connection.v1"
	disarmScopeFeature    = "fault.disarm-scope.v1"
	imperativeRuleLost    = "lost"
	imperativeRuleRefuse  = "refuse-next"
	imperativeWaitBoundMs = 30000
)

// imperativeCluster is an opened session and the calls that are made against it with its own credential.
type imperativeCluster struct {
	t         *testing.T
	ctx       context.Context
	id        string
	instance  string
	bootstrap string
	sessions  remotev1.SessionsClient
	faults    remotev1.FaultsClient
	key       int
}

// nextKey is a fresh idempotency key: every mutation of the workflow is its own operation.
func (c *imperativeCluster) nextKey() string {
	c.key++
	return fmt.Sprintf("w10-%d", c.key)
}

func openImperativeCluster(t *testing.T) *imperativeCluster {
	t.Helper()
	s := connect(t)
	raw := make([]byte, 24)
	if _, err := rand.Read(raw); err != nil {
		t.Fatal(err)
	}
	secret := hex.EncodeToString(raw)
	digest := sha256.Sum256([]byte(secret))
	session := metadata.NewOutgoingContext(s.ctx, metadata.Pairs("authorization", "Bearer "+secret))
	sessions := remotev1.NewSessionsClient(s.conn)
	host, err := remotev1.NewHostClient(s.conn).GetCapabilities(s.ctx, &remotev1.GetCapabilitiesRequest{})
	if err != nil {
		t.Fatalf("discovering the host: %v", err)
	}
	for _, feature := range []string{faultFeature, connectionFeature, disarmScopeFeature} {
		if !slices.Contains(host.GetSupportedFeatures(), feature) {
			t.Fatalf("the host does not offer %s: %v", feature, host.GetSupportedFeatures())
		}
	}
	options := target().GetBackendOptions()
	opened, err := sessions.CreateSession(s.ctx, &remotev1.CreateSessionRequest{
		IdempotencyKey: "open", HostInstanceId: s.instance, Backend: "kfake", BackendOptions: options,
		Specification: &remotev1.ClusterSpec{Brokers: 1,
			Topics: []*remotev1.TopicSpec{{Name: "t", Partitions: 1}}, KafkaRelease: &remotev1.KafkaRelease{Major: 3, Minor: 7}},
		SessionCredentialVerifier: &remotev1.CredentialVerifier{Algorithm: "sha-256", Digest: digest[:]},
		DeclaredCapabilityIds: []string{"fault.arming", "fault.after-apply-before-response.disconnect.api-0",
			"fault.connection.refuse", "observation.events"},
	})
	if err != nil || opened.GetState() != remotev1.OperationState_SUCCEEDED || opened.GetCreateSession().GetOpened() == nil {
		t.Fatalf("the cluster did not open: %v %v", opened, err)
	}
	cluster := opened.GetCreateSession().GetOpened()
	if len(cluster.GetBootstrapServers()) == 0 {
		t.Fatal("no Kafka endpoint")
	}
	return &imperativeCluster{t: t, ctx: session, id: cluster.GetSessionId(), instance: s.instance,
		bootstrap: cluster.GetBootstrapServers()[0], sessions: sessions, faults: remotev1.NewFaultsClient(s.conn)}
}

// armLostAcknowledgment arms the first Produce to partition 0 of "t" to be applied and its acknowledgment lost.
func (c *imperativeCluster) armLostAcknowledgment() {
	c.t.Helper()
	api, topic, partition := int32(0), "t", uint32(0)
	op, err := c.faults.ArmFault(c.ctx, &remotev1.ArmFaultRequest{
		SessionId: c.id, HostInstanceId: c.instance, IdempotencyKey: c.nextKey(),
		Rule: &remotev1.FaultRuleSpec{RuleId: imperativeRuleLost, Phase: remotev1.RequestPhase_REQUEST_PHASE_AFTER_APPLY_BEFORE_RESPONSE,
			Selector: &remotev1.FaultSelector{ApiKey: &api, Topic: &topic, Partition: &partition, Occurrence: 1,
				Scope: remotev1.OccurrenceScope_OCCURRENCE_SCOPE_TOPIC_PARTITION},
			Action: &remotev1.FaultAction{Kind: &remotev1.FaultAction_DisconnectConnection{DisconnectConnection: &remotev1.DisconnectConnectionAction{}}}},
	})
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetArmFault() == nil {
		c.t.Fatalf("arming the request rule: %v %v", op, err)
	}
}

func (c *imperativeCluster) armRefusal() {
	c.t.Helper()
	op, err := c.faults.ArmConnectionRule(c.ctx, &remotev1.ArmConnectionRuleRequest{
		SessionId: c.id, HostInstanceId: c.instance, IdempotencyKey: c.nextKey(),
		RequiredFeatures: []string{connectionFeature},
		Rule: &remotev1.ConnectionRuleSpec{RuleId: imperativeRuleRefuse, Selector: &remotev1.ConnectionSelectorSpec{Count: 1},
			Action: &remotev1.ConnectionActionSpec{Kind: &remotev1.ConnectionActionSpec_Refuse{Refuse: &remotev1.RefuseConnectionAction{}}}},
	})
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetArmConnectionRule() == nil {
		c.t.Fatalf("arming the connection rule: %v %v", op, err)
	}
}

func (c *imperativeCluster) disarmAll(scope remotev1.FaultScope) *remotev1.DisarmAllFaultsResult {
	c.t.Helper()
	op, err := c.faults.DisarmAllFaults(c.ctx, &remotev1.DisarmAllFaultsRequest{
		SessionId: c.id, HostInstanceId: c.instance, IdempotencyKey: c.nextKey(), Scope: scope,
		RequiredFeatures: []string{disarmScopeFeature},
	})
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetDisarmAllFaults() == nil {
		c.t.Fatalf("disarming %v: %v %v", scope, op, err)
	}
	return op.GetDisarmAllFaults()
}

func (c *imperativeCluster) armedRequestRules() []string {
	c.t.Helper()
	l, err := c.faults.ListFaults(c.ctx, &remotev1.ListFaultsRequest{SessionId: c.id, HostInstanceId: c.instance})
	if err != nil {
		c.t.Fatalf("listing the request rules: %v", err)
	}
	return l.GetArmedRuleIds()
}

func (c *imperativeCluster) armedConnectionRules() []string {
	c.t.Helper()
	l, err := c.faults.ListConnectionRules(c.ctx, &remotev1.ListConnectionRulesRequest{SessionId: c.id, HostInstanceId: c.instance})
	if err != nil {
		c.t.Fatalf("listing the connection rules: %v", err)
	}
	return l.GetArmedRuleIds()
}

func TestWorkflowImperative_ATrackedFaultIsArmedAwaitedAndCleanedUpByScope(t *testing.T) {
	c := openImperativeCluster(t)

	// The first Produce is applied and its acknowledgment is lost; an ordinary client retries and succeeds.
	c.armLostAcknowledgment()
	client, err := kgo.NewClient(kgo.SeedBrokers(c.bootstrap), kgo.DefaultProduceTopic("t"), kgo.RecordRetries(5))
	if err != nil {
		t.Fatal(err)
	}
	produceContext, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := client.ProduceSync(produceContext, &kgo.Record{Value: []byte("order-1")}).FirstErr(); err != nil {
		t.Fatalf("producing through the cluster: %v", err)
	}
	client.Close()

	// Awaited on the rule's own recorded event, never on the clock.
	fired, err := c.faults.WaitFault(c.ctx, &remotev1.WaitFaultRequest{SessionId: c.id, HostInstanceId: c.instance, RuleId: imperativeRuleLost,
		Kind: remotev1.FaultWaitKind_FAULT_WAIT_KIND_FIRED, TimeoutMillis: imperativeWaitBoundMs})
	if err != nil || fired.GetFired().GetFaultApplied().GetRuleId() != imperativeRuleLost {
		t.Fatalf("the fault was not established: %v %v", fired, err)
	}

	// The connection rule is the other family: a refusal is the only thing it records.
	c.armRefusal()
	if err := dialRefusedConnection(func() (net.Conn, error) { return net.DialTimeout("tcp", c.bootstrap, 10*time.Second) }); err != nil {
		t.Fatalf("connecting to the cluster: %v", err)
	}
	refused, err := c.faults.WaitConnectionRule(c.ctx, &remotev1.WaitConnectionRuleRequest{SessionId: c.id, HostInstanceId: c.instance,
		RuleId: imperativeRuleRefuse, Kind: remotev1.ConnectionRuleWaitKind_CONNECTION_RULE_WAIT_KIND_REFUSED, TimeoutMillis: imperativeWaitBoundMs})
	if err != nil || refused.GetRefused().GetConnectionClosed() == nil {
		t.Fatalf("the refusal was not recorded: %v %v", refused, err)
	}
	if got := c.armedRequestRules(); !slices.Equal(got, []string{imperativeRuleLost}) {
		t.Fatalf("the request ledger: %v", got)
	}
	if got := c.armedConnectionRules(); !slices.Equal(got, []string{imperativeRuleRefuse}) {
		t.Fatalf("the connection ledger: %v", got)
	}

	// A scope covers one family; only ALL says that nothing armed through the service is left.
	requestsOnly := c.disarmAll(remotev1.FaultScope_FAULT_SCOPE_REQUEST_RULES)
	if !slices.Equal(requestsOnly.GetDisarmed(), []string{imperativeRuleLost}) || len(requestsOnly.GetResidual()) != 0 {
		t.Fatalf("the request scope: %v", requestsOnly)
	}
	if got := c.armedConnectionRules(); !slices.Equal(got, []string{imperativeRuleRefuse}) {
		t.Fatalf("a request-scope disarm left the connection rule armed: %v", got)
	}
	everything := c.disarmAll(remotev1.FaultScope_FAULT_SCOPE_ALL)
	if !slices.Equal(everything.GetDisarmed(), []string{imperativeRuleRefuse}) || len(everything.GetResidual()) != 0 {
		t.Fatalf("the scope of everything: %v", everything)
	}
	if len(c.armedRequestRules()) != 0 || len(c.armedConnectionRules()) != 0 {
		t.Fatal("nothing armed through the service is left")
	}

	finished, err := c.sessions.FinishSession(c.ctx, &remotev1.FinishSessionRequest{SessionId: c.id, HostInstanceId: c.instance, IdempotencyKey: c.nextKey()})
	if err != nil || finished.GetState() != remotev1.OperationState_SUCCEEDED || finished.GetFinishSession().GetComplete() == nil {
		t.Fatalf("a complete trace is required: %v %v", finished, err)
	}
	applications := 0
	for _, event := range finished.GetFinishSession().GetComplete().GetEvents() {
		if a := event.GetFaultApplied(); a != nil && a.GetRuleId() == imperativeRuleLost {
			applications++
		}
	}
	if applications != 1 {
		t.Fatalf("the fault was applied once and the finished trace says so, got %d", applications)
	}
}

func TestWorkflowImperative_AScopeTheCallerDidNotRequireIsRefusedNotReadAsRequestRulesOnly(t *testing.T) {
	c := openImperativeCluster(t)
	c.armRefusal()

	// A host that does not know the field would read it as request rules only and report that nothing is armed: the caller must
	// require the feature, and a call that does not is refused before any record.
	_, err := c.faults.DisarmAllFaults(c.ctx, &remotev1.DisarmAllFaultsRequest{
		SessionId: c.id, HostInstanceId: c.instance, IdempotencyKey: c.nextKey(), Scope: remotev1.FaultScope_FAULT_SCOPE_ALL})
	if err == nil {
		t.Fatal("a scope that was not required must be refused")
	}
	if got := c.armedConnectionRules(); !slices.Equal(got, []string{imperativeRuleRefuse}) {
		t.Fatalf("a refusal changes nothing: %v", got)
	}
}
