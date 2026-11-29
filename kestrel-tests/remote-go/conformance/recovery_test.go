// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package conformance

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

// The rows of the recovery credential (C132 to C134, #205): a read-only credential, registered when the session is
// created, that reads the retained terminal close or finish operation of its session and nothing else. A real host and the
// real kfake sidecar; the Java suite implements the same ids.

func recoverableRequest(key, sessionSecret, recoverySecret string) *remotev1.CreateSessionRequest {
	request := createRequest(key, sessionSecret)
	request.RecoveryVerifier = verifierOf(recoverySecret)
	return request
}

func (f *fixture) createRecoverable(t *testing.T, key, recoverySecret string) string {
	t.Helper()
	op, err := f.clients.sessions.CreateSession(f.h.principal(), recoverableRequest(key, f.sess, recoverySecret))
	if err != nil || op.GetState() != remotev1.OperationState_SUCCEEDED || op.GetCreateSession().GetOpened() == nil {
		t.Fatalf("creating a recoverable session: %v %v", op, err)
	}
	return op.GetCreateSession().GetOpened().GetSessionId()
}

func (f *fixture) readAs(secret, id, key string) (*remotev1.Operation, error) {
	return f.clients.ops.Get(as(secret), &remotev1.GetOperationRequest{
		Scope: &remotev1.GetOperationRequest_SessionId{SessionId: id}, IdempotencyKey: key})
}

func TestC132_aRecoveryCredentialReadsTheRetainedTerminalCloseOrFinishOperationOfItsSessionAndNothingBeforeTheSessionEnded(t *testing.T) {
	f := newFixture(t)
	recovery := secret()
	closed := f.createRecoverable(t, "k1", recovery)
	finished := f.createRecoverable(t, "k2", recovery)
	_, err := f.readAs(recovery, closed, "c1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)

	closeAck := f.closeSession(t, closed, "c1")
	finishAck := f.finish(t, finished, "f1")

	got, err := f.readAs(recovery, closed, "c1")
	if err != nil || !proto.Equal(got, closeAck) {
		t.Fatalf("the credential alone reconciles a lost close acknowledgment: %v %v", got, err)
	}
	got, err = f.readAs(recovery, finished, "f1")
	if err != nil || !proto.Equal(got, finishAck) || got.GetFinishSession() == nil {
		t.Fatalf("and a lost finish acknowledgment: %v %v", got, err)
	}
	got, err = f.readAs(f.sess, closed, "c1")
	if err != nil || !proto.Equal(got, closeAck) {
		t.Fatalf("the session credential keeps reading what it always read: %v %v", got, err)
	}
	_, err = f.readAs(recovery, finished, "c1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	_, err = f.readAs(recovery, closed, "f1")
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
}

func TestC133_aRecoveryCredentialAuthorisesNothingButThatReadAndWrongOrAbsentCredentialsCannotTellASessionFromNone(t *testing.T) {
	f := newFixture(t)
	recovery := secret()
	id := f.createRecoverable(t, "k1", recovery)
	f.arm(t, id, "a1", returnsError("r1"))
	plain := f.create(t, "k2").GetSessionId()
	f.closeSession(t, plain, "c1")

	for phase := 0; phase < 2; phase++ {
		rc := as(recovery)
		_, err := f.readAs(recovery, id, "a1")
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND) // an unrelated fault mutation
		_, err = f.clients.sessions.CloseSession(rc, &remotev1.CloseSessionRequest{SessionId: id, IdempotencyKey: "rc"})
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
		_, err = f.clients.sessions.FinishSession(rc, &remotev1.FinishSessionRequest{SessionId: id, IdempotencyKey: "rf"})
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
		_, err = f.faultsClient().ArmFault(rc, &remotev1.ArmFaultRequest{SessionId: id, IdempotencyKey: "ra", Rule: returnsError("r2")})
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
		_, err = f.faultsClient().DisarmFault(rc, &remotev1.DisarmFaultRequest{SessionId: id, IdempotencyKey: "rd", RuleId: "r1"})
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
		_, err = f.faultsClient().GetFault(rc, &remotev1.GetFaultRequest{SessionId: id, RuleId: "r1"})
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
		_, err = f.clients.events.Await(rc, &remotev1.AwaitRequest{SessionId: id})
		mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
		if phase == 0 {
			f.closeSession(t, id, "c1")
		}
	}
	op, err := f.readAs(recovery, id, "c1")
	if err != nil || op.GetCloseSession() == nil {
		t.Fatalf("the terminal close is the one thing it reads: %v %v", op, err)
	}

	_, wrong := f.readAs(secret(), id, "c1")
	_, unregistered := f.readAs(recovery, plain, "c1")
	_, unknown := f.readAs(recovery, "no-such-session", "c1")
	mustBeRefusedWith(t, wrong, remotev1.ErrorKind_ERROR_KIND_NOT_FOUND)
	if !proto.Equal(errorDetail(wrong), errorDetail(unregistered)) || !proto.Equal(errorDetail(wrong), errorDetail(unknown)) {
		t.Fatalf("a wrong secret, a session with no recovery verifier and no session answer differently: %v / %v / %v", wrong, unregistered, unknown)
	}
}

func TestC134_oneVerifierCannotBeBothTheSessionCredentialAndTheRecoveryCredentialAndNoVerifierIsEverReturned(t *testing.T) {
	f := newFixture(t)
	_, err := f.clients.sessions.CreateSession(f.h.principal(), recoverableRequest("k1", f.sess, f.sess))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_INVALID_ARGUMENT)

	recovery := secret()
	created, err := f.clients.sessions.CreateSession(f.h.principal(), recoverableRequest("k2", f.sess, recovery))
	if err != nil {
		t.Fatal(err)
	}
	id := created.GetCreateSession().GetOpened().GetSessionId()
	closed := f.closeSession(t, id, "c1")
	read, err := f.readAs(recovery, id, "c1")
	if err != nil {
		t.Fatal(err)
	}
	for _, op := range []*remotev1.Operation{created, closed, read} {
		raw, err := proto.Marshal(op)
		if err != nil {
			t.Fatal(err)
		}
		for name, needle := range map[string][]byte{
			"the recovery verifier": verifierOf(recovery).GetDigest(), "the session verifier": verifierOf(f.sess).GetDigest(),
			"the recovery secret": []byte(recovery),
		} {
			if bytes.Contains(raw, needle) {
				t.Fatalf("%s is returned in %v", name, op)
			}
		}
	}
	again, err := f.clients.sessions.CreateSession(f.h.principal(), recoverableRequest("k2", f.sess, recovery))
	if err != nil || !proto.Equal(again, created) {
		t.Fatalf("the same request retried is the same operation: %v %v", again, err)
	}
	_, err = f.clients.sessions.CreateSession(f.h.principal(), recoverableRequest("k2", f.sess, secret()))
	mustBeRefusedWith(t, err, remotev1.ErrorKind_ERROR_KIND_KEY_REUSED_WITH_DIFFERENT_REQUEST)
}
