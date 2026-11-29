// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"encoding/binary"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// SASL is the authentication of a cluster's data plane and, with Authorisation, its ACL checks (S7b, D6-09 to D6-11).
// The users are the whole set of principals: nothing is added to them (kfake's default administrator is never
// created), and a password is a secret that is handed to kfake and kept nowhere else.
type SASL struct {
	Users         []SASLUser
	Authorisation bool
}

// SASLUser is one principal.
type SASLUser struct {
	Mechanism string // PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512
	Name      string
	Password  string
	Superuser bool
	ACLs      []ACL
}

// ACLResource is the kind of resource an ACL entry is about.
type ACLResource int

// The resource kinds.
const (
	ACLTopic ACLResource = iota + 1
	ACLGroup
	ACLCluster
	ACLTransactionalID
)

// ACLOperation is what an ACL entry allows or denies.
type ACLOperation int

// The operations.
const (
	ACLAll ACLOperation = iota + 1
	ACLRead
	ACLWrite
	ACLCreate
	ACLDelete
	ACLAlter
	ACLDescribe
	ACLClusterAction
	ACLDescribeConfigs
	ACLAlterConfigs
	ACLIdempotentWrite
)

// ACL is one entry of a user.
type ACL struct {
	Resource  ACLResource
	Name      string
	Prefixed  bool
	Operation ACLOperation
	Allow     bool
}

// clusterResourceName is the name kfake gives the cluster as an ACL resource.
const clusterResourceName = "kafka-cluster"

// mechanisms are the distinct mechanisms the users have, in a stable order; nil when there is no SASL.
func (s *SASL) mechanisms() []string {
	if s == nil {
		return nil
	}
	out := []string{}
	for _, want := range []string{"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"} {
		for _, u := range s.Users {
			if u.Mechanism == want {
				out = append(out, want)
				break
			}
		}
	}
	return out
}

// kfakeOptions are the options kfake needs for the specification's authentication and authorisation.
func (s *SASL) kfakeOptions() []kfake.Opt {
	if s == nil {
		return nil
	}
	opts := []kfake.Opt{kfake.EnableSASL()}
	if s.Authorisation {
		opts = append(opts, kfake.EnableACLs())
	}
	for _, u := range s.Users {
		if u.Superuser {
			opts = append(opts, kfake.Superuser(u.Mechanism, u.Name, u.Password))
			continue
		}
		var acls []kfake.ACL
		for _, a := range u.ACLs {
			acls = append(acls, a.kfake())
		}
		opts = append(opts, kfake.User(u.Mechanism, u.Name, u.Password, acls...))
	}
	return opts
}

func (a ACL) kfake() kfake.ACL {
	out := kfake.ACL{Name: a.Name, Allow: a.Allow, Pattern: kmsg.ACLResourcePatternTypeLiteral}
	if a.Prefixed {
		out.Pattern = kmsg.ACLResourcePatternTypePrefixed
	}
	switch a.Resource {
	case ACLTopic:
		out.Resource = kmsg.ACLResourceTypeTopic
	case ACLGroup:
		out.Resource = kmsg.ACLResourceTypeGroup
	case ACLCluster:
		out.Resource = kmsg.ACLResourceTypeCluster
		if out.Name == "" {
			out.Name = clusterResourceName
		}
	case ACLTransactionalID:
		out.Resource = kmsg.ACLResourceTypeTransactionalId
	}
	out.Operation = map[ACLOperation]kmsg.ACLOperation{
		ACLAll: kmsg.ACLOperationAll, ACLRead: kmsg.ACLOperationRead, ACLWrite: kmsg.ACLOperationWrite,
		ACLCreate: kmsg.ACLOperationCreate, ACLDelete: kmsg.ACLOperationDelete, ACLAlter: kmsg.ACLOperationAlter,
		ACLDescribe: kmsg.ACLOperationDescribe, ACLClusterAction: kmsg.ACLOperationClusterAction,
		ACLDescribeConfigs: kmsg.ACLOperationDescribeConfigs, ACLAlterConfigs: kmsg.ACLOperationAlterConfigs,
		ACLIdempotentWrite: kmsg.ACLOperationIdempotentWrite,
	}[a.Operation]
	return out
}

// --- the answers a broker gives that kfake does not (D6-10) ---

// answerFrame is a response frame: its size, the correlation id, the tag buffer of a flexible header, the body.
func answerFrame(corr int32, flexible bool, body []byte) []byte {
	header := binary.BigEndian.AppendUint32(nil, uint32(corr))
	if flexible {
		header = append(header, 0)
	}
	out := binary.BigEndian.AppendUint32(nil, uint32(len(header)+len(body)))
	return append(append(out, header...), body...)
}

// unsupportedMechanismAnswer is the answer a broker gives to a SaslHandshake for a mechanism none of its users has:
// UNSUPPORTED_SASL_MECHANISM and the mechanisms it does offer. kfake accepts any of its three at the handshake and
// only fails the authentication later, as a closed connection the client cannot tell from a network failure. It is
// given only in place of a handshake kfake accepted.
func (t *Transport) unsupportedMechanismAnswer(f *frame, p []byte) ([]byte, bool) {
	if t.saslOffered == nil || f == nil || f.api != int16(kmsg.SASLHandshake) || len(p) < 10 {
		return nil, false
	}
	if binary.BigEndian.Uint16(p[8:10]) != 0 {
		return nil, false // kfake already refused it
	}
	for _, m := range t.saslOffered {
		if m == f.saslMechanism {
			return nil, false
		}
	}
	resp := kmsg.NewPtrSASLHandshakeResponse()
	resp.SetVersion(f.version)
	resp.ErrorCode = kerr.UnsupportedSaslMechanism.Code
	resp.SupportedMechanisms = append([]string(nil), t.saslOffered...)
	return answerFrame(f.corr, resp.IsFlexible(), resp.AppendTo(nil)), true
}

// authenticationFailure finds the SaslAuthenticate whose answer kfake replaced by closing the connection. kfake
// closes without a word when the credentials are wrong; a broker answers SASL_AUTHENTICATION_FAILED and then closes,
// so the client learns why. Call with c.mu held; only the oldest unanswered request can be the one kfake refused.
func (c *tconn) authenticationFailure() *frame {
	if c.t.saslOffered == nil || len(c.queue) == 0 {
		return nil
	}
	if f := c.queue[0]; f.api == int16(kmsg.SASLAuthenticate) {
		return f
	}
	return nil
}

// answerAuthenticationFailure writes SASL_AUTHENTICATION_FAILED for the request kfake refused, before the close.
func (c *tconn) answerAuthenticationFailure(f *frame) {
	resp := kmsg.NewPtrSASLAuthenticateResponse()
	resp.SetVersion(f.version)
	resp.ErrorCode = kerr.SaslAuthenticationFailed.Code
	msg := "Authentication failed"
	resp.ErrorMessage = &msg
	bytes := answerFrame(f.corr, resp.IsFlexible(), resp.AppendTo(nil))
	if _, err := c.Conn.Write(bytes); err != nil {
		return
	}
	if obs := c.t.observer(); obs != nil && c.observed && f.claimed && f.requestID != "" {
		code := kerr.SaslAuthenticationFailed.Code
		obs.ResponseWritten(f.requestID, c.id, &code, nil, len(bytes)-4, 0)
	}
}
