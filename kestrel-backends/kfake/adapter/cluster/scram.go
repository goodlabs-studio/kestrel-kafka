// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package cluster

import (
	"context"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Runtime SCRAM administration (protocol-test capabilities, owner decision of 2026-11-24).
//
// A SCRAM credential lives in kfake's own store and nothing exported changes it, so the backend changes it the way an
// operator does: with AlterUserScramCredentials, put to its own cluster on its own connection (own.go). That connection
// is one kfake does not ask for credentials (third_party/kfake/PATCHES.md, patch 1), so no principal is added to the
// cluster, no credential exists that a client could use to do the same, and the credential that changes is the one the
// next authentication reads: there is no overlay. The password reaches kfake only as the salted hash a broker stores, it
// is never recorded (an own request is unobserved), and it is in no error this file returns.

// ScramMechanism is a SCRAM mechanism a credential can be changed for.
type ScramMechanism int

const (
	ScramSHA256 ScramMechanism = iota + 1
	ScramSHA512
)

// scramIterations is what kfake stores for a credential the cluster was configured with (4096); a changed one has the same
// cost, and Kafka's own bounds (4096 to 16384) admit it.
const scramIterations = 4096

// kafkaMechanism is the number AlterUserScramCredentials and DescribeUserScramCredentials use for the mechanism.
func (m ScramMechanism) kafkaMechanism() (int8, bool) {
	switch m {
	case ScramSHA256:
		return 1, true
	case ScramSHA512:
		return 2, true
	}
	return 0, false
}

// ChangeScramCredential replaces the password of a principal the cluster already authenticates with the mechanism. It
// never creates a principal: a user the cluster does not have for that mechanism is ErrNotFound and nothing changes.
// Connections that are already authenticated stay so; the next authentication of the user needs the new password.
func (c *Cluster) ChangeScramCredential(ctx context.Context, mechanism ScramMechanism, user, password string) error {
	kafkaMech, ok := mechanism.kafkaMechanism()
	if !ok {
		return fmt.Errorf("%w: a credential is changed for SCRAM-SHA-256 or SCRAM-SHA-512", ErrInvalid)
	}
	if user == "" || password == "" {
		return fmt.Errorf("%w: a credential needs a user and a password", ErrInvalid)
	}
	if err := c.principalHasCredential(ctx, kafkaMech, user); err != nil {
		return err
	}
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return fmt.Errorf("%w: %v", ErrOwnRequest, err)
	}
	var salted []byte
	var err error
	if kafkaMech == 1 {
		salted, err = pbkdf2.Key(sha256.New, password, salt, scramIterations, sha256.Size)
	} else {
		salted, err = pbkdf2.Key(sha512.New, password, salt, scramIterations, sha512.Size)
	}
	if err != nil {
		return fmt.Errorf("%w: the credential cannot be derived", ErrOwnRequest)
	}
	n := c.tr.ownListeners()
	if n == 0 {
		return ErrClosed
	}
	// Only the controller applies the change; the others answer NOT_CONTROLLER, and the next is asked.
	for i := 0; i < n; i++ {
		req := kmsg.NewPtrAlterUserSCRAMCredentialsRequest()
		up := kmsg.NewAlterUserSCRAMCredentialsRequestUpsertion()
		up.Name = user
		up.Mechanism = kafkaMech
		up.Iterations = scramIterations
		up.Salt = salt
		up.SaltedPassword = salted
		req.Upsertions = append(req.Upsertions, up)
		resp, err := c.ownRequest(ctx, i, req)
		if err != nil {
			if errors.Is(err, ErrClosed) || ctx.Err() != nil {
				return err
			}
			continue
		}
		results := resp.(*kmsg.AlterUserSCRAMCredentialsResponse).Results
		if len(results) != 1 || results[0].User != user {
			return fmt.Errorf("%w: the cluster answered for %d users, not the one changed", ErrUnavailable, len(results))
		}
		switch code := results[0].ErrorCode; code {
		case 0:
			return nil
		case kerr.NotController.Code:
			continue
		default:
			return fmt.Errorf("%w: the cluster refused the change: %s", ErrInvalid, kerr.ErrorForCode(code))
		}
	}
	return fmt.Errorf("%w: no broker applied the change", ErrUnavailable)
}

// principalHasCredential reads the cluster's own store: the principal must have a credential for the mechanism, so a change
// is a rotation and never adds a principal to the set the cluster was configured with.
func (c *Cluster) principalHasCredential(ctx context.Context, kafkaMech int8, user string) error {
	n := c.tr.ownListeners()
	if n == 0 {
		return ErrClosed
	}
	var lastErr error
	for i := 0; i < n; i++ {
		req := kmsg.NewPtrDescribeUserSCRAMCredentialsRequest()
		u := kmsg.NewDescribeUserSCRAMCredentialsRequestUser()
		u.Name = user
		req.Users = append(req.Users, u)
		resp, err := c.ownRequest(ctx, i, req)
		if err != nil {
			if errors.Is(err, ErrClosed) || ctx.Err() != nil {
				return err
			}
			lastErr = err
			continue
		}
		r := resp.(*kmsg.DescribeUserSCRAMCredentialsResponse)
		if r.ErrorCode != 0 {
			return fmt.Errorf("%w: the cluster refused to describe the credential: %s", ErrUnavailable, kerr.ErrorForCode(r.ErrorCode))
		}
		for _, res := range r.Results {
			if res.User != user {
				continue
			}
			for _, info := range res.CredentialInfos {
				if info.Mechanism == kafkaMech {
					return nil
				}
			}
		}
		return fmt.Errorf("%w: the cluster has no such credential for that user and mechanism", ErrNotFound)
	}
	return fmt.Errorf("%w: %v", ErrUnavailable, lastErr)
}

// ScramPrincipals is every user the cluster holds a SCRAM credential for, from its own store, as a set the contract can
// compare before and after a change.
func (c *Cluster) ScramPrincipals(ctx context.Context) ([]string, error) {
	n := c.tr.ownListeners()
	if n == 0 {
		return nil, ErrClosed
	}
	req := kmsg.NewPtrDescribeUserSCRAMCredentialsRequest() // null Users: every user
	resp, err := c.ownRequest(ctx, 0, req)
	if err != nil {
		return nil, err
	}
	r := resp.(*kmsg.DescribeUserSCRAMCredentialsResponse)
	if r.ErrorCode != 0 {
		return nil, fmt.Errorf("%w: %s", ErrUnavailable, kerr.ErrorForCode(r.ErrorCode))
	}
	var out []string
	for _, res := range r.Results {
		out = append(out, res.User)
	}
	return out, nil
}
