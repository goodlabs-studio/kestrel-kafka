// -- LICENSE HEADER ------------------------------------------
// SPDX-FileCopyrightText: 2026 GoodLabs Studio
// SPDX-License-Identifier: Apache-2.0
// -- END LICENSE HEADER --------------------------------------

package referencebinding

import (
	"sync"

	"github.com/goodlabs-studio/kestrel-kafka/kestrel-tests/remote-go/remotev1"
)

type state int

const (
	stateNone state = iota
	stateReceived
	stateStarted
	stateCompleted
)

// Journal is what a consumer process writes before it acts, and what it attests from when it reattaches (rule D3 of the design): a process that
// holds the journal of the session before it can say it never acted on a delivery; a fresh process holds none, and says UNKNOWN. A real consumer
// persists it. This one lives as long as its process, which is what the host needs to know about it: whether it is the same one.
type Journal struct {
	mu       sync.Mutex
	instance string
	seen     bool
	order    []string
	entries  map[string]*entry
}

type entry struct {
	state        state
	open         bool
	delivery     uint32
	receipt      *remotev1.BindingReceipt
	intervention *remotev1.InterventionReceipt
	failure      *remotev1.BindingFailure
	// sent says the host has been given what the operation observed (a resume that carried it counts only when a receipt follows: the host
	// treats an identical receipt again as no change).
	sent bool
}

// pending is an observation journaled and not yet written.
type unsent struct {
	subject string
	e       *entry
}

func (p *unsent) message() any {
	switch {
	case p.e.failure != nil:
		return &remotev1.BindingClientMessage_Failure{Failure: p.e.failure}
	case p.e.intervention != nil:
		return &remotev1.BindingClientMessage_InterventionReceipt{InterventionReceipt: p.e.intervention}
	default:
		return &remotev1.BindingClientMessage_Receipt{Receipt: p.e.receipt}
	}
}

func (j *Journal) undelivered() []*unsent {
	j.mu.Lock()
	defer j.mu.Unlock()
	var out []*unsent
	for _, subject := range j.order {
		if e := j.entries[subject]; e.state == stateCompleted && !e.open && !e.sent {
			out = append(out, &unsent{subject, e})
		}
	}
	return out
}

func (j *Journal) pendingOf(subject string) *unsent {
	j.mu.Lock()
	defer j.mu.Unlock()
	if e, ok := j.entries[subject]; ok && e.state == stateCompleted && !e.sent {
		return &unsent{subject, e}
	}
	return nil
}

func (j *Journal) delivered(subject string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.entries[subject].sent = true
}

func (j *Journal) fail(subject string, failure *remotev1.BindingFailure) {
	j.mu.Lock()
	defer j.mu.Unlock()
	e := j.of(subject)
	e.state, e.failure, e.sent = stateCompleted, failure, false
}

// NewJournal is the journal of a new consumer process.
func NewJournal() *Journal {
	return &Journal{instance: NewInstanceID(), entries: map[string]*entry{}}
}

// Instance is the identity of the process that holds this journal.
func (j *Journal) Instance() string { return j.instance }

func (j *Journal) attached() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.seen
}

func (j *Journal) attach() {
	j.mu.Lock()
	j.seen = true
	j.mu.Unlock()
}

func (j *Journal) of(subject string) *entry {
	e, ok := j.entries[subject]
	if !ok {
		e = &entry{}
		j.entries[subject] = e
		j.order = append(j.order, subject)
	}
	return e
}

// receive records a delivery the moment it arrives, before it is acknowledged and before anything is done about it.
func (j *Journal) receive(subject string, delivery uint32) {
	j.mu.Lock()
	defer j.mu.Unlock()
	e := j.of(subject)
	if e.state == stateNone {
		e.state = stateReceived
	}
	e.delivery = delivery
}

// start records that the operation is about to be performed: from here a delivery of it is never acted on again.
func (j *Journal) start(subject string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.of(subject).state = stateStarted
}

func (j *Journal) complete(subject string, receipt *remotev1.BindingReceipt, intervention *remotev1.InterventionReceipt) {
	j.mu.Lock()
	defer j.mu.Unlock()
	e := j.of(subject)
	e.state, e.receipt, e.intervention, e.sent = stateCompleted, receipt, intervention, false
}

func (j *Journal) openDone(subject string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	e := j.of(subject)
	e.state, e.open = stateCompleted, true
}

func (j *Journal) state(subject string) state {
	j.mu.Lock()
	defer j.mu.Unlock()
	if e, ok := j.entries[subject]; ok {
		return e.state
	}
	return stateNone
}

func (j *Journal) receiptOf(subject string) *remotev1.BindingReceipt {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.entries[subject].receipt
}

func (j *Journal) interventionOf(subject string) *remotev1.InterventionReceipt {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.entries[subject].intervention
}

// resume says where this process stands, from the journal, about the latest delivery it holds: the one the host may still be waiting on.
func (j *Journal) resume(attests bool) *remotev1.BindingResume {
	j.mu.Lock()
	defer j.mu.Unlock()
	if !attests {
		return &remotev1.BindingResume{State: remotev1.BindingResumeState_BINDING_RESUME_STATE_UNKNOWN}
	}
	if len(j.order) == 0 {
		return &remotev1.BindingResume{State: remotev1.BindingResumeState_BINDING_RESUME_STATE_NOT_SEEN}
	}
	subject := j.order[len(j.order)-1]
	e := j.entries[subject]
	resume := &remotev1.BindingResume{SubjectId: subject}
	switch {
	case e.state == stateReceived:
		resume.State = remotev1.BindingResumeState_BINDING_RESUME_STATE_RECEIVED_NOT_STARTED
	case e.state == stateStarted:
		resume.State = remotev1.BindingResumeState_BINDING_RESUME_STATE_STARTED
	case e.failure != nil:
		resume.State = remotev1.BindingResumeState_BINDING_RESUME_STATE_STARTED // its failure is sent when the stream is ready
	case e.open:
		resume.State = remotev1.BindingResumeState_BINDING_RESUME_STATE_OPEN_DONE
	default:
		resume.State = remotev1.BindingResumeState_BINDING_RESUME_STATE_COMPLETED
		resume.Receipt, resume.InterventionReceipt = e.receipt, e.intervention
	}
	return resume
}
