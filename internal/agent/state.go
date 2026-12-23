// Copyright 2026 The rta Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package agent

import (
	"context"
	"errors"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

// rta_state values. ACTIVE is the lease this agent holds while it runs
// the transfer. DONE and FAILED are the terminal records Rucio reads.
// CANCELED is recognized so a later cancel writer is not treated as a
// live owner.
const (
	stateActive   = "ACTIVE"
	stateDone     = "DONE"
	stateFailed   = "FAILED"
	stateCanceled = "CANCELED"
)

// errNotOwner means another agent still holds a fresh rta_state lease.
// The delivery is released and the transfer is not started.
var errNotOwner = errors.New("agent: live owner holds the transfer")

type claimResult int

const (
	claimRun claimResult = iota
	claimRelease
	claimAck
)

// claim CAS-writes rta_state to ACTIVE before the transfer runs.
//
// A missing key is created at revision 0. A stale ACTIVE record is
// taken over. A fresh ACTIVE lease, including one this agent wrote for
// a delivery that is still running, is left alone and the caller
// releases. A terminal record for this same attempt is acked, because
// the result was published before that write. A lost race reads the
// key again.
func (s *Supervisor) claim(ctx context.Context, j *job) (claimResult, error) {
	if j == nil || j.transfer == nil {
		return claimRelease, errors.New("agent: job is nil")
	}
	id := j.transfer.TransferID
	for range 4 {
		if err := ctx.Err(); err != nil {
			return claimRelease, err
		}
		cur, rev, err := s.broker.GetState(ctx, id)
		switch {
		case errors.Is(err, queue.ErrNotFound):
			rev = 0
		case err != nil:
			return claimRelease, err
		default:
			switch s.decide(j, cur) {
			case claimRelease:
				s.log.Info("live owner", "transfer_id", id, "owner", cur.AgentID)
				return claimRelease, nil
			case claimAck:
				s.log.Info("already finished", "transfer_id", id, "state", cur.State)
				return claimAck, nil
			}
		}
		now := s.clk.Now().UTC()
		next := queue.State{
			AgentID:   s.agentID,
			Lane:      j.transfer.Lane,
			State:     stateActive,
			Attempt:   j.transfer.Attempt,
			UpdatedAt: now,
		}
		got, err := s.broker.CASState(ctx, id, next, rev)
		if errors.Is(err, queue.ErrConflict) || errors.Is(err, queue.ErrNotFound) {
			continue
		}
		if err != nil {
			return claimRelease, err
		}
		j.stateMu.Lock()
		s.mu.Lock()
		j.owned = true
		j.stateRev = got
		fenced := j.fenced || j.aborted || j.retired
		s.mu.Unlock()
		j.stateMu.Unlock()
		if fenced {
			return claimRelease, context.Canceled
		}
		return claimRun, nil
	}
	s.log.Info("live owner", "transfer_id", id, "owner", "contended")
	return claimRelease, nil
}

// decide reports what to do with an existing rta_state record.
// A fresh ACTIVE lease belongs to a live owner. Terminal states for
// this attempt were published already.
func (s *Supervisor) decide(j *job, cur queue.State) claimResult {
	if cur.State == stateActive && leaseFresh(cur.UpdatedAt, s.clk.Now(), s.ackWait) {
		if cur.AgentID != s.agentID || !j.owned {
			return claimRelease
		}
	}
	if cur.Attempt == j.transfer.Attempt && terminalState(cur.State) {
		return claimAck
	}
	return claimRun
}

func terminalState(state string) bool {
	switch state {
	case stateDone, stateFailed, stateCanceled:
		return true
	default:
		return false
	}
}

// leaseFresh reports whether updated is still inside the broker lease.
// A timestamp in the future counts as fresh. The lease length is
// AckWait, the same window InProgress extends.
func leaseFresh(updated, now time.Time, lease time.Duration) bool {
	if updated.IsZero() || lease <= 0 {
		return false
	}
	return now.Sub(updated) < lease
}

// refreshState extends the ACTIVE lease from the one heartbeat ticker.
// A lost compare-and-swap means another owner took the key, so the
// transfer is fenced and no result is published.
func (s *Supervisor) refreshState(ctx context.Context, j *job, now time.Time) {
	j.stateMu.Lock()
	defer j.stateMu.Unlock()
	s.mu.Lock()
	if j.settling || j.retired || j.fenced || j.aborted || !j.owned || j.stateRev == 0 || j.transfer == nil {
		s.mu.Unlock()
		return
	}
	rev := j.stateRev
	id := j.transfer.TransferID
	st := queue.State{
		AgentID:   s.agentID,
		Lane:      j.transfer.Lane,
		State:     stateActive,
		Attempt:   j.transfer.Attempt,
		UpdatedAt: now.UTC(),
	}
	s.mu.Unlock()

	next, err := s.broker.CASState(ctx, id, st, rev)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, queue.ErrConflict) || errors.Is(err, queue.ErrNotFound) {
			s.fence(j, err)
		}
		return
	}
	s.mu.Lock()
	if j.owned && j.stateRev == rev && !j.settling {
		j.stateRev = next
	}
	s.mu.Unlock()
}

// writeTerminal stores DONE or FAILED after the result is durable.
// The heartbeat skips a settling job, so this write is the last one.
func (s *Supervisor) writeTerminal(ctx context.Context, j *job, state msg.Status) error {
	j.stateMu.Lock()
	defer j.stateMu.Unlock()
	s.mu.Lock()
	rev := j.stateRev
	owned := j.owned
	var id string
	var lane msg.Lane
	var attempt int64
	if j.transfer != nil {
		id = j.transfer.TransferID
		lane = j.transfer.Lane
		attempt = j.transfer.Attempt
	}
	s.mu.Unlock()
	if !owned || rev == 0 || id == "" {
		return nil
	}
	st := queue.State{
		AgentID:   s.agentID,
		Lane:      lane,
		State:     string(state),
		Attempt:   attempt,
		UpdatedAt: s.clk.Now().UTC(),
	}
	next, err := s.broker.CASState(ctx, id, st, rev)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if j.stateRev == rev {
		j.stateRev = next
	}
	j.owned = false
	s.mu.Unlock()
	return nil
}

// abandon expires an ACTIVE lease this agent will not finish.
// A redelivery can claim it immediately. The state stays ACTIVE so a
// reader still sees who held it; updated_at falls outside AckWait.
//
// The write uses a settle context detached from Run. SIGTERM cancels
// Run, and a cancelled CAS would leave the lease fresh: the next
// replica would Release the redelivery as a live owner until AckWait.
func (s *Supervisor) abandon(ctx context.Context, j *job) {
	j.stateMu.Lock()
	defer j.stateMu.Unlock()
	s.mu.Lock()
	rev := j.stateRev
	owned := j.owned
	j.owned = false
	var id string
	var lane msg.Lane
	var attempt int64
	if j.transfer != nil {
		id = j.transfer.TransferID
		lane = j.transfer.Lane
		attempt = j.transfer.Attempt
	}
	s.mu.Unlock()
	if !owned || rev == 0 || id == "" {
		return
	}
	settle, cancel := s.settleContext(ctx)
	defer cancel()
	expire := s.clk.Now().Add(-s.ackWait).UTC()
	if expire.IsZero() {
		expire = time.Unix(1, 0).UTC()
	}
	st := queue.State{
		AgentID:   s.agentID,
		Lane:      lane,
		State:     stateActive,
		Attempt:   attempt,
		UpdatedAt: expire,
	}
	if _, err := s.broker.CASState(settle, id, st, rev); err == nil || errors.Is(err, queue.ErrNotFound) {
		return
	}
	// A heartbeat may have stored a newer revision before owned was
	// cleared. One more write uses the revision that won.
	cur, rev2, err := s.broker.GetState(settle, id)
	if err != nil || cur.AgentID != s.agentID || cur.State != stateActive {
		return
	}
	if _, err := s.broker.CASState(settle, id, st, rev2); err != nil {
		s.log.Warn("abandon", "transfer_id", id, "err", err)
	}
}
