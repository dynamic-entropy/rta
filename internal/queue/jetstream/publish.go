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

package jetstream

import (
	"context"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go"
	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue"
)

// PublishJob validates job and appends it to its lane.
// Nats-Msg-Id is the transfer id, so a retry inside the duplicates
// window succeeds and does not enqueue a second copy.
func (b *Broker) PublishJob(ctx context.Context, job *msg.TransferJob) error {
	if err := ctxOK(ctx); err != nil {
		return err
	}
	raw, err := msg.Encode(job)
	if err != nil {
		return fmt.Errorf("queue: publish job: %w", err)
	}
	parsed, err := msg.ParseTransferJob(raw)
	if err != nil {
		return fmt.Errorf("queue: publish job: %w", err)
	}
	if b.isClosed() {
		return queue.ErrClosed
	}
	subject := "rta.v1.jobs." + string(parsed.Lane) + "." + parsed.VO + "." + parsed.Destination.RSE
	m := &nats.Msg{Subject: subject, Data: raw}
	if _, err := b.js.PublishMsg(ctx, m, natsjs.WithMsgID(parsed.TransferID)); err != nil {
		return fmt.Errorf("queue: publish job: %w", err)
	}
	b.remember(parsed)
	return nil
}

// PublishResult implements queue.Broker. The publish is asynchronous and
// this call waits for the PubAck. Nats-Msg-Id is transfer_id:state.
// The result subject is rta.v1.results.<vo>, using the VO from the job
// this process fetched or published.
func (b *Broker) PublishResult(ctx context.Context, result *msg.TransferResult) error {
	if err := ctxOK(ctx); err != nil {
		return err
	}
	raw, err := msg.Encode(result)
	if err != nil {
		return fmt.Errorf("queue: publish result: %w", err)
	}
	parsed, err := msg.ParseTransferResult(raw)
	if err != nil {
		return fmt.Errorf("queue: publish result: %w", err)
	}
	vo, ok := b.lookupVO(parsed.TransferID)
	if !ok {
		return errors.New("queue: result vo is unknown")
	}
	if b.isClosed() {
		return queue.ErrClosed
	}
	m := &nats.Msg{Subject: "rta.v1.results." + vo, Data: raw}
	id := parsed.TransferID + ":" + string(parsed.State)
	fut, err := b.js.PublishMsgAsync(m, natsjs.WithMsgID(id))
	if err != nil {
		return fmt.Errorf("queue: publish result: %w", err)
	}
	okCh := fut.Ok()
	errCh := fut.Err()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.done:
		return queue.ErrClosed
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("queue: publish result: %w", err)
		}
	case <-okCh:
	}
	return nil
}

// Results returns results stored on RTA_RESULTS, in stream order.
// A duplicate publish does not add a second record.
func (b *Broker) Results(ctx context.Context) ([]*msg.TransferResult, error) {
	if err := ctxOK(ctx); err != nil {
		return nil, err
	}
	if b.isClosed() {
		return nil, queue.ErrClosed
	}
	st, err := b.js.Stream(ctx, streamResults)
	if err != nil {
		return nil, err
	}
	info, err := st.Info(ctx)
	if err != nil {
		return nil, err
	}
	if info.State.Msgs == 0 {
		return []*msg.TransferResult{}, nil
	}
	out := make([]*msg.TransferResult, 0, info.State.Msgs)
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq; seq++ {
		stored, err := st.GetMsg(ctx, seq)
		if errors.Is(err, natsjs.ErrMsgNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		parsed, err := msg.ParseTransferResult(stored.Data)
		if err != nil {
			return nil, err
		}
		out = append(out, parsed)
	}
	return out, nil
}
