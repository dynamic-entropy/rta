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

package memq

import (
	"context"
	"testing"
	"time"

	"github.com/dynamic-entropy/rta/internal/msg"
	"github.com/dynamic-entropy/rta/internal/queue/queuetest"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestContract(t *testing.T) {
	queuetest.Run(t, newContractEnv)
}

func newContractEnv(t *testing.T) *queuetest.Env {
	t.Helper()
	const (
		ackWait    = 10 * time.Second
		maxDeliver = 3
	)
	clk := NewClock(time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC))
	q := New(Options{Clock: clk, AckWait: ackWait, MaxDeliver: maxDeliver})
	return &queuetest.Env{
		Broker:     q,
		AckWait:    ackWait,
		MaxDeliver: maxDeliver,
		PublishJob: q.PublishJob,
		PutCancel:  q.PutCancel,
		Advance:    clk.Advance,
		Results:    q.Results,
		SetTokenHandler: func(h func(context.Context, *msg.TokenRequest) (*msg.TokenReply, error)) {
			q.SetTokenHandler(h)
		},
		Close: func() {
			if err := q.Close(); err != nil {
				t.Errorf("close: %v", err)
			}
		},
	}
}
