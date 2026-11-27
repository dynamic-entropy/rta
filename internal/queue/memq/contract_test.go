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
	// nats-server v2.15.3 checkConfig sets AckWait = BackOff[0] and
	// pedantic mode rejects a consumer where they differ. The schedule
	// is the design's 30s, 2m, 5m. CancelTTL stays longer than a lease
	// step so ordinary advances do not purge tombstones.
	backOff := []time.Duration{30 * time.Second, 2 * time.Minute, 5 * time.Minute}
	ackWait := backOff[0]
	const (
		maxDeliver = 5
		cancelTTL  = time.Hour
	)
	clk := NewClock(time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC))
	q := New(Options{
		Clock:      clk,
		AckWait:    ackWait,
		BackOff:    backOff,
		MaxDeliver: maxDeliver,
		CancelTTL:  cancelTTL,
	})
	return &queuetest.Env{
		Broker:     q,
		AckWait:    ackWait,
		BackOff:    backOff,
		MaxDeliver: maxDeliver,
		CancelTTL:  cancelTTL,
		PublishJob: q.PublishJob,
		PutCancel:  q.PutCancel,
		Advance:    clk.Advance,
		Results:    q.Results,
		SetTokenHandler: func(h func(context.Context, *msg.TokenRequest) (*msg.TokenReply, error)) {
			q.SetTokenHandler(h)
		},
		WaitBlocked: q.waitBlocked,
		Close: func() {
			if err := q.Close(); err != nil {
				t.Errorf("close: %v", err)
			}
		},
	}
}
