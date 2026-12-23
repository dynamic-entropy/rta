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

	"github.com/nats-io/nats.go/jetstream"

	"github.com/dynamic-entropy/rta/internal/config"
)

// Options selects how Init treats existing objects and which result
// consumers to create. VOs are Rucio VO names. Each one gets a durable
// pull consumer rucio-<vo> on rta.v1.results.<vo>. An empty list leaves
// the results stream without a consumer; the receiver can create
// rucio-<vo> later, and messages stay until the stream MaxAge.
type Options struct {
	// Apply updates objects that already exist and differ. Without it,
	// Init creates anything missing and only reports the diff.
	Apply bool
	// VOs are created in the order given. Names are subject tokens.
	VOs []string
}

// Init connects with cfg and brings the JetStream layout in line with
// it. cfg must already be valid; Init checks again so a caller cannot
// skip that. A matching object is not written. The connection is closed
// before Init returns.
func Init(ctx context.Context, cfg *config.Config, opt Options) (Report, error) {
	if cfg == nil {
		return Report{}, errors.New("config is nil")
	}
	if err := cfg.Validate(); err != nil {
		return Report{}, err
	}
	if err := validateVOs(opt.VOs); err != nil {
		return Report{}, err
	}
	nc, err := connect(ctx, cfg)
	if err != nil {
		return Report{}, err
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return Report{}, err
	}
	return provision(ctx, js, cfg, opt)
}

func provision(ctx context.Context, js jetstream.JetStream, cfg *config.Config, opt Options) (Report, error) {
	var report Report
	if err := ensureStream(ctx, js, &report, jobsStream(cfg), opt.Apply); err != nil {
		return report, err
	}
	for _, lane := range []string{config.LaneHigh, config.LaneNormal, config.LaneLow} {
		want := laneConsumer(cfg, lane)
		if err := ensureConsumer(ctx, js, &report, streamJobs, want, opt.Apply); err != nil {
			return report, err
		}
	}
	if err := ensureStream(ctx, js, &report, resultsStream(cfg), opt.Apply); err != nil {
		return report, err
	}
	for _, vo := range opt.VOs {
		want := resultConsumer(cfg, vo)
		if err := ensureConsumer(ctx, js, &report, streamResults, want, opt.Apply); err != nil {
			return report, err
		}
	}
	if err := ensureBucket(ctx, js, &report, cancelBucket(cfg), opt.Apply); err != nil {
		return report, err
	}
	if err := ensureBucket(ctx, js, &report, stateBucket(cfg), opt.Apply); err != nil {
		return report, err
	}
	if err := ensureBucket(ctx, js, &report, limitsBucket(cfg), opt.Apply); err != nil {
		return report, err
	}
	return report, nil
}

func ensureStream(ctx context.Context, js jetstream.JetStream, report *Report, want jetstream.StreamConfig, apply bool) error {
	st, err := js.Stream(ctx, want.Name)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		if _, err := js.CreateStream(ctx, want); err != nil {
			return fmt.Errorf("create stream %s: %w", want.Name, err)
		}
		report.Actions = append(report.Actions, Action{Kind: "stream", Name: want.Name, Status: StatusCreated})
		return nil
	}
	if err != nil {
		return fmt.Errorf("read stream %s: %w", want.Name, err)
	}
	info, err := st.Info(ctx)
	if err != nil {
		return fmt.Errorf("read stream %s: %w", want.Name, err)
	}
	diffs := diffStream(info.Config, want)
	return finish(ctx, report, Action{Kind: "stream", Name: want.Name, Diffs: diffs}, apply, func() error {
		if _, err := js.UpdateStream(ctx, want); err != nil {
			return fmt.Errorf("update stream %s: %w", want.Name, err)
		}
		return nil
	})
}

func ensureConsumer(ctx context.Context, js jetstream.JetStream, report *Report, stream string, want jetstream.ConsumerConfig, apply bool) error {
	name := want.Name
	cons, err := js.Consumer(ctx, stream, name)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		if _, err := js.CreateConsumer(ctx, stream, want); err != nil {
			return fmt.Errorf("create consumer %s: %w", name, err)
		}
		report.Actions = append(report.Actions, Action{Kind: "consumer", Name: name, Status: StatusCreated})
		return nil
	}
	if err != nil {
		return fmt.Errorf("read consumer %s: %w", name, err)
	}
	info, err := cons.Info(ctx)
	if err != nil {
		return fmt.Errorf("read consumer %s: %w", name, err)
	}
	diffs := diffConsumer(info.Config, want)
	return finish(ctx, report, Action{Kind: "consumer", Name: name, Diffs: diffs}, apply, func() error {
		if _, err := js.UpdateConsumer(ctx, stream, want); err != nil {
			return fmt.Errorf("update consumer %s: %w", name, err)
		}
		return nil
	})
}

func ensureBucket(ctx context.Context, js jetstream.JetStream, report *Report, want jetstream.KeyValueConfig, apply bool) error {
	streamName := "KV_" + want.Bucket
	st, err := js.Stream(ctx, streamName)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		if _, err := js.CreateKeyValue(ctx, want); err != nil {
			return fmt.Errorf("create bucket %s: %w", want.Bucket, err)
		}
		report.Actions = append(report.Actions, Action{Kind: "bucket", Name: want.Bucket, Status: StatusCreated})
		return nil
	}
	if err != nil {
		return fmt.Errorf("read bucket %s: %w", want.Bucket, err)
	}
	info, err := st.Info(ctx)
	if err != nil {
		return fmt.Errorf("read bucket %s: %w", want.Bucket, err)
	}
	diffs := diffBucket(info.Config, bucketStream(want))
	return finish(ctx, report, Action{Kind: "bucket", Name: want.Bucket, Diffs: diffs}, apply, func() error {
		if _, err := js.UpdateKeyValue(ctx, want); err != nil {
			return fmt.Errorf("update bucket %s: %w", want.Bucket, err)
		}
		return nil
	})
}

func finish(ctx context.Context, report *Report, action Action, apply bool, update func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(action.Diffs) == 0 {
		action.Status = StatusUnchanged
		action.Diffs = nil
		report.Actions = append(report.Actions, action)
		return nil
	}
	if !apply {
		action.Status = StatusDiffers
		report.Actions = append(report.Actions, action)
		return nil
	}
	if err := update(); err != nil {
		return err
	}
	action.Status = StatusUpdated
	report.Actions = append(report.Actions, action)
	return nil
}
