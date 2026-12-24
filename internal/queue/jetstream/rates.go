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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	natsjs "github.com/nats-io/nats.go/jetstream"

	"github.com/dynamic-entropy/rta/internal/limits"
)

func rateKey(agent string) string {
	return "r." + hex.EncodeToString([]byte(agent))
}

// PublishRates implements limits.Fleet.
func (f *Fleet) PublishRates(ctx context.Context, sample limits.ReplicaSample) error {
	if f == nil || f.kv == nil {
		return errors.New("jetstream: fleet is nil")
	}
	if ctx == nil {
		return context.Canceled
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if sample.Agent == "" {
		return limits.ErrNotHeld
	}
	if sample.Exp.IsZero() {
		sample.Exp = f.now().Add(limits.RateTTL)
	}
	if sample.Sites == nil {
		sample.Sites = map[string]limits.SiteLoad{}
	}
	raw, err := json.Marshal(sample)
	if err != nil {
		return err
	}
	_, err = f.kv.Put(ctx, rateKey(sample.Agent), raw)
	return err
}

// FleetRates implements limits.Fleet.
func (f *Fleet) FleetRates(ctx context.Context) (limits.FleetRates, error) {
	if f == nil || f.kv == nil {
		return limits.FleetRates{}, errors.New("jetstream: fleet is nil")
	}
	if ctx == nil {
		return limits.FleetRates{}, context.Canceled
	}
	keys, err := f.kv.ListKeysFiltered(ctx, "r.>")
	if err != nil {
		if errors.Is(err, natsjs.ErrNoKeysFound) {
			return limits.FleetRates{Sites: map[string]limits.SiteLoad{}}, nil
		}
		return limits.FleetRates{}, err
	}
	defer func() { _ = keys.Stop() }()
	now := f.now()
	var samples []limits.ReplicaSample
	for key := range keys.Keys() {
		if !strings.HasPrefix(key, "r.") {
			continue
		}
		entry, err := f.kv.Get(ctx, key)
		if isMissing(err) {
			continue
		}
		if err != nil {
			return limits.FleetRates{}, err
		}
		var sample limits.ReplicaSample
		if err := json.Unmarshal(entry.Value(), &sample); err != nil {
			return limits.FleetRates{}, fmt.Errorf("limits: rates %s: %w", key, err)
		}
		if !sample.Live(now) {
			_ = f.kv.Delete(ctx, key)
			continue
		}
		samples = append(samples, sample)
	}
	return limits.SumRates(samples, now), nil
}
