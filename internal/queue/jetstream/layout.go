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
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/dynamic-entropy/rta/internal/config"
)

const (
	streamJobs    = "RTA_JOBS"
	streamResults = "RTA_RESULTS"
	bucketCancel  = "rta_cancel"
	bucketState   = "rta_state"
	bucketLimits  = "rta_limits"

	jobsDescription    = "work queue for rta.v1.jobs.<lane>.<vo>.<dst_rse>"
	resultsDescription = "results for rta.v1.results.<vo>"
	cancelDescription  = "cancel tombstones keyed by transfer id"
	stateDescription   = "transfer state keyed by transfer id"
	limitsDescription  = "fleet-wide per-host and per-link slot leases"

	// pullMaxWaiting is JSWaitQueueDefaultMax on nats-server 2.15.
	// Leaving it unset makes the server store 512, which would look
	// like a diff the next time Init reads the consumer.
	pullMaxWaiting = 512

	// cancelMarkerTTL is how long rta_cancel keeps the marker left
	// when a tombstone expires. A non-zero LimitMarkerTTL is what
	// makes nats-server publish that marker, which watchers see as a
	// purge. One minute is long enough to observe and far shorter
	// than the bucket TTL. The server rejects a marker shorter than 1s.
	cancelMarkerTTL = time.Minute

	maxVOLen = 64
)

func jobsStream(cfg *config.Config) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:              streamJobs,
		Description:       jobsDescription,
		Subjects:          jobsSubjects(),
		Retention:         jetstream.WorkQueuePolicy,
		Discard:           jetstream.DiscardOld,
		MaxAge:            time.Duration(cfg.JetStream.Jobs.MaxAge),
		Duplicates:        time.Duration(cfg.JetStream.Jobs.Duplicates),
		Storage:           jetstream.FileStorage,
		Replicas:          cfg.JetStream.Replicas,
		MaxMsgs:           -1,
		MaxBytes:          -1,
		MaxMsgsPerSubject: -1,
		MaxConsumers:      -1,
		MaxMsgSize:        -1,
		Compression:       jetstream.NoCompression,
	}
}

func resultsStream(cfg *config.Config) jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:              streamResults,
		Description:       resultsDescription,
		Subjects:          []string{"rta.v1.results.>"},
		Retention:         jetstream.LimitsPolicy,
		Discard:           jetstream.DiscardOld,
		MaxAge:            time.Duration(cfg.JetStream.Results.MaxAge),
		Duplicates:        time.Duration(cfg.JetStream.Results.Duplicates),
		Storage:           jetstream.FileStorage,
		Replicas:          cfg.JetStream.Replicas,
		MaxMsgs:           -1,
		MaxBytes:          -1,
		MaxMsgsPerSubject: -1,
		MaxConsumers:      -1,
		MaxMsgSize:        -1,
		Compression:       jetstream.NoCompression,
	}
}

func jobsSubjects() []string {
	lanes := []string{config.LaneHigh, config.LaneNormal, config.LaneLow}
	out := make([]string, len(lanes))
	for i, lane := range lanes {
		out[i] = "rta.v1.jobs." + lane + ".>"
	}
	return out
}

func laneConsumer(cfg *config.Config, lane string) jetstream.ConsumerConfig {
	name := "rta-" + lane
	return jetstream.ConsumerConfig{
		Name:          name,
		Durable:       name,
		Description:   "durable pull consumer for rta.v1.jobs." + lane + ".>",
		FilterSubject: "rta.v1.jobs." + lane + ".>",
		DeliverPolicy: jetstream.DeliverAllPolicy,
		AckPolicy:     jetstream.AckExplicitPolicy,
		// Sent as configured. nats-server 2.15 stores AckWait as
		// BackOff[0]. The default schedule starts at 2m, so that stored
		// lease equals the 120s AckWait. diff treats either value as a
		// match. See diffConsumer.
		AckWait:       time.Duration(cfg.JetStream.Consumer.AckWait),
		MaxDeliver:    cfg.JetStream.Consumer.MaxDeliver,
		BackOff:       durations(cfg.JetStream.Consumer.BackOff),
		ReplayPolicy:  jetstream.ReplayInstantPolicy,
		MaxAckPending: cfg.JetStream.Consumer.MaxAckPending,
		MaxWaiting:    pullMaxWaiting,
		Replicas:      cfg.JetStream.Replicas,
	}
}

func resultConsumer(cfg *config.Config, vo string) jetstream.ConsumerConfig {
	name := "rucio-" + vo
	return jetstream.ConsumerConfig{
		Name:          name,
		Durable:       name,
		Description:   "durable pull consumer for rta.v1.results." + vo,
		FilterSubject: "rta.v1.results." + vo,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		AckPolicy:     jetstream.AckExplicitPolicy,
		// No BackOff, so the server keeps this AckWait. MaxDeliver is
		// unlimited: the job cap of 5 must not drop a result the
		// receiver has not committed.
		AckWait:       time.Duration(cfg.JetStream.Consumer.AckWait),
		MaxDeliver:    -1,
		ReplayPolicy:  jetstream.ReplayInstantPolicy,
		MaxAckPending: cfg.JetStream.Consumer.MaxAckPending,
		MaxWaiting:    pullMaxWaiting,
		Replicas:      cfg.JetStream.Replicas,
	}
}

func cancelBucket(cfg *config.Config) jetstream.KeyValueConfig {
	kv := bucketConfig(bucketCancel, cancelDescription, time.Duration(cfg.JetStream.CancelTTL), cfg.JetStream.Replicas)
	kv.LimitMarkerTTL = cancelMarkerTTL
	return kv
}

func stateBucket(cfg *config.Config) jetstream.KeyValueConfig {
	return bucketConfig(bucketState, stateDescription, time.Duration(cfg.JetStream.StateTTL), cfg.JetStream.Replicas)
}

func limitsBucket(cfg *config.Config) jetstream.KeyValueConfig {
	// Slot leases live in the value and are refreshed by the holder.
	// A bucket TTL would delete a key that still has live holders.
	return bucketConfig(bucketLimits, limitsDescription, 0, cfg.JetStream.Replicas)
}

func bucketConfig(name, description string, ttl time.Duration, replicas int) jetstream.KeyValueConfig {
	return jetstream.KeyValueConfig{
		Bucket:       name,
		Description:  description,
		History:      1,
		TTL:          ttl,
		MaxValueSize: -1,
		MaxBytes:     -1,
		Storage:      jetstream.FileStorage,
		Replicas:     replicas,
	}
}

// bucketStream is the stream nats.go creates for a bucket. The numbers
// match jetstream.prepareKeyValueConfig so a bucket Init created compares
// equal on the next read.
func bucketStream(kv jetstream.KeyValueConfig) jetstream.StreamConfig {
	history := int64(1)
	if kv.History > 0 {
		history = int64(kv.History)
	}
	replicas := kv.Replicas
	if replicas == 0 {
		replicas = 1
	}
	maxBytes := kv.MaxBytes
	if maxBytes == 0 {
		maxBytes = -1
	}
	maxMsg := kv.MaxValueSize
	if maxMsg == 0 {
		maxMsg = -1
	}
	dup := 2 * time.Minute
	if kv.TTL > 0 && kv.TTL < dup {
		dup = kv.TTL
	}
	storage := kv.Storage
	if storage != jetstream.MemoryStorage {
		storage = jetstream.FileStorage
	}
	allowTTL := false
	var marker time.Duration
	if kv.LimitMarkerTTL > 0 {
		allowTTL = true
		marker = kv.LimitMarkerTTL
	}
	return jetstream.StreamConfig{
		Name:                   "KV_" + kv.Bucket,
		Description:            kv.Description,
		Subjects:               []string{"$KV." + kv.Bucket + ".>"},
		Retention:              jetstream.LimitsPolicy,
		Discard:                jetstream.DiscardNew,
		MaxAge:                 kv.TTL,
		Duplicates:             dup,
		MaxMsgs:                -1,
		MaxBytes:               maxBytes,
		MaxMsgsPerSubject:      history,
		MaxConsumers:           -1,
		MaxMsgSize:             maxMsg,
		Storage:                storage,
		Replicas:               replicas,
		AllowRollup:            true,
		DenyDelete:             true,
		AllowDirect:            true,
		Compression:            jetstream.NoCompression,
		AllowMsgTTL:            allowTTL,
		SubjectDeleteMarkerTTL: marker,
	}
}

func durations(in []config.Duration) []time.Duration {
	out := make([]time.Duration, len(in))
	for i, d := range in {
		out[i] = time.Duration(d)
	}
	return out
}

func validateVOs(vos []string) error {
	seen := make(map[string]struct{}, len(vos))
	var errs []error
	for _, vo := range vos {
		if !validVO(vo) {
			errs = append(errs, fmt.Errorf("vo %q: must start with a letter or digit and contain only letters, digits, '_' and '-'", vo))
		}
		if _, ok := seen[vo]; ok {
			errs = append(errs, fmt.Errorf("vo %q: duplicate", vo))
		}
		seen[vo] = struct{}{}
	}
	return errors.Join(errs...)
}

func validVO(s string) bool {
	if s == "" || len(s) > maxVOLen {
		return false
	}
	for i, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case i > 0 && (r == '_' || r == '-'):
		default:
			return false
		}
	}
	return true
}
