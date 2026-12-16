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
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func diffStream(got, want jetstream.StreamConfig) []Diff {
	var diffs []Diff
	diffs = addStr(diffs, "description", got.Description, want.Description)
	diffs = addSubjects(diffs, got.Subjects, want.Subjects)
	diffs = addStr(diffs, "retention", got.Retention.String(), want.Retention.String())
	diffs = addStr(diffs, "discard", got.Discard.String(), want.Discard.String())
	diffs = addDur(diffs, "max_age", got.MaxAge, want.MaxAge)
	diffs = addDur(diffs, "duplicates", got.Duplicates, want.Duplicates)
	diffs = addStr(diffs, "storage", got.Storage.String(), want.Storage.String())
	diffs = addInt(diffs, "replicas", got.Replicas, want.Replicas)
	diffs = addInt64(diffs, "max_msgs", got.MaxMsgs, want.MaxMsgs)
	diffs = addInt64(diffs, "max_bytes", got.MaxBytes, want.MaxBytes)
	diffs = addInt64(diffs, "max_msgs_per_subject", got.MaxMsgsPerSubject, want.MaxMsgsPerSubject)
	diffs = addInt(diffs, "max_consumers", got.MaxConsumers, want.MaxConsumers)
	diffs = addInt32(diffs, "max_msg_size", got.MaxMsgSize, want.MaxMsgSize)
	diffs = addBool(diffs, "deny_delete", got.DenyDelete, want.DenyDelete)
	diffs = addBool(diffs, "deny_purge", got.DenyPurge, want.DenyPurge)
	diffs = addBool(diffs, "allow_rollup", got.AllowRollup, want.AllowRollup)
	diffs = addBool(diffs, "allow_direct", got.AllowDirect, want.AllowDirect)
	diffs = addBool(diffs, "no_ack", got.NoAck, want.NoAck)
	diffs = addStr(diffs, "compression", got.Compression.String(), want.Compression.String())
	return diffs
}

func diffBucket(got, want jetstream.StreamConfig) []Diff {
	var diffs []Diff
	diffs = addStr(diffs, "description", got.Description, want.Description)
	diffs = addSubjects(diffs, got.Subjects, want.Subjects)
	diffs = addStr(diffs, "retention", got.Retention.String(), want.Retention.String())
	diffs = addStr(diffs, "discard", got.Discard.String(), want.Discard.String())
	diffs = addDur(diffs, "ttl", got.MaxAge, want.MaxAge)
	diffs = addDur(diffs, "duplicates", got.Duplicates, want.Duplicates)
	diffs = addStr(diffs, "storage", got.Storage.String(), want.Storage.String())
	diffs = addInt(diffs, "replicas", got.Replicas, want.Replicas)
	diffs = addInt64(diffs, "max_msgs", got.MaxMsgs, want.MaxMsgs)
	diffs = addInt64(diffs, "max_bytes", got.MaxBytes, want.MaxBytes)
	diffs = addInt64(diffs, "history", got.MaxMsgsPerSubject, want.MaxMsgsPerSubject)
	diffs = addInt(diffs, "max_consumers", got.MaxConsumers, want.MaxConsumers)
	diffs = addInt32(diffs, "max_value_size", got.MaxMsgSize, want.MaxMsgSize)
	diffs = addBool(diffs, "deny_delete", got.DenyDelete, want.DenyDelete)
	diffs = addBool(diffs, "deny_purge", got.DenyPurge, want.DenyPurge)
	diffs = addBool(diffs, "allow_rollup", got.AllowRollup, want.AllowRollup)
	diffs = addBool(diffs, "allow_direct", got.AllowDirect, want.AllowDirect)
	diffs = addBool(diffs, "no_ack", got.NoAck, want.NoAck)
	diffs = addStr(diffs, "compression", got.Compression.String(), want.Compression.String())
	diffs = addBool(diffs, "allow_msg_ttl", got.AllowMsgTTL, want.AllowMsgTTL)
	diffs = addDur(diffs, "limit_marker_ttl", got.SubjectDeleteMarkerTTL, want.SubjectDeleteMarkerTTL)
	return diffs
}

func diffConsumer(got, want jetstream.ConsumerConfig) []Diff {
	var diffs []Diff
	diffs = addStr(diffs, "name", got.Name, want.Name)
	diffs = addStr(diffs, "durable", got.Durable, want.Durable)
	diffs = addStr(diffs, "description", got.Description, want.Description)
	diffs = addStr(diffs, "deliver_policy", got.DeliverPolicy.String(), want.DeliverPolicy.String())
	diffs = addStr(diffs, "ack_policy", got.AckPolicy.String(), want.AckPolicy.String())
	diffs = addAckWait(diffs, got.AckWait, want.AckWait, want.BackOff)
	diffs = addInt(diffs, "max_deliver", got.MaxDeliver, want.MaxDeliver)
	diffs = addBackoff(diffs, got.BackOff, want.BackOff)
	diffs = addStr(diffs, "filter", filterText(got), filterText(want))
	diffs = addStr(diffs, "replay_policy", got.ReplayPolicy.String(), want.ReplayPolicy.String())
	diffs = addInt(diffs, "max_ack_pending", got.MaxAckPending, want.MaxAckPending)
	diffs = addInt(diffs, "max_waiting", got.MaxWaiting, want.MaxWaiting)
	diffs = addInt(diffs, "replicas", got.Replicas, want.Replicas)
	diffs = addBool(diffs, "memory_storage", got.MemoryStorage, want.MemoryStorage)
	diffs = addBool(diffs, "headers_only", got.HeadersOnly, want.HeadersOnly)
	diffs = addDur(diffs, "inactive_threshold", got.InactiveThreshold, want.InactiveThreshold)
	diffs = addUint(diffs, "rate_limit", got.RateLimit, want.RateLimit)
	return diffs
}

// addAckWait accepts the server's rewrite. nats-server 2.15 sets
// AckWait to BackOff[0] whenever BackOff is set, and the redelivery
// deadline is that backoff entry. A stored AckWait equal to the
// configured value, or equal to the first backoff, is the layout we
// asked for. Anything else is reported as the first backoff when
// backoff is set, because that is what an apply leaves on this server.
func addAckWait(diffs []Diff, got, want time.Duration, backoff []time.Duration) []Diff {
	if got == want {
		return diffs
	}
	if len(backoff) > 0 && got == backoff[0] {
		return diffs
	}
	stored := want
	if len(backoff) > 0 {
		stored = backoff[0]
	}
	return append(diffs, Diff{Field: "ack_wait", Have: pretty(got), Want: pretty(stored)})
}

func addBackoff(diffs []Diff, got, want []time.Duration) []Diff {
	if sameBackoff(got, want) {
		return diffs
	}
	return append(diffs, Diff{Field: "backoff", Have: formatBackoff(got), Want: formatBackoff(want)})
}

func sameBackoff(a, b []time.Duration) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	return slices.Equal(a, b)
}

func formatBackoff(in []time.Duration) string {
	if len(in) == 0 {
		return ""
	}
	parts := make([]string, len(in))
	for i, d := range in {
		parts[i] = pretty(d)
	}
	return strings.Join(parts, ",")
}

func filterText(cfg jetstream.ConsumerConfig) string {
	switch {
	case cfg.FilterSubject != "" && len(cfg.FilterSubjects) == 0:
		return cfg.FilterSubject
	case cfg.FilterSubject != "" && len(cfg.FilterSubjects) == 1 && cfg.FilterSubjects[0] == cfg.FilterSubject:
		return cfg.FilterSubject
	case cfg.FilterSubject == "" && len(cfg.FilterSubjects) == 1:
		return cfg.FilterSubjects[0]
	case cfg.FilterSubject == "" && len(cfg.FilterSubjects) == 0:
		return ""
	default:
		parts := append([]string{}, cfg.FilterSubjects...)
		if cfg.FilterSubject != "" {
			parts = append([]string{cfg.FilterSubject}, parts...)
		}
		return strings.Join(parts, ",")
	}
}

func addSubjects(diffs []Diff, got, want []string) []Diff {
	if sameSubjects(got, want) {
		return diffs
	}
	return append(diffs, Diff{Field: "subjects", Have: canonSubjects(got), Want: canonSubjects(want)})
}

func sameSubjects(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	return canonSubjects(a) == canonSubjects(b)
}

func canonSubjects(in []string) string {
	s := append([]string(nil), in...)
	slices.Sort(s)
	return strings.Join(s, ",")
}

func addStr(diffs []Diff, field, have, want string) []Diff {
	if have == want {
		return diffs
	}
	return append(diffs, Diff{Field: field, Have: have, Want: want})
}

func addDur(diffs []Diff, field string, have, want time.Duration) []Diff {
	if have == want {
		return diffs
	}
	return append(diffs, Diff{Field: field, Have: pretty(have), Want: pretty(want)})
}

func addInt(diffs []Diff, field string, have, want int) []Diff {
	if have == want {
		return diffs
	}
	return append(diffs, Diff{Field: field, Have: strconv.Itoa(have), Want: strconv.Itoa(want)})
}

func addInt64(diffs []Diff, field string, have, want int64) []Diff {
	if have == want {
		return diffs
	}
	return append(diffs, Diff{Field: field, Have: strconv.FormatInt(have, 10), Want: strconv.FormatInt(want, 10)})
}

func addInt32(diffs []Diff, field string, have, want int32) []Diff {
	if have == want {
		return diffs
	}
	return append(diffs, Diff{Field: field, Have: strconv.FormatInt(int64(have), 10), Want: strconv.FormatInt(int64(want), 10)})
}

func addUint(diffs []Diff, field string, have, want uint64) []Diff {
	if have == want {
		return diffs
	}
	return append(diffs, Diff{Field: field, Have: strconv.FormatUint(have, 10), Want: strconv.FormatUint(want, 10)})
}

func addBool(diffs []Diff, field string, have, want bool) []Diff {
	if have == want {
		return diffs
	}
	return append(diffs, Diff{Field: field, Have: strconv.FormatBool(have), Want: strconv.FormatBool(want)})
}

func pretty(d time.Duration) string {
	if d == 0 {
		return "0s"
	}
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	if s == "" {
		return "0s"
	}
	return s
}
