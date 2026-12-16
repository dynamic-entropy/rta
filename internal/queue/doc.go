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

// Package queue is the broker the agent uses to fetch jobs, publish
// results, watch cancels, record transfer state, and request tokens.
//
// Broker is the agent's view of that bus. An in-memory implementation
// lives in package memq. Package jetstream is the NATS JetStream
// implementation and provisions the durable layout. The shared contract
// is package queuetest.
package queue
