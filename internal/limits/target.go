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

package limits

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"

	"github.com/dynamic-entropy/rta/internal/msg"
)

// Target is the host and link claim for one transfer.
//
// Hosts are endpoint authorities, host:port with the host lowercased
// and IPv6 addresses in brackets. A transfer takes one slot on each
// distinct host. Link is the source/destination pair, "src -> dst",
// using those same authorities. An empty Link skips the link cap.
// The gate treats both as opaque keys; TargetFromJob is what fills
// them from a job. Lane selects which queue the waiter joins when the
// link is full.
type Target struct {
	Hosts []string
	Link  string
	// SrcRSE and DstRSE are the Rucio endpoint names. Throughput caps
	// key on these, not on the host authority.
	SrcRSE string
	DstRSE string
	// Lane is the job's priority lane. An empty lane is normal, which
	// keeps a queue of lane-less waiters in arrival order.
	Lane msg.Lane
}

// TargetFromJob keys a job by its first source and its destination.
//
// The copy tries sources in order, so the first source is the one
// that occupies a slot. A later fallback is not claimed here. The
// source and the destination each take a host slot, unless they are
// the same authority, which takes one. The link is source, then
// destination.
func TargetFromJob(job *msg.TransferJob) (Target, error) {
	if job == nil {
		return Target{}, errors.New("limits: job is nil")
	}
	if len(job.Sources) == 0 {
		return Target{}, errors.New("limits: job has no source")
	}
	src, err := authority(job.Sources[0].URL)
	if err != nil {
		return Target{}, fmt.Errorf("limits: source: %w", err)
	}
	dst, err := authority(job.Destination.URL)
	if err != nil {
		return Target{}, fmt.Errorf("limits: destination: %w", err)
	}
	hosts := []string{src}
	if dst != src {
		hosts = append(hosts, dst)
	}
	return Target{
		Hosts:  hosts,
		Link:   src + " -> " + dst,
		SrcRSE: job.Sources[0].RSE,
		DstRSE: job.Destination.RSE,
		Lane:   job.Lane,
	}, nil
}

// authority is the per-host key: lowercase host, default port 443,
// IPv6 in brackets. https and davs are the only schemes a job may use,
// and both default to 443.
func authority(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u == nil || !u.IsAbs() {
		return "", errors.New("url must be absolute")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "davs" {
		return "", errors.New("scheme must be https or davs")
	}
	if u.User != nil {
		return "", errors.New("url must not include userinfo")
	}
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return "", errors.New("url is missing a host")
	}
	port := u.Port()
	if port == "" {
		port = "443"
	} else {
		n, conv := strconv.Atoi(port)
		if conv != nil || n < 1 || n > 65535 {
			return "", errors.New("url port is invalid")
		}
		port = strconv.Itoa(n)
	}
	return net.JoinHostPort(host, port), nil
}
