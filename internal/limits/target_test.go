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
	"testing"

	"github.com/dynamic-entropy/rta/internal/msg"
)

func TestTargetFromJob(t *testing.T) {
	job := &msg.TransferJob{
		Sources: []msg.Endpoint{
			{URL: "davs://SE1.Example/atlas/file"},
			{URL: "davs://se9.example/unused"},
		},
		Destination: msg.Endpoint{URL: "https://se2.example:8443/atlas/file"},
	}
	got, err := TargetFromJob(job)
	if err != nil {
		t.Fatal(err)
	}
	if got.Link != "se1.example:443 -> se2.example:8443" {
		t.Fatalf("link %q", got.Link)
	}
	if len(got.Hosts) != 2 || got.Hosts[0] != "se1.example:443" || got.Hosts[1] != "se2.example:8443" {
		t.Fatalf("hosts %v", got.Hosts)
	}

	same := &msg.TransferJob{
		Sources:     []msg.Endpoint{{URL: "davs://se1.example:443/a"}},
		Destination: msg.Endpoint{URL: "https://se1.example/b"},
	}
	got, err = TargetFromJob(same)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Hosts) != 1 || got.Hosts[0] != "se1.example:443" {
		t.Fatalf("same host %v", got.Hosts)
	}

	v6 := &msg.TransferJob{
		Sources:     []msg.Endpoint{{URL: "davs://[2001:DB8::1]/a"}},
		Destination: msg.Endpoint{URL: "davs://[2001:db8::2]:9443/b"},
	}
	got, err = TargetFromJob(v6)
	if err != nil {
		t.Fatal(err)
	}
	if got.Link != "[2001:db8::1]:443 -> [2001:db8::2]:9443" {
		t.Fatalf("ipv6 link %q", got.Link)
	}
}

func TestTargetFromJobRejects(t *testing.T) {
	if _, err := TargetFromJob(nil); err == nil {
		t.Fatal("nil job accepted")
	}
	if _, err := TargetFromJob(&msg.TransferJob{}); err == nil {
		t.Fatal("job with no source accepted")
	}
	bad := &msg.TransferJob{
		Sources:     []msg.Endpoint{{URL: "http://se1.example/a"}},
		Destination: msg.Endpoint{URL: "davs://se2.example/b"},
	}
	if _, err := TargetFromJob(bad); err == nil {
		t.Fatal("http source accepted")
	}
	user := &msg.TransferJob{
		Sources:     []msg.Endpoint{{URL: "davs://alice@se1.example/a"}},
		Destination: msg.Endpoint{URL: "davs://se2.example/b"},
	}
	if _, err := TargetFromJob(user); err == nil {
		t.Fatal("userinfo accepted")
	}
	if _, err := authority("://missing"); err == nil {
		t.Fatal("relative url accepted")
	}
}
