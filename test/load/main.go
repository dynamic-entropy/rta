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

// Command load is the concurrency study for one rta replica.
//
// It publishes jobs to a 3-node JetStream cluster and samples the
// agent and NATS. The agent must be built with -tags pprof; this
// command builds that binary itself. nats-node and store are child
// processes of run, re-execed from this same binary.
package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	switch os.Args[1] {
	case "run":
		os.Exit(runStudy(os.Args[2:]))
	case "scale":
		os.Exit(runScale(os.Args[2:]))
	case "capcost":
		os.Exit(runCapCost(os.Args[2:]))
	case "report":
		os.Exit(runReport(os.Args[2:]))
	case "nats-node":
		os.Exit(runNATSNode(os.Args[2:]))
	case "store":
		os.Exit(runStore(os.Args[2:]))
	case "-h", "-help", "--help":
		_, _ = fmt.Fprint(os.Stdout, usage)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n%s", os.Args[1], usage)
		os.Exit(2)
	}
}

const usage = `usage: load run [flags]
       load scale [flags]
       load capcost [flags]
       load report --in results.json --out REPORT.md
       load nats-node [flags]
       load store [flags]

load run publishes a concurrency ladder to a 3-node JetStream cluster
and samples one rta replica. load scale starts several replicas and
measures scale-up and SIGTERM drain. See test/load/README.md.
`
