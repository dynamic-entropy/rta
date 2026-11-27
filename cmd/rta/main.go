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

// Command rta is the Rucio transfer agent.
//
// This skeleton reports its version. Configuration, signal handling, and
// the agent run loop land with later changes.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
)

// version is set with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("rta", flag.ContinueOnError)
	fs.SetOutput(stderr)
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		if err := fprintf(stderr, "unexpected argument %q\nusage: rta --version\n", fs.Arg(0)); err != nil {
			return 1
		}
		return 2
	}
	if *showVersion {
		if err := fprintf(stdout, "%s\n", version); err != nil {
			return 1
		}
		return 0
	}
	if err := fprintf(stderr, "rta %s\nusage: rta --version\n", version); err != nil {
		return 1
	}
	return 2
}

func fprintf(w io.Writer, format string, args ...any) error {
	_, err := fmt.Fprintf(w, format, args...)
	return err
}
