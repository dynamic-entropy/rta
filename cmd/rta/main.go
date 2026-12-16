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
// rta run fetches jobs and drives third-party copies. rta config check
// loads configuration. rta admin init provisions JetStream.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/dynamic-entropy/rta/internal/config"
)

// version is set with -ldflags "-X main.version=...".
var version = "dev"

const (
	rootUsage  = "usage: rta --version\n       rta run [--config path]\n       rta config check [--config path]\n       rta admin init [--config path] [--apply] [--vo name]\n"
	runUsage   = "usage: rta run [--config path]\n"
	checkUsage = "usage: rta config check [--config path]\n"
	adminUsage = "usage: rta admin init [--config path] [--apply] [--vo name]\n"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	return runWith(args, stdout, stderr, os.Environ())
}

func runWith(args []string, stdout, stderr io.Writer, environ []string) int {
	if len(args) > 0 && args[0] == "run" {
		return runRun(args[1:], stdout, stderr, environ)
	}
	if len(args) > 0 && args[0] == "config" {
		return runConfig(args[1:], stdout, stderr, environ)
	}
	if len(args) > 0 && args[0] == "admin" {
		return runAdmin(args[1:], stdout, stderr, environ)
	}
	fs := flag.NewFlagSet("rta", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		if err := fprintf(stderr, "%s", rootUsage); err != nil {
			return
		}
	}
	showVersion := fs.Bool("version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		if err := fprintf(stderr, "unexpected argument %q\n%s", fs.Arg(0), rootUsage); err != nil {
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
	if err := fprintf(stderr, "rta %s\n%s", version, rootUsage); err != nil {
		return 1
	}
	return 2
}

func runConfig(args []string, stdout, stderr io.Writer, environ []string) int {
	if len(args) == 0 {
		if err := fprintf(stderr, "%s", checkUsage); err != nil {
			return 1
		}
		return 2
	}
	switch args[0] {
	case "check":
		return runConfigCheck(args[1:], stdout, stderr, environ)
	case "-h", "-help", "--help":
		if err := fprintf(stderr, "%s", checkUsage); err != nil {
			return 1
		}
		return 0
	default:
		if err := fprintf(stderr, "unknown command %q\n%s", args[0], checkUsage); err != nil {
			return 1
		}
		return 2
	}
}

func runConfigCheck(args []string, stdout, stderr io.Writer, environ []string) int {
	fs := flag.NewFlagSet("rta config check", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		if err := fprintf(stderr, "%s", checkUsage); err != nil {
			return
		}
	}
	path := fs.String("config", "", "YAML configuration file")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		if err := fprintf(stderr, "unexpected argument %q\n%s", fs.Arg(0), checkUsage); err != nil {
			return 1
		}
		return 2
	}
	file := strings.TrimSpace(*path)
	if file == "" {
		file = strings.TrimSpace(environValue(environ, "RTA_CONFIG"))
	}
	if _, err := config.LoadFile(file, environ); err != nil {
		if ferr := fprintf(stderr, "%s\n", err); ferr != nil {
			return 1
		}
		return 1
	}
	if err := fprintf(stdout, "config ok\n"); err != nil {
		return 1
	}
	return 0
}

func environValue(environ []string, key string) string {
	var found string
	for _, entry := range environ {
		k, v, ok := strings.Cut(entry, "=")
		if ok && k == key {
			found = v
		}
	}
	return found
}

func fprintf(w io.Writer, format string, args ...any) error {
	_, err := fmt.Fprintf(w, format, args...)
	return err
}
