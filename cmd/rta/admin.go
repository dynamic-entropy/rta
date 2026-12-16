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

package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"strings"
	"time"

	"github.com/dynamic-entropy/rta/internal/config"
	"github.com/dynamic-entropy/rta/internal/queue/jetstream"
)

func runAdmin(args []string, stdout, stderr io.Writer, environ []string) int {
	if len(args) == 0 {
		if err := fprintf(stderr, "%s", adminUsage); err != nil {
			return 1
		}
		return 2
	}
	switch args[0] {
	case "init":
		return runAdminInit(args[1:], stdout, stderr, environ)
	case "-h", "-help", "--help":
		if err := fprintf(stderr, "%s", adminUsage); err != nil {
			return 1
		}
		return 0
	default:
		if err := fprintf(stderr, "unknown command %q\n%s", args[0], adminUsage); err != nil {
			return 1
		}
		return 2
	}
}

func runAdminInit(args []string, stdout, stderr io.Writer, environ []string) int {
	fs := flag.NewFlagSet("rta admin init", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		if err := fprintf(stderr, "%s", adminUsage); err != nil {
			return
		}
	}
	path := fs.String("config", "", "YAML configuration file")
	apply := fs.Bool("apply", false, "update objects that differ from the config")
	var vos voFlags
	fs.Var(&vos, "vo", "Rucio VO; repeat for each rucio-<vo> results consumer")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		if err := fprintf(stderr, "unexpected argument %q\n%s", fs.Arg(0), adminUsage); err != nil {
			return 1
		}
		return 2
	}
	file := strings.TrimSpace(*path)
	if file == "" {
		file = strings.TrimSpace(environValue(environ, "RTA_CONFIG"))
	}
	cfg, err := config.LoadFile(file, environ)
	if err != nil {
		if ferr := fprintf(stderr, "%s\n", err); ferr != nil {
			return 1
		}
		return 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	report, err := jetstream.Init(ctx, cfg, jetstream.Options{Apply: *apply, VOs: []string(vos)})
	if text := report.String(); text != "" {
		if ferr := fprintf(stdout, "%s", text); ferr != nil {
			return 1
		}
	}
	if err != nil {
		if ferr := fprintf(stderr, "%s\n", err); ferr != nil {
			return 1
		}
		return 1
	}
	if report.NeedsApply() {
		return 1
	}
	return 0
}

// voFlags collects repeated --vo values in order.
type voFlags []string

func (v *voFlags) String() string {
	if v == nil {
		return ""
	}
	return strings.Join(*v, ",")
}

func (v *voFlags) Set(value string) error {
	if strings.TrimSpace(value) == "" {
		return errors.New("must not be empty")
	}
	*v = append(*v, value)
	return nil
}
