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
