package main

import (
	"fmt"
	"io"
)

// Release builds set these values through linker flags.
var (
	version   = "dev"
	commit    = "unknown"
	buildDate = "unknown"
)

func runVersion(args []string, out io.Writer) error {
	if len(args) != 0 {
		return fmt.Errorf("usage: etsdb version")
	}
	_, err := fmt.Fprintf(out, "etsdb %s (commit %s, built %s)\n", version, commit, buildDate)
	return err
}
