package main

import (
	"fmt"
	"os"

	"github.com/vdccc/forgejo-krunner/internal/job"
)

func main() {
	if len(os.Args) != 1 || job.Run(job.Root, os.Stdin, os.Stdout) != nil {
		// Command failures travel in frames. Keep transport diagnostics off
		// stdout and never include a potentially sensitive request or path.
		fmt.Fprintln(os.Stderr, "krunner-job: operation failed")
		os.Exit(1)
	}
}
