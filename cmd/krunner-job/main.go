package main

import (
	"fmt"
	"os"

	"github.com/vdccc/forgejo-krunner/internal/job"
)

func main() {
	if len(os.Args) != 1 || job.Run(job.Root, os.Stdin, os.Stdout) != nil {
		// Even a path or a failed executable lookup may contain a step secret.
		fmt.Fprintln(os.Stderr, "krunner-job: operation failed")
		os.Exit(1)
	}
}
