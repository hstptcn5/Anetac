package main

import (
	"os"

	"github.com/hstptcn5/Anetac/internal/cli"
)

var (
	version   = "dev"
	commit    = "unknown"
	buildDate = "unknown"
)

func main() {
	os.Exit(cli.Run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr, cli.Build{
		Version: version,
		Commit:  commit,
		Date:    buildDate,
	}))
}
