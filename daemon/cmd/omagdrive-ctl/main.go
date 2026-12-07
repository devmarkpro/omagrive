package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/devmarkpro/omagrive/daemon/internal/version"
)

func main() {
	showVersion := flag.Bool("version", false, "print CLI version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Printf("omagdrive-ctl %s\n", version.Version)
		return
	}

	fmt.Fprintln(os.Stderr, "omagdrive-ctl: M0 scaffold (CLI subcommands land in M4)")
	os.Exit(1)
}
