package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/devmarkpro/omagrive/daemon/internal/version"
)

func main() {
	showVersion := flag.Bool("version", false, "print daemon version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Printf("omagdrive-daemon %s\n", version.Version)
		return
	}

	fmt.Fprintln(os.Stderr, "omagdrive-daemon: M0 scaffold (sync and FUSE mount land in M1)")
	os.Exit(1)
}
