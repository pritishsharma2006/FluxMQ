package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/pritishsharma2006/FluxMQ/internal/config"
)

func main() {
	cfg := config.RegisterFlags(flag.CommandLine)
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintf(os.Stderr, "unexpected argument: %q\n", flag.Arg(0))
		os.Exit(2)
	}
	if err := cfg.Validate(); err != nil {
		fmt.Fprintln(os.Stderr, "invalid configuration:", err)
		os.Exit(2)
	}
	fmt.Printf("FluxMQ configuration valid for %s (%s). Broker runtime is not implemented yet.\n", cfg.BrokerID, cfg.ListenAddr)
}
