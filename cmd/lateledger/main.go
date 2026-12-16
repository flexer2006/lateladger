package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"

	"golang.org/x/sys/unix"

	"github.com/flexer2006/lateledger/internal/server"
)

const (
	exitCodeFailure   = 1
	stderrErrorFormat = "lateledger: %v\n"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, stderrErrorFormat, err)
		os.Exit(exitCodeFailure)
	}
}

func run(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), unix.SIGTERM, unix.SIGINT)
	defer stop()

	return server.RunCLI(ctx, args)
}
