package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"

	"inodequay/internal/lanes"
)

func inspection(args []string) int {
	flags := flag.NewFlagSet("inodequay inspect", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	var dir, partitions string
	flags.StringVar(&dir, "data", "var", "existing service data directory")
	flags.StringVar(&partitions, "partitions", "", "comma-delimited partition names (default scans receipt names)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "unexpected inspection argument")
		return 2
	}
	var names []string
	if partitions != "" {
		names = strings.Split(partitions, ",")
		for i := range names {
			names[i] = strings.TrimSpace(names[i])
		}
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	result, err := lanes.InspectRoot(ctx, dir, names)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	good := true
	for _, p := range result {
		good = good && p.Complete
	}
	out := struct {
		Complete   bool                  `json:"complete"`
		Partitions []lanes.DiskPartition `json:"partitions"`
	}{Complete: good, Partitions: result}
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if !good {
		return 1
	}
	return 0
}
