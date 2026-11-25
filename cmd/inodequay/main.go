package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"inodequay/internal/control"
	"inodequay/internal/ingress"
	"inodequay/internal/lanes"
	"inodequay/internal/observe"
)

func main() {
	os.Exit(exitCode(os.Args[1:]))
}

func exitCode(args []string) int {
	if len(args) == 1 {
		switch args[0] {
		case "version", "--version":
			fmt.Fprintln(os.Stdout, version)
			return 0
		case "help", "-h", "--help":
			usage(os.Stdout)
			return 0
		}
	}
	if len(args) > 0 && args[0] == "inspect" {
		return inspection(args[1:])
	}
	if len(args) == 0 || args[0] != "serve" {
		usage(os.Stderr)
		return 2
	}
	cfg, err := parse(args[1:], os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := serve(ctx, cfg); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func usage(output *os.File) {
	fmt.Fprintln(output, "Usage: inodequay serve [flags] | inodequay inspect [flags] | inodequay version")
	fmt.Fprintln(output, "Run inodequay serve -h to see service settings.")
}

type announcement struct {
	Event      string          `json:"event"`
	Address    string          `json:"address"`
	Version    string          `json:"version"`
	Process    observe.Process `json:"process"`
	Partitions []string        `json:"partitions"`
}

func serve(ctx context.Context, cfg config) error {
	level, err := cfg.level()
	if err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	run, err := newRunID()
	if err != nil {
		return err
	}
	group, err := lanes.OpenGroup(cfg.DataDir, cfg.Partitions, lanes.Config{
		Queue: cfg.Queue, EventRetention: cfg.EventRetention,
	})
	if err != nil {
		return err
	}
	reader := observe.New(group, run)
	manager, err := control.New(group, cfg.Operations)
	if err != nil {
		return closeOnStartError(group, cfg, err)
	}
	api, err := ingress.New(group, reader, manager, ingress.Config{
		MaxPerPartition: cfg.HTTPPerPartition, MaxObservers: cfg.HTTPObservers, Logger: log,
	})
	if err != nil {
		return closeOnStartError(group, cfg, err)
	}
	server, err := api.HTTP(cfg.Listen)
	if err != nil {
		return closeOnStartError(group, cfg, err)
	}
	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return closeOnStartError(group, cfg, err)
	}
	defer listener.Close()
	if err := json.NewEncoder(os.Stdout).Encode(announcement{
		Event: "listening", Address: listener.Addr().String(), Version: version,
		Process: reader.Process(), Partitions: group.Names(),
	}); err != nil {
		return closeOnStartError(group, cfg, fmt.Errorf("report listener: %w", err))
	}
	done := make(chan error, 1)
	go func() {
		done <- server.Serve(listener)
	}()
	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-done:
		if errors.Is(serveErr, http.ErrServerClosed) {
			serveErr = nil
		}
	}
	api.Stop()
	shutdown, cancel := context.WithTimeout(context.Background(), cfg.grace())
	defer cancel()
	storageClosed := make(chan error, 1)
	go func() {
		storageClosed <- group.Close(shutdown)
	}()
	httpErr := server.Shutdown(shutdown)
	if httpErr != nil {
		httpErr = errors.Join(httpErr, server.Close())
	}
	return errors.Join(serveErr, httpErr, <-storageClosed)
}

func newRunID() (string, error) {
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(token[:]), nil
}

func closeOnStartError(group *lanes.Group, cfg config, err error) error {
	ctx, cancel := context.WithTimeout(context.Background(), cfg.grace())
	defer cancel()
	return errors.Join(err, group.Close(ctx))
}
