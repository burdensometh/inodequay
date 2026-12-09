package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"inodequay/internal/control"
	"inodequay/internal/ingress"
	"inodequay/internal/lanes"
	"inodequay/internal/spool"
)

const version = "1.0.0"

type config struct {
	Listen           string   `json:"listen"`
	DataDir          string   `json:"data_dir"`
	Partitions       []string `json:"partitions"`
	Queue            int      `json:"queue"`
	EventRetention   int      `json:"event_retention"`
	Operations       int      `json:"operations"`
	HTTPPerPartition int      `json:"http_per_partition"`
	HTTPObservers    int      `json:"http_observers"`
	ShutdownMS       int      `json:"shutdown_ms"`
	LogLevel         string   `json:"log_level"`
}

func defaults() config {
	return config{
		Listen:           "127.0.0.1:8041",
		DataDir:          "var",
		Partitions:       []string{"north", "south"},
		Queue:            64,
		EventRetention:   256,
		Operations:       256,
		HTTPPerPartition: 16,
		HTTPObservers:    16,
		ShutdownMS:       8000,
		LogLevel:         "info",
	}
}

func parse(args []string, output io.Writer) (config, error) {
	cfg := defaults()
	var configPath, partitions string
	flags := flag.NewFlagSet("inodequay serve", flag.ContinueOnError)
	flags.SetOutput(output)
	flags.StringVar(&configPath, "config", "", "path to service JSON configuration")
	flags.StringVar(&cfg.Listen, "listen", cfg.Listen, "numeric loopback listen address")
	flags.StringVar(&cfg.DataDir, "data", cfg.DataDir, "owned data directory")
	flags.StringVar(&partitions, "partitions", strings.Join(cfg.Partitions, ","), "comma-delimited partition names")
	flags.IntVar(&cfg.Queue, "queue", cfg.Queue, "maximum waiting jobs per partition")
	flags.IntVar(&cfg.EventRetention, "events", cfg.EventRetention, "duty events retained per partition (durable across restart within the window)")
	flags.IntVar(&cfg.Operations, "operations", cfg.Operations, "operation history capacity")
	flags.IntVar(&cfg.HTTPPerPartition, "http-per-partition", cfg.HTTPPerPartition, "HTTP submissions admitted per partition")
	flags.IntVar(&cfg.HTTPObservers, "http-observers", cfg.HTTPObservers, "concurrent disk and wait observations")
	flags.IntVar(&cfg.ShutdownMS, "shutdown-ms", cfg.ShutdownMS, "shutdown grace period in milliseconds")
	flags.StringVar(&cfg.LogLevel, "log-level", cfg.LogLevel, "debug, info, warn, or error")
	if err := flags.Parse(args); err != nil {
		return config{}, err
	}
	if flags.NArg() != 0 {
		return config{}, fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	parsed := cfg
	if configPath != "" {
		var err error
		cfg, err = loadConfig(configPath)
		if err != nil {
			return config{}, err
		}
		flags.Visit(func(field *flag.Flag) {
			switch field.Name {
			case "listen":
				cfg.Listen = parsed.Listen
			case "data":
				cfg.DataDir = parsed.DataDir
			case "queue":
				cfg.Queue = parsed.Queue
			case "events":
				cfg.EventRetention = parsed.EventRetention
			case "operations":
				cfg.Operations = parsed.Operations
			case "http-per-partition":
				cfg.HTTPPerPartition = parsed.HTTPPerPartition
			case "http-observers":
				cfg.HTTPObservers = parsed.HTTPObservers
			case "shutdown-ms":
				cfg.ShutdownMS = parsed.ShutdownMS
			case "log-level":
				cfg.LogLevel = parsed.LogLevel
			}
		})
	}
	explicitPartitions := configPath == ""
	flags.Visit(func(field *flag.Flag) {
		if field.Name == "partitions" {
			explicitPartitions = true
		}
	})
	if explicitPartitions {
		cfg.Partitions = strings.Split(partitions, ",")
		for i := range cfg.Partitions {
			cfg.Partitions[i] = strings.TrimSpace(cfg.Partitions[i])
		}
	}
	return cfg, cfg.validate()
}

func loadConfig(path string) (config, error) {
	f, err := os.Open(path)
	if err != nil {
		return config{}, err
	}
	defer f.Close()
	const maxBytes = 64 << 10
	body, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return config{}, err
	}
	body = bytes.TrimSpace(body)
	if len(body) < 1 || len(body) > maxBytes || body[0] != '{' {
		return config{}, errors.New("expected a JSON configuration object within 64 KiB")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	cfg := defaults()
	if err := decoder.Decode(&cfg); err != nil {
		return config{}, fmt.Errorf("read config: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return config{}, errors.New("unexpected data after config object")
	}
	return cfg, nil
}

func (cfg config) validate() error {
	if err := ingress.ValidateListen(cfg.Listen); err != nil {
		return err
	}
	if strings.TrimSpace(cfg.DataDir) == "" {
		return errors.New("data directory is required")
	}
	if len(cfg.Partitions) == 0 || len(cfg.Partitions) > lanes.MaxPartitions {
		return fmt.Errorf("expected 1–%d partitions", lanes.MaxPartitions)
	}
	seen := make(map[string]bool)
	for _, name := range cfg.Partitions {
		if !spool.NameOK(name) || seen[name] {
			return fmt.Errorf("invalid or repeated partition name %q", name)
		}
		seen[name] = true
	}
	for _, field := range []struct {
		name            string
		value, min, max int
	}{
		{"queue", cfg.Queue, 1, 4096},
		{"event_retention", cfg.EventRetention, 8, 8192},
		{"operations", cfg.Operations, control.MinOperations, control.MaxOperations},
		{"http_per_partition", cfg.HTTPPerPartition, 1, 256},
		{"http_observers", cfg.HTTPObservers, 1, 256},
		{"shutdown_ms", cfg.ShutdownMS, 100, 60_000},
	} {
		if field.value < field.min || field.value > field.max {
			return fmt.Errorf("%s must be between %d and %d", field.name, field.min, field.max)
		}
	}
	_, err := cfg.level()
	return err
}

func (cfg config) level() (slog.Level, error) {
	switch cfg.LogLevel {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("unknown log level %q", cfg.LogLevel)
	}
}

func (cfg config) grace() time.Duration {
	return time.Duration(cfg.ShutdownMS) * time.Millisecond
}
