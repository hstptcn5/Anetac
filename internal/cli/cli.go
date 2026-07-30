package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/hstptcn5/Anetac/internal/app"
	"github.com/hstptcn5/Anetac/internal/config"
	"github.com/hstptcn5/Anetac/internal/model"
	"github.com/hstptcn5/Anetac/internal/store/sqlite"
)

type Build struct {
	Version, Commit, Date string
}

func Run(args []string, in io.Reader, out, errOut io.Writer, build Build) int {
	if len(args) == 0 {
		usage(errOut)
		return 2
	}
	var err error
	switch args[0] {
	case "version":
		fmt.Fprintf(out, "anetac %s\ncommit: %s\nbuilt: %s\n", build.Version, build.Commit, build.Date)
	case "init":
		err = initSchema(args[1:], out)
	case "validate":
		err = validate(args[1:], out)
	case "doctor":
		err = doctor(args[1:], out)
	case "serve":
		err = serve(args[1:], out, errOut, build)
	case "events":
		err = events(args[1:], in, out)
	case "help", "-h", "--help":
		usage(out)
	default:
		err = fmt.Errorf("unknown command %q", args[0])
	}
	if err != nil {
		fmt.Fprintln(errOut, "error:", err)
		return 1
	}
	return 0
}

func initSchema(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("init", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	dbPath := fs.String("db", "", "SQLite database path")
	busy := fs.Duration("busy-timeout", 5*time.Second, "SQLite busy timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dbPath == "" {
		return errors.New("--db is required")
	}
	store, err := sqlite.Open(*dbPath, *busy)
	if err != nil {
		return err
	}
	defer store.Close()
	version, err := store.Initialize(context.Background(), time.Now().UTC())
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Anetac schema is ready at version %d.\n", version)
	return nil
}

func validate(args []string, out io.Writer) error {
	path, err := configFlag("validate", args)
	if err != nil {
		return err
	}
	if _, err := config.Load(path); err != nil {
		return err
	}
	fmt.Fprintln(out, "Configuration is valid.")
	return nil
}

func doctor(args []string, out io.Writer) error {
	path, err := configFlag("doctor", args)
	if err != nil {
		return err
	}
	cfg, err := config.Load(path)
	if err != nil {
		return err
	}
	fmt.Fprintln(out, "PASS configuration")
	store, err := sqlite.Open(cfg.Database.Path, cfg.Database.BusyTimeout.Duration)
	if err != nil {
		return fmt.Errorf("database accessibility: %w", err)
	}
	defer store.Close()
	fmt.Fprintln(out, "PASS database accessibility")
	if err := store.ValidateSchema(context.Background()); err != nil {
		return err
	}
	fmt.Fprintf(out, "PASS schema version %d, required tables and indexes\n", sqlite.CurrentSchemaVersion)
	fmt.Fprintln(out, "PASS SQLite foreign keys")
	fmt.Fprintln(out, "PASS destination URLs and lease/timeout invariant")
	fmt.Fprintln(out, "PASS operational bind safety")
	fmt.Fprintln(out, "Doctor found no problems. No webhook was sent.")
	return nil
}

func serve(args []string, out, errOut io.Writer, build Build) error {
	path, err := configFlag("serve", args)
	if err != nil {
		return err
	}
	cfg, err := config.Load(path)
	if err != nil {
		return err
	}
	logger, err := loggerFor(cfg, errOut)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	instanceID := instanceID()
	fmt.Fprintf(out, "Starting Anetac %s as %s\n", build.Version, instanceID)
	return (app.Service{Config: cfg, Version: build.Version, InstanceID: instanceID, Logger: logger}).Run(ctx)
}

func events(args []string, in io.Reader, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("events requires list, show, replay, or purge")
	}
	switch args[0] {
	case "list":
		return eventsList(args[1:], out)
	case "show":
		return eventsShow(args[1:], out)
	case "replay":
		return eventsReplay(args[1:], in, out)
	case "purge":
		return eventsPurge(args[1:], out)
	default:
		return fmt.Errorf("unknown events command %q", args[0])
	}
}

func eventsList(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("events list", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	configPath := fs.String("config", "", "configuration path")
	status := fs.String("status", "", "event status")
	destination := fs.String("destination", "", "destination alias")
	topic := fs.String("topic", "", "event topic")
	limit := fs.Int("limit", 50, "maximum rows")
	asJSON := fs.Bool("json", false, "JSON output")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, store, err := openConfigured(*configPath)
	if err != nil {
		return err
	}
	_ = cfg
	defer store.Close()
	list, err := store.List(context.Background(), model.Filter{
		Status: *status, Destination: *destination, Topic: *topic, Limit: *limit,
	})
	if err != nil {
		return err
	}
	for i := range list {
		list[i].Payload = nil
	}
	if *asJSON {
		return writeJSON(out, list)
	}
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tSTATUS\tDESTINATION\tTOPIC\tGEN\tATTEMPTS\tAVAILABLE")
	for _, event := range list {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%d\t%s\n", event.ID, event.Status,
			event.Destination, event.Topic, event.Generation, event.Attempts,
			time.UnixMilli(event.AvailableAtMS).UTC().Format(time.RFC3339))
	}
	return tw.Flush()
}

func eventsShow(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("events show", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	configPath := fs.String("config", "", "configuration path")
	includePayload := fs.Bool("include-payload", false, "include event payload")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 || *configPath == "" {
		return errors.New("usage: anetac events show --config FILE [--include-payload] EVENT_ID")
	}
	_, store, err := openConfigured(*configPath)
	if err != nil {
		return err
	}
	defer store.Close()
	event, err := store.Get(context.Background(), fs.Arg(0))
	if err != nil {
		return err
	}
	if !*includePayload {
		event.Payload = nil
	}
	history, err := store.History(context.Background(), event.ID)
	if err != nil {
		return err
	}
	return writeJSON(out, map[string]any{"event": event, "history": history})
}

func eventsReplay(args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("events replay", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	configPath := fs.String("config", "", "configuration path")
	yes := fs.Bool("yes", false, "confirm replay")
	asJSON := fs.Bool("json", false, "JSON output")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 || *configPath == "" {
		return errors.New("usage: anetac events replay --config FILE [--yes] [--json] EVENT_ID")
	}
	_, store, err := openConfigured(*configPath)
	if err != nil {
		return err
	}
	defer store.Close()
	current, err := store.Get(context.Background(), fs.Arg(0))
	if err != nil {
		return err
	}
	if current.Status == model.StatusDelivered && !*yes {
		fmt.Fprintf(out, "Replay delivered event %s as a new generation? [y/N] ", current.ID)
		answer, _ := bufio.NewReader(in).ReadString('\n')
		if strings.ToLower(strings.TrimSpace(answer)) != "y" {
			return errors.New("replay cancelled")
		}
	}
	event, err := store.Replay(context.Background(), current.ID, time.Now().UTC())
	if err != nil {
		return err
	}
	if *asJSON {
		event.Payload = nil
		return writeJSON(out, event)
	}
	fmt.Fprintf(out, "Replayed %s as generation %d (delivery ID %s).\n",
		event.ID, event.Generation, event.DeliveryID())
	return nil
}

func eventsPurge(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("events purge", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	configPath := fs.String("config", "", "configuration path")
	status := fs.String("status", "", "delivered or dead")
	before := fs.Duration("before", 0, "age threshold, for example 720h")
	yes := fs.Bool("yes", false, "execute purge")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *configPath == "" || *before <= 0 {
		return errors.New("--config and a positive --before are required")
	}
	_, store, err := openConfigured(*configPath)
	if err != nil {
		return err
	}
	defer store.Close()
	count, err := store.Purge(context.Background(), *status, time.Now().UTC().Add(-*before), *yes)
	if err != nil {
		return err
	}
	if !*yes {
		fmt.Fprintf(out, "Dry run: %d %s events would be purged. Add --yes to execute.\n", count, *status)
	} else {
		fmt.Fprintf(out, "Purged %d %s events.\n", count, *status)
	}
	return nil
}

func openConfigured(path string) (config.Config, *sqlite.Store, error) {
	if path == "" {
		return config.Config{}, nil, errors.New("--config is required")
	}
	cfg, err := config.Load(path)
	if err != nil {
		return cfg, nil, err
	}
	store, err := sqlite.Open(cfg.Database.Path, cfg.Database.BusyTimeout.Duration)
	if err != nil {
		return cfg, nil, err
	}
	if err := store.ValidateSchema(context.Background()); err != nil {
		store.Close()
		return cfg, nil, err
	}
	return cfg, store, nil
}

func configFlag(name string, args []string) (string, error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	path := fs.String("config", "", "configuration path")
	if err := fs.Parse(args); err != nil {
		return "", err
	}
	if *path == "" {
		return "", errors.New("--config is required")
	}
	return *path, nil
}

func loggerFor(cfg config.Config, out io.Writer) (*slog.Logger, error) {
	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.Logging.Level)); err != nil {
		return nil, err
	}
	options := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	if cfg.Logging.Format == "json" {
		handler = slog.NewJSONHandler(out, options)
	} else {
		handler = slog.NewTextHandler(out, options)
	}
	return slog.New(handler), nil
}

func instanceID() string {
	host, _ := os.Hostname()
	return strings.TrimSpace(host) + "-" + strconv.Itoa(os.Getpid()) + "-" +
		strconv.FormatInt(time.Now().UnixNano(), 36)
}

func writeJSON(out io.Writer, value any) error {
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func usage(out io.Writer) {
	fmt.Fprintln(out, `Anetac — Reliable events out of your database.

Usage:
  anetac version
  anetac init --db FILE
  anetac validate --config FILE
  anetac doctor --config FILE
  anetac serve --config FILE
  anetac events list --config FILE [filters]
  anetac events show --config FILE EVENT_ID
  anetac events replay --config FILE EVENT_ID
  anetac events purge --config FILE --status delivered|dead --before DURATION [--yes]`)
}
