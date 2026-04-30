package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ryanata/ledger-go/internal/outbox"
)

func main() {
	dsn := flag.String("dsn", os.Getenv("PG_DSN"), "Postgres DSN")
	mode := flag.String("mode", "poll", "wal | poll")
	pollInterval := flag.Duration("poll-interval", 100*time.Millisecond, "poll interval (poll mode)")
	slot := flag.String("slot", "ledger_outbox", "logical replication slot name (wal mode)")
	pub := flag.String("publication", "ledger_outbox_pub", "publication name (wal mode)")
	flag.Parse()
	if *dsn == "" {
		log.Fatal("missing -dsn or PG_DSN")
	}

	ctx, cancel := context.WithCancel(context.Background())
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	go func() { <-stop; cancel() }()

	switch *mode {
	case "poll":
		if err := outbox.RunPoll(ctx, *dsn, *pollInterval, fmt.Println); err != nil && ctx.Err() == nil {
			log.Fatalf("poll relay: %v", err)
		}
	case "wal":
		if err := outbox.RunWAL(ctx, *dsn, *slot, *pub, fmt.Println); err != nil && ctx.Err() == nil {
			log.Fatalf("wal relay: %v", err)
		}
	default:
		log.Fatalf("unknown mode %q (use wal|poll)", *mode)
	}
}
