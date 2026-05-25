package main

import (
	"flag"
	"fmt"
	"log"
	"os"

	"github.com/sri/kafka-pool-go/internal/config"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	cfg := config.Default()
	flags := flag.NewFlagSet("kafka-bus", flag.ContinueOnError)
	flags.StringVar(&cfg.UnixSocketPath, "socket", cfg.UnixSocketPath, "Unix domain socket path for local gRPC ingress")
	flags.StringVar(&cfg.TCPAddress, "tcp", cfg.TCPAddress, "optional loopback TCP gRPC address")
	flags.StringVar(&cfg.MetricsAddress, "metrics", cfg.MetricsAddress, "Prometheus metrics listen address")
	flags.StringVar(&cfg.WALPath, "wal-path", cfg.WALPath, "local NVMe WAL directory")
	flags.IntVar(&cfg.ProducerCount, "producers", cfg.ProducerCount, "Kafka producers per bus process")

	if err := flags.Parse(args); err != nil {
		return err
	}
	if err := cfg.Validate(); err != nil {
		return err
	}

	log.Printf("kafka-bus config validated: socket=%s wal_path=%s producers=%d", cfg.UnixSocketPath, cfg.WALPath, cfg.ProducerCount)
	return fmt.Errorf("service startup is not implemented yet")
}
