// Command stdout records the public Funding Book and prints one JSON snapshot
// per minute to standard output instead of writing to a database. It needs no
// API key and no database.
//
//	go run ./examples/stdout -symbol fUSD
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"os/signal"
	"sync"

	fundingbook "github.com/greypan0815/bitfinex-funding-book"
)

// stdoutSink implements fundingbook.Sink. Writes are fast and local, so it
// does not need its own deadline, but it still honours cancellation.
type stdoutSink struct {
	mu  sync.Mutex
	enc *json.Encoder
}

func (s *stdoutSink) Write(ctx context.Context, snapshot fundingbook.Snapshot) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.enc.Encode(snapshot)
}

func main() {
	symbol := flag.String("symbol", "fUSD", "funding symbol, for example fUSD or fUST")
	flag.Parse()

	cfg := fundingbook.DefaultConfig()
	cfg.Symbol = *symbol

	sink := &stdoutSink{enc: json.NewEncoder(os.Stdout)}
	service, err := fundingbook.New(cfg, sink)
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := service.Run(ctx); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}
