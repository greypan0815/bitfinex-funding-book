# bitfinex-funding-book

A Go recorder for the **public Bitfinex Funding Book** (for example `fUSD`). It keeps an exact, sequence-checked copy of the aggregated book from the public WebSocket and writes one summary snapshot per minute to a sink you provide.

Extracted from [Bit-Riches](https://www.bit-riches.com/), a non-custodial Bitfinex Funding automation service, where it records public market depth.

## What it does

- Connects only to `wss://api-pub.bitfinex.com/ws/2`. No API key, no authentication, no order submission.
- Subscribes to one funding `book` channel (P0/F0) with sequence numbers enabled. Any gap, reorder, malformed frame or maintenance event clears the book and forces a fresh snapshot, so a stale book is never reported as current.
- Parses numbers with `json.Number` and `math/big.Rat`, never `float64`. Rates stay in Bitfinex's daily-fraction unit; nothing is annualised.
- Each minute it builds a snapshot: best offer/bid rate and period, totals, amount-weighted rate quantiles, depth near the best rate, depth by period, a bounded rate-by-period curve, imbalance and spread. Stale or disconnected captures carry no numbers.
- Bounded everywhere: message size, level count, queue length, retries, reconnect backoff and shutdown time.

It records public liquidity only. It is not a trading strategy and does not tell you what rate to lend at.

## Usage

```go
cfg := fundingbook.DefaultConfig()           // fUSD, depth 100
sink, err := fundingbook.NewMySQLSink(dsn, cfg.WriteTimeout) // or your own Sink
if err != nil { /* handle */ }
defer sink.Close()

service, err := fundingbook.New(cfg, sink)   // validates config; no network yet
if err != nil { /* handle */ }
go func() { _ = service.Run(ctx) }()         // blocking; one call per service

health := service.Health()                   // feed, sampling and writer status
snapshot, err := service.Capture()           // ad-hoc snapshot, not persisted
```

`Book`, `NewBook`, `Book.Feed` and `Book.Snapshot` can be used on their own if you only want the in-memory book.

The MySQL sink expects a `funding_book_snapshots` table and never creates or migrates schema. A custom `Sink` must honour context cancellation.

## Tests

```sh
go test ./...
go test -race ./...
```

The tests use synthetic frames, loopback WebSocket servers and a fake `database/sql` driver. They do not touch the live feed or a real database.

## References

- [Bitfinex public books](https://docs.bitfinex.com/reference/ws-public-books)
- [Bitfinex WebSocket general protocol](https://docs.bitfinex.com/docs/ws-general)

## License

MIT
