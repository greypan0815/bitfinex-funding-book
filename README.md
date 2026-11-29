# bitfinex-funding-book

[English](#english) · [繁體中文](#繁體中文)

## English

A Go recorder for the **public Bitfinex Funding Book** (for example `fUSD`). It keeps an exact, sequence-checked copy of the aggregated book from the public WebSocket and writes one summary snapshot per minute to a sink you provide.

It was extracted from [Bit-Riches](https://www.bit-riches.com/?utm_source=github&utm_medium=referral&utm_campaign=oss&utm_content=bitfinex-funding-book), a non-custodial Bitfinex Funding automation service, where it records public market depth.

### What it does

- Connects only to `wss://api-pub.bitfinex.com/ws/2`. No API key, no authentication, no order submission.
- Subscribes to one funding `book` channel (P0/F0) with sequence numbers enabled (`SEQ_ALL`, flag 65536, documented as a BETA feature in the [WebSocket general protocol](https://docs.bitfinex.com/docs/ws-general)). Any gap, reorder, malformed frame or maintenance event clears the book and forces a fresh snapshot, so a stale book is never reported as current. The info codes 20051, 20060 and 20061 are the ones this library treats as a provider restart or maintenance; check the general protocol page for what Bitfinex says about them.
- Applies book updates by the rules on the [public books reference](https://docs.bitfinex.com/reference/ws-public-books): a snapshot first, then updates; for funding books an amount below zero is a bid and otherwise an ask (Bitfinex's wording for funding), a count of 0 removes the price level.
- Parses prices (rates), amounts and counts from the feed with `json.Number` and `math/big.Rat`, so they are never converted to `float64`; they are written to snapshots as decimal strings. Derived diagnostics such as `age_seconds` and `stale_after_seconds` are plain `float64` seconds. Rates are passed through unchanged and nothing is annualised. The books page states no unit for the rate; in our use the values are consistent with a daily fraction, which is why snapshots label them `daily_fraction` (our observation, not documented).
- Each minute it builds a snapshot: best offer/bid rate and period, totals, amount-weighted rate quantiles, depth near the best rate, depth by period, a bounded rate-by-period curve, imbalance and spread. Stale or disconnected captures carry no numbers.
- Bounded everywhere: message size, level count, queue length, retries, reconnect backoff and shutdown time.

It records public liquidity only. It is not a trading strategy and does not tell you what rate to lend at.

### Install

```sh
go get github.com/greypan0815/bitfinex-funding-book
```

Requires Go 1.21 or newer. The package name is `fundingbook`.

### Usage

```go
import fundingbook "github.com/greypan0815/bitfinex-funding-book"

cfg := fundingbook.DefaultConfig()                           // fUSD, depth 100
sink, err := fundingbook.NewMySQLSink(dsn, cfg.WriteTimeout) // or your own Sink
if err != nil { /* handle */ }
defer sink.Close()

service, err := fundingbook.New(cfg, sink)   // validates config; no network yet
if err != nil { /* handle */ }
go func() { _ = service.Run(ctx) }()         // blocking; one call per service

health := service.Health()                   // feed, sampling and writer status
snapshot, err := service.Capture()           // ad-hoc snapshot, not persisted
```

`Book`, `NewBook`, `Book.Feed` and `Book.Snapshot` can be used on their own if you only want the in-memory book. You then own the connection and must follow the same handshake `Service` uses, or `Feed` will reject the frames and clear the book:

1. Call `book.Connect()` for every new WebSocket connection. It starts a fresh book.
2. Send `{"event":"conf","flags":fundingbook.SequenceFlag}` to turn on sequence numbers.
3. Pass every received frame to `book.Feed(frame, time.Now())`. When the `conf` acknowledgement arrives with `status` `"OK"`, `Feed` returns the action `"subscribe"`: send `book.Subscription()` as the next message.
4. After the `subscribed` event, Bitfinex sends a snapshot and then updates; keep feeding every frame, including heartbeats. A `*fundingbook.ResyncError` from `Feed` means the book was cleared: close the connection and start again from step 1.
5. Call `book.Snapshot(time.Now(), false, 0)` to read the current state (arguments: capture time, periodic flag, dropped-snapshot count).

A sink is anything that implements:

```go
type Sink interface {
    Write(context.Context, Snapshot) error
}
```

A custom `Sink` must honour context cancellation. The MySQL sink expects a `funding_book_snapshots` table and never creates or migrates schema; [`schema.sql`](schema.sql) is a ready-to-use MySQL 8 definition.

### Examples

| Example | What it does |
| --- | --- |
| [`examples/stdout`](examples/stdout/main.go) | Records the live public book and prints one JSON snapshot per minute. No database needed. `go run ./examples/stdout -symbol fUSD` |

### Tests

```sh
go test ./...
go test -race ./...
```

The tests use synthetic frames, loopback WebSocket servers and a fake `database/sql` driver. They do not touch the live feed or a real database. Rates in test fixtures are made-up values, not market data.

### References

- [Bitfinex public books](https://docs.bitfinex.com/reference/ws-public-books)
- [Bitfinex WebSocket general protocol](https://docs.bitfinex.com/docs/ws-general)
- [bitfinex-funding-go](https://github.com/greypan0815/bitfinex-funding-go), a small client for public funding trades.

## 繁體中文

一個用 Go 寫的 **Bitfinex Funding Book（放貸掛單簿）公開資料記錄器**，例如 `fUSD`。它從公開 WebSocket 維護一份有序號檢查的完整聚合掛單簿，並每分鐘產生一筆摘要快照，寫到你指定的 sink。

這個套件取自 [Bit-Riches](https://www.bit-riches.com/?utm_source=github&utm_medium=referral&utm_campaign=oss&utm_content=bitfinex-funding-book) 的公開市場深度記錄模組。Bit-Riches 是一個不託管資金的 Bitfinex Funding 自動放貸服務。

### 功能

- 只連線 `wss://api-pub.bitfinex.com/ws/2`，不需要 API 金鑰、不驗證身分、不下單。
- 訂閱一個開啟序號的 Funding `book` 頻道（P0/F0）。序號旗標 `SEQ_ALL`（65536）在 [WebSocket 通用協定](https://docs.bitfinex.com/docs/ws-general)中標示為 BETA 功能。只要序號跳號、順序錯亂、訊息格式錯誤或遇到維護事件，就清空掛單簿並重新取得快照，不會把過期資料當成最新資料。info 代碼 20051、20060、20061 是本套件視為服務重啟或維護的代碼，Bitfinex 對它們的說明請見通用協定頁面。
- 依[公開 books 文件](https://docs.bitfinex.com/reference/ws-public-books)的規則更新掛單簿：先收到快照，再收到更新；Funding book 的 AMOUNT 小於 0 為 bid，否則為 ask（Bitfinex 對 funding 的說法），count 為 0 表示刪除該價位。
- 從行情來的價格（利率）、金額與筆數用 `json.Number` 與 `math/big.Rat` 解析，不會轉成 `float64`，寫入快照時是十進位字串。`age_seconds`、`stale_after_seconds` 這類衍生診斷欄位是 `float64` 秒數。利率原樣傳遞，不做年化。books 文件沒有標示利率單位；在我們的使用中數值與日利率的小數形式一致，所以快照標為 `daily_fraction`（這是我們的觀察，不是官方文件的說明）。
- 每分鐘產生快照：最佳 offer/bid 利率與天期、總量、依金額加權的利率分位數、最佳利率附近深度、各天期深度、有上限的利率-天期曲線、買賣失衡與價差。過期或斷線時的快照不帶數字。
- 訊息大小、掛單層數、佇列長度、重試、重連退避與關閉時間都有上限。

它只記錄公開流動性，不是交易策略，也不會告訴你該用什麼利率放貸。

### 安裝

```sh
go get github.com/greypan0815/bitfinex-funding-book
```

需要 Go 1.21 以上，套件名稱為 `fundingbook`。

### 使用方式與範例

程式碼範例請見上方 English 的 Usage 段落。最快的試用方式是不需要資料庫的範例：

```sh
go run ./examples/stdout -symbol fUSD
```

它會每分鐘把一筆 JSON 快照印到終端機。要寫入 MySQL 時，先用 [`schema.sql`](schema.sql) 建好 `funding_book_snapshots` 資料表，再使用 `NewMySQLSink`；本套件不會自動建立或遷移資料表。自訂的 `Sink` 必須遵守 context 取消。

若只想單獨使用記憶體中的 `Book`，連線要由你自己管理，並依序完成與 `Service` 相同的交握：每次新連線先呼叫 `book.Connect()`；送出 `{"event":"conf","flags":fundingbook.SequenceFlag}` 開啟序號；把每個收到的訊息交給 `book.Feed`，收到 `status` 為 `"OK"` 的 `conf` 回覆時 `Feed` 會回傳 `"subscribe"`，此時送出 `book.Subscription()`；之後會先收到快照再收到更新，所有訊息（包含心跳）都要交給 `Feed`；若 `Feed` 回傳 `*fundingbook.ResyncError`，代表掛單簿已清空，需關閉連線並從頭開始；最後用 `book.Snapshot(time.Now(), false, 0)` 讀取目前狀態。

### 測試

```sh
go test ./...
go test -race ./...
```

測試只使用合成訊息、本機 WebSocket 伺服器與假的 `database/sql` driver，不會連線到真實行情或資料庫。測試裡的利率是虛構數值，不是市場資料。

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[MIT](LICENSE) © 2026 Bit-Riches and Grey Pan
