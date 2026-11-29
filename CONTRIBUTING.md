# Contributing

Thanks for helping. Issues and pull requests are welcome in English or Traditional Chinese.

## Before you open a pull request

1. Keep the change small and focused on one topic.
2. Run `gofmt -l .`, `go vet ./...` and `go test -race ./...`. All three must be clean.
3. Add or update a test when behaviour changes. Tests must not use the live Bitfinex feed or a real database; use synthetic frames, loopback servers or the fake driver.
4. If the change depends on Bitfinex API behaviour, link the [Bitfinex documentation](https://docs.bitfinex.com/) that supports it.

## Scope

This recorder stays focused on **public** Funding Book data. Pull requests that add authenticated channels, API key handling, order placement, rate recommendations or trading strategies are out of scope.

Please never include API keys, account data or screenshots of account balances in issues or pull requests.

## 貢獻指南（繁中）

歡迎用中文或英文開 Issue 或 PR。送 PR 前請保持變更單一主題，並確認 `gofmt -l .`、`go vet ./...`、`go test -race ./...` 都通過；行為改變時請補測試，測試不可連線到真實行情或資料庫。本套件只記錄公開的 Funding Book，需要 API 金鑰、下單、利率建議或交易策略的功能不在範圍內。請勿在 Issue 或 PR 中貼出 API 金鑰、帳戶資料或餘額截圖。
