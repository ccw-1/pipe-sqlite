# Changelog

## [1.0.0] - 2026-12-12

- `database/sql` driver over `sqlite3 --json` pipes, one child per `Conn` with sentinel framing
- `?` and named `:name`/`@name`/`$name` via `sql.Named` with correct `''` handling
- `json` (default) and `quote` (`_mode=quote`) transports, `readQuoteRow` for embedded newlines
- `X'...'` blob round-trip, `time.Time` as RFC3339Nano, `driver.Valuer` support
- `Exec`/`Query`/`QueryRow`/`Prepare` (per-Conn cache), `Begin`/`Commit`/`Rollback`, `Ping`/`Close`
- `NextResultSet` for multi-statement `Query`, `Backup` via `VACUUM INTO`, `Pragma` helper
- `Rows`/`Result`/`Tx`/`Pinger`/`Connector`, `RowsColumnType*`, `*SQLError` with `MarshalJSON`/`StderrJSON`
- Per-statement `stderr` capture, two-line write to avoid batch suppression, column-order preservation
- Pools for `json`/`quote` buffers, `example/main.go` from `~/go-dev/db.go`
