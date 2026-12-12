# pipe-sqlite design

## Goal

A `database/sql` driver that uses the `sqlite3` CLI over stdio pipes, not CGO and not a native Go engine. The driver spawns `sqlite3` once per connection and keeps it alive. Queries are framed with a JSON sentinel. The pattern is `go-recordio/v2/example-cobol-pipe/gocal.go`: `SpawnWork` with `Cmd.StdinPipe`/`StdoutPipe`/`StderrPipe`, goroutines copying `Stdin` chan to the pipe and `Scanner` lines from the pipes to `Stdout`/`Stderr` chans, and `Wait` at close.

## Architecture

```
database/sql
  -> driver.Driver (pipeSQLiteDriver)
    -> driver.Connector (dsnConnector)
      -> driver.Conn (pipeConn)
        -> exec.Cmd{sqlite3 --json|quote file}
           stdin  <- pipeConn.mu + write(sql + sentinel)
           stdout -> json.Decoder or readQuoteRow
           stderr -> errBuf
```

One `pipeConn` owns one `exec.Cmd`. `pipeConn.mu` serializes statements. Each `Conn` has a per-Conn `Prepare` cache.

### Transport

`sqlite3 --json file` prints each `SELECT` as one JSON array (`[{"id":1}]`), zero-row selects print nothing, errors go to `stderr`. Alternative transport is `--quote` (`1,'a''b',X'0102',NULL`) via `readQuoteRow`, which handles embedded newlines and is used when `?_mode=quote` for blob round-trip.

No CLI flag gives a reliable delimiter, so a sentinel `SELECT` is appended after every user statement:

- Exec: `SELECT '__pipe_exec__' AS _m, changes() AS _c, last_insert_rowid() AS _r`
- Query: `SELECT '__pipe_query__' AS _m`

The driver reads arrays/lines until it sees `_m`. User SQL and sentinel are sent as two separate lines to avoid batch suppression on error.

### Stderr

`stderr` is plain text (`Parse/Runtime error near line N:`) even with `--json`. It is drained per statement into `*SQLError` (`Kind`/`Message`/`Raw`, `MarshalJSON`) and via `StderrJSON`.

### Placeholder substitution

`?` and named `:name`/`@name`/`$name` (via `sql.Named`) are replaced outside `''` literals with SQLite literals (`NULL`, `X'hex'`, RFC3339Nano). `countPlaceholders` validates counts.

### DSN

`net/url` parsed, keys `_sqlite3`, `_mode` (`json`/`quote`), `_pragma` (repeatable), `mode`/`cache` etc. passed through as SQLite URI. `SQLITE3` env overrides `PATH`.

### Features

- `Exec`/`Query`/`Prepare`/`Begin`/`Commit`/`Rollback`/`Ping`/`Close`, `NextResultSet` multi-statement, `Backup` via `VACUUM INTO`, `Pragma` helper
- `RowsColumnType*` inferred from first row, `*SQLError`, DSN `?` and named
- Pools for `json`/`quote` buffers, header handling for column names in quote mode

### z/OS

`zopen` `sqlite3` 3.48.0 behaves identically to host 3.46.1 for `--json` and line errors.

## Testing

`go test ./...` needs `sqlite3` (skips with `lookPath`). Each `sql.Open` uses a temp file.
