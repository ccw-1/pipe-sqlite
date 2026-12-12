# pipe-sqlite

A `database/sql` driver that runs the `sqlite3` command as a child process and talks to it over stdio pipes.

Each `database/sql` connection spawns one `sqlite3` process. The process stays alive for the lifetime of the connection. Queries use `--json` (or `--quote` for blobs) and a sentinel `SELECT` to frame responses. The approach follows `go-recordio/v2/example-cobol-pipe/gocal.go`: sustained stdio pipes, not one process per query.

No CGO is involved. The only runtime requirement is that `sqlite3` is on `PATH` or named by the DSN or by `SQLITE3`.

- Module: `github.com/ccw-1/pipe-sqlite`
- Driver names: `pipe-sqlite` and `sqlite3` (alias)
- Version: `1.0.0` — stable API
- License: MIT

## Install

```
go get github.com/ccw-1/pipe-sqlite
```

`sqlite3` must be on `PATH`. On z/OS: `zopen install sqlite`.

## Usage

`example/main.go` (from `~/go-dev/db.go`):

```go
package main

import (
    "database/sql"
    "fmt"
    "log"

    _ "github.com/ccw-1/pipe-sqlite"
)

type Contact struct {
    ID    int64
    Name  string
    Phone string
    Email string
}

func main() {
    db, err := sql.Open("pipe-sqlite", "contacts.db")
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    if _, err := db.Exec("PRAGMA foreign_keys = ON"); err != nil {
        log.Fatal(err)
    }
    if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS contacts (
        id    INTEGER PRIMARY KEY,
        name  TEXT NOT NULL,
        phone TEXT NOT NULL,
        email TEXT
    )`); err != nil {
        log.Fatal(err)
    }
    res, err := db.Exec("INSERT INTO contacts (name, phone, email) VALUES (?, ?, ?)",
        "Alice Ng", "555-0101", "alice@example.com")
    if err != nil {
        log.Fatal(err)
    }
    id, _ := res.LastInsertId()
    fmt.Println("inserted id:", id)

    tx, err := db.Begin()
    if err != nil {
        log.Fatal(err)
    }
    stmt, err := tx.Prepare("INSERT INTO contacts (name, phone, email) VALUES (?, ?, ?)")
    if err != nil {
        log.Fatal(err)
    }
    for _, c := range []Contact{
        {Name: "Bob Ferraro", Phone: "555-0143", Email: "bob@example.com"},
        {Name: "Carol Whitfield", Phone: "555-0188", Email: "carol@example.com"},
    } {
        if _, err := stmt.Exec(c.Name, c.Phone, c.Email); err != nil {
            tx.Rollback()
            log.Fatal(err)
        }
    }
    stmt.Close()
    if err := tx.Commit(); err != nil {
        log.Fatal(err)
    }

    rows, err := db.Query("SELECT id, name, phone FROM contacts ORDER BY name")
    if err != nil {
        log.Fatal(err)
    }
    for rows.Next() {
        var c Contact
        if err := rows.Scan(&c.ID, &c.Name, &c.Phone); err != nil {
            log.Fatal(err)
        }
        fmt.Printf("%d  %-24s %s\n", c.ID, c.Name, c.Phone)
    }
    rows.Close()

    var count int
    if err := db.QueryRow("SELECT count(*) FROM contacts").Scan(&count); err != nil {
        log.Fatal(err)
    }
    fmt.Println("contacts:", count)

    var name string
    err = db.QueryRow("SELECT name FROM contacts WHERE id = ?", 99).Scan(&name)
    if err == sql.ErrNoRows {
        fmt.Println("no contact with id 99")
    }
    var phone string
    if err := db.QueryRow("SELECT phone FROM contacts WHERE name = ?", "Bob Ferraro").Scan(&phone); err != nil {
        log.Fatal(err)
    }
    fmt.Println("Bob Ferraro:", phone)

    res, _ = db.Exec("UPDATE contacts SET phone = ? WHERE name = ?", "555-0199", "Alice Ng")
    n, _ := res.RowsAffected()
    fmt.Println("updated:", n)
    res, _ = db.Exec("DELETE FROM contacts WHERE name = 'Carol Whitfield'")
    n, _ = res.RowsAffected()
    fmt.Println("deleted:", n)

    var version string
    db.QueryRow("SELECT sqlite_version()").Scan(&version)
    fmt.Println("SQLite version:", version)
}
```

```
go run ./example
```

`?` and `:name`/`@name`/`$name` (via `sql.Named`) are handled.

## DSN

```
file:/tmp/app.db
/tmp/app.db
:memory:
file::memory:?cache=shared
file:/tmp/app.db?mode=ro
file:/tmp/app.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)
file:/tmp/app.db?_sqlite3=/opt/sqlite3/bin/sqlite3
file:/tmp/app.db?_mode=quote
```

| Parameter | Meaning |
|---|---|
| `_sqlite3` | Path to `sqlite3` binary. Overrides `SQLITE3` env and `PATH`. |
| `_pragma` | Repeatable. `PRAGMA` run after open. |
| `_mode` | `json` (default) or `quote` (blob-safe). |
| `mode` | `ro` for read-only. |
| `cache`, `psow`, `immutable` | Forwarded via SQLite URI. |

## Behavior

- `Exec` sentinel `__pipe_exec__` gives `RowsAffected`/`LastInsertId`, `Query` sentinel `__pipe_query__`, `Begin`/`Commit`/`Rollback` via Exec, `Ping` as `SELECT 1`, `Close` via `.quit` with 2s `Kill` fallback.
- Errors from `stderr` as `*SQLError` (`Kind`/`Message`, `MarshalJSON`), also via `StderrJSON(err)`.
- Blobs: `quote` mode as `X'hex'`, `json` mode needs `hex(col)`.

## Testing

```
make test
SQLITE3=/usr/bin/sqlite3 go test ./...
```

## License

MIT, see `LICENSE`. Copyright (c) 2026 CW Cheung.
