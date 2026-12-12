package pipesqlite

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"
)

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()
	if _, err := lookupSqlite3(); err != nil {
		t.Skipf("sqlite3 not found: %v", err)
	}
	dir := t.TempDir()
	dsn := filepath.Join(dir, "test.db")
	db, err := sql.Open("pipe-sqlite", dsn)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func lookupSqlite3() (string, error) {
	if v := os.Getenv("SQLITE3"); v != "" {
		return v, nil
	}
	// Reuse same lookup as driver.
	return sqlite3Path(&dsnConfig{})
}

func TestPipeSQLiteBasic(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, age INTEGER)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	res, err := db.Exec(`INSERT INTO t(name, age) VALUES (?, ?)`, "alice", 30)
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	if lid, _ := res.LastInsertId(); lid != 1 {
		t.Errorf("LastInsertId = %d, want 1", lid)
	}
	if ra, _ := res.RowsAffected(); ra != 1 {
		t.Errorf("RowsAffected = %d, want 1", ra)
	}
	var name string
	var age int
	if err := db.QueryRow(`SELECT name, age FROM t WHERE id = ?`, 1).Scan(&name, &age); err != nil {
		t.Fatalf("QueryRow: %v", err)
	}
	if name != "alice" || age != 30 {
		t.Errorf("got %q %d, want alice 30", name, age)
	}
}

func TestPipeSQLiteEmptyResult(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE t (x INT)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	rows, err := db.Query(`SELECT * FROM t`)
	if err != nil {
		t.Fatalf("query empty: %v", err)
	}
	defer rows.Close()
	if rows.Next() {
		t.Error("expected no rows")
	}
}

func TestPipeSQLiteTransaction(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE t (x INT)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO t VALUES (1)`); err != nil {
		t.Fatalf("tx insert: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM t`).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 0 {
		t.Errorf("count after rollback = %d, want 0", n)
	}
	tx2, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin2: %v", err)
	}
	if _, err := tx2.Exec(`INSERT INTO t VALUES (2)`); err != nil {
		t.Fatalf("tx2 insert: %v", err)
	}
	if err := tx2.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM t`).Scan(&n); err != nil {
		t.Fatalf("count2: %v", err)
	}
	if n != 1 {
		t.Errorf("count after commit = %d, want 1", n)
	}
}

func TestPipeSQLiteError(t *testing.T) {
	db := openTestDB(t)
	_, err := db.Exec(`SELECT * FROM no_such_table`)
	if err == nil {
		t.Error("expected error for missing table")
	}
	// Connection should still work after error.
	if _, err := db.Exec(`CREATE TABLE t (x INT)`); err != nil {
		t.Fatalf("create after error: %v", err)
	}
}

func TestPipeSQLitePlaceholder(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`CREATE TABLE t (a TEXT, b INT)`); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO t VALUES (?, ?)`, "a'b", 42); err != nil {
		t.Fatalf("insert quoted: %v", err)
	}
	var a string
	var b int
	if err := db.QueryRow(`SELECT a, b FROM t`).Scan(&a, &b); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if a != "a'b" || b != 42 {
		t.Errorf("got %q %d, want a'b 42", a, b)
	}
}
