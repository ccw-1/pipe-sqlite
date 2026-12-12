package pipesqlite

import (
	"database/sql"
	"testing"
)

func TestNextResultSet(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec("CREATE TABLE t(a INT)"); err != nil {
		t.Fatal(err)
	}
	db.Exec("INSERT INTO t VALUES (1),(2),(3)")
	rows, err := db.Query("SELECT * FROM t WHERE a=1; SELECT * FROM t WHERE a=2")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var n int
	if rows.Next() {
		rows.Scan(&n)
		if n != 1 {
			t.Fatalf("first set got %d want 1", n)
		}
	}
	if !rows.NextResultSet() {
		t.Fatal("expected second result set")
	}
	if rows.Next() {
		rows.Scan(&n)
		if n != 2 {
			t.Fatalf("second set got %d want 2", n)
		}
	}
	if rows.NextResultSet() {
		t.Fatal("unexpected third set")
	}
}

func TestBackupHelper(t *testing.T) {
	db := openTestDB(t)
	db.Exec("CREATE TABLE t(a INT)")
	db.Exec("INSERT INTO t VALUES (1)")
	tmp := t.TempDir() + "/backup.db"
	if err := Backup(db, tmp); err != nil {
		t.Fatalf("backup: %v", err)
	}
	db2, _ := sql.Open("pipe-sqlite", tmp)
	var n int
	db2.QueryRow("SELECT count(*) FROM t").Scan(&n)
	if n != 1 {
		t.Fatalf("backup count %d want 1", n)
	}
	db2.Close()
}

func TestBlobQuoteMode(t *testing.T) {
	// json mode mangles blobs, quote mode does not
	db, _ := sql.Open("pipe-sqlite", t.TempDir()+"/blob.db?_mode=quote")
	db.Exec("CREATE TABLE t(b BLOB)")
	want := []byte{0x00, 0x01, 0xff}
	db.Exec("INSERT INTO t VALUES (?)", want)
	var got []byte
	db.QueryRow("SELECT b FROM t").Scan(&got)
	if string(got) != string(want) {
		t.Fatalf("blob got %x want %x", got, want)
	}
	db.Close()
}
