package pipesqlite

import (
	"database/sql"
	"testing"
)

func BenchmarkPipeQuery(b *testing.B) {
	db, _ := sql.Open("pipe-sqlite", "/tmp/bench.db")
	db.Exec("CREATE TABLE IF NOT EXISTS t(a INT, b TEXT)")
	db.Exec("DELETE FROM t")
	for i:=0;i<100;i++ { db.Exec("INSERT INTO t VALUES (?,?)", i, "x") }
	b.ResetTimer()
	for i:=0;i<b.N;i++ {
		rows, _ := db.Query("SELECT * FROM t LIMIT 10")
		for rows.Next() {
			var a int; var s string; rows.Scan(&a,&s)
		}
		rows.Close()
	}
}

func BenchmarkPipeExec(b *testing.B) {
	db, _ := sql.Open("pipe-sqlite", "/tmp/bench2.db")
	db.Exec("CREATE TABLE IF NOT EXISTS t(a INT)")
	b.ResetTimer()
	for i:=0;i<b.N;i++ {
		db.Exec("INSERT INTO t VALUES (?)", i)
	}
}
