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
	// Opens contacts.db, creating the file on first use.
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

	// Insert with placeholders, never with string formatting.
	res, err := db.Exec("INSERT INTO contacts (name, phone, email) VALUES (?, ?, ?)",
		"Alice Ng", "555-0101", "alice@example.com")
	if err != nil {
		log.Fatal(err)
	}
	id, _ := res.LastInsertId()
	fmt.Println("inserted id:", id)

	// Several inserts in one transaction.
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

	// Query many rows.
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
	if err := rows.Err(); err != nil {
		log.Fatal(err)
	}
	rows.Close()

	// Query one row.
	var count int
	if err := db.QueryRow("SELECT count(*) FROM contacts").Scan(&count); err != nil {
		log.Fatal(err)
	}
	fmt.Println("contacts:", count)

	// A row that doesn't exist.
	var name string
	err = db.QueryRow("SELECT name FROM contacts WHERE id = ?", 99).Scan(&name)
	if err == sql.ErrNoRows {
		fmt.Println("no contact with id 99")
	}

	// Look up a phone number by name.
	var phone string
	if err := db.QueryRow("SELECT phone FROM contacts WHERE name = ?", "Bob Ferraro").Scan(&phone); err != nil {
		log.Fatal(err)
	}
	fmt.Println("Bob Ferraro:", phone)

	// Update and delete.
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
