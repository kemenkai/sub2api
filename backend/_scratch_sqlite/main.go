package main

import (
	"database/sql"
	"fmt"

	_ "modernc.org/sqlite"
)

func main() {
	db, _ := sql.Open("sqlite", "file::memory:?cache=shared")
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE groups (id INTEGER PRIMARY KEY, name TEXT, deleted_at TEXT)`); err != nil {
		fmt.Println("create groups err:", err)
	}
	if _, err := db.Exec(`INSERT INTO groups (name) VALUES ('a')`); err != nil {
		fmt.Println("insert err:", err)
	}
	var n int
	err := db.QueryRow(`SELECT COUNT(*) FROM groups g WHERE g.deleted_at IS NULL`).Scan(&n)
	fmt.Println("select groups alias:", n, err)
	err = db.QueryRow(`SELECT COUNT(*) FROM user_groups WHERE EXISTS (SELECT 1 FROM groups g WHERE g.id = 1)`).Scan(&n)
	fmt.Println("exists subquery:", n, err)
}
