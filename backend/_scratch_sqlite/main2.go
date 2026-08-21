package main

import (
	"database/sql"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

func main2() {
	db, _ := sql.Open("sqlite", "file::memory:?cache=shared")
	defer db.Close()

	// A. scan space-format into time.Time
	var t time.Time
	err := db.QueryRow(`SELECT '2026-08-20 06:30:15'`).Scan(&t)
	fmt.Printf("A space fmt scan: %v err=%v\n", t, err)
	err = db.QueryRow(`SELECT CURRENT_TIMESTAMP`).Scan(&t)
	fmt.Printf("A2 current_timestamp scan: %v err=%v\n", t, err)

	// B. strftime with ms fraction + Z / offset
	var s string
	err = db.QueryRow(`SELECT strftime('%Y-%m-%d %H:%M', '2026-08-20T06:30:15.123Z')`).Scan(&s)
	fmt.Printf("B1 ms Z: %q err=%v\n", s, err)
	err = db.QueryRow(`SELECT strftime('%Y-%m-%d %H:%M', '2026-08-20T14:30:15.123+08:00')`).Scan(&s)
	fmt.Printf("B2 ms +08:00 (utc): %q err=%v\n", s, err)
	err = db.QueryRow(`SELECT strftime('%G-%V', substr('2026-08-20T14:30:15.123456789+08:00',1,19))`).Scan(&s)
	fmt.Printf("B3 iso via substr: %q err=%v\n", s, err)

	// C. VALUES column names + INSERT SELECT FROM VALUES + ON CONFLICT + RETURNING
	_, err = db.Exec(`CREATE TABLE u (a INTEGER, b TEXT, PRIMARY KEY(a,b))`)
	if err != nil { panic(err) }
	rows, err := db.Query(`INSERT INTO u (a, b) SELECT column1, column2 FROM (VALUES (1,'x'),(2,'y'),(1,'z')) WHERE true ON CONFLICT (a,b) DO NOTHING RETURNING a, b`)
	if err != nil { panic(err) }
	for rows.Next() { var a int; var b string; _ = rows.Scan(&a,&b); fmt.Printf("C inserted: %d %s\n", a, b) }
	rows.Close()

	// D. UPDATE ... WHERE id = (SELECT ... LIMIT 1) RETURNING
	var id int
	err = db.QueryRow(`UPDATE u SET b='q' WHERE a = (SELECT a FROM u WHERE b='y' ORDER BY a LIMIT 1) RETURNING a`).Scan(&id)
	fmt.Printf("D claim-style update: id=%d err=%v\n", id, err)

	// E. bool IS TRUE / IS FALSE, IS NOT DISTINCT? 
	var n int
	err = db.QueryRow(`SELECT COUNT(*) FROM (SELECT 1 AS x UNION ALL SELECT NULL) WHERE x IS TRUE`).Scan(&n)
	fmt.Printf("E1 is true: %d err=%v\n", n, err)
	err = db.QueryRow(`SELECT 1 WHERE NULL IS NOT NULL`).Scan(&n)
	fmt.Printf("E2 is not null: err=%v\n", err)

	// F. json_type / json_remove / -> semantics
	err = db.QueryRow(`SELECT json_type('{"a":null}','$.a'), json_type('{"a":1}','$.a'), json_type('{}','$.a')`).Scan(&s, &s, &s)
	fmt.Printf("F1 err=%v\n", err)
	var v1, v2 sql.NullString
	err = db.QueryRow(`SELECT json_type('{"a":null}','$.a'), json_type('{}','$.a')`).Scan(&v1, &v2)
	fmt.Printf("F2: %v %v err=%v\n", v1, v2, err)
	err = db.QueryRow(`SELECT json_remove('{"a":1,"b":2}','$.a','$.b')`).Scan(&s)
	fmt.Printf("F3 json_remove multi: %s err=%v\n", s, err)
	err = db.QueryRow(`SELECT '{"a":null}' -> 'a', '{"a":{"x":1}}' -> 'a', '{"a":"txt"}' ->> 'a'`).Scan(&v1, &v2, &s)
	fmt.Printf("F4 arrow: %v %v %v err=%v\n", v1, v2, s, err)

	// G. multi-arg min/max
	err = db.QueryRow(`SELECT min(3,1,2), max('2026-01-01','2025-12-31')`).Scan(&n, &s)
	fmt.Printf("G min/max: %d %s err=%v\n", n, s, err)

	// H. julianday on substr
	var jd float64
	err = db.QueryRow(`SELECT julianday(substr('2026-08-20T14:30:15.123456789+08:00',1,19)) - julianday('2026-08-20T06:00:00')`).Scan(&jd)
	fmt.Printf("H julianday: %f err=%v\n", jd, err)

	// I. UNION ALL grouped constants + NULL cols
	err = db.QueryRow(`SELECT x, y FROM (SELECT 1 AS g, NULL AS x, COUNT(*) AS y FROM u UNION ALL SELECT 0, b, COUNT(*) FROM u GROUP BY b) LIMIT 1`).Scan(&v1, &n)
	fmt.Printf("I union: %v %d err=%v\n", v1, n, err)

	// J. CAST AS REAL of json text
	err = db.QueryRow(`SELECT CAST('{"a":1}'->>'a' AS REAL) + 1.5`).Scan(&jd)
	fmt.Printf("J cast: %f err=%v\n", jd, err)

	// K. RETURNING with expr on boolean col, ON CONFLICT partial index
	_, err = db.Exec(`CREATE TABLE p (id INTEGER PRIMARY KEY, x INTEGER, d TEXT)`)
	if err != nil { panic(err) }
	_, err = db.Exec(`CREATE UNIQUE INDEX pux ON p(x) WHERE d IS NULL`)
	if err != nil { panic(err) }
	_, err = db.Exec(`INSERT INTO p (x, d) VALUES (1, NULL) ON CONFLICT (x) WHERE d IS NULL DO UPDATE SET x = EXCLUDED.x`)
	fmt.Printf("K partial upsert: err=%v\n", err)

	// L. NULLS LAST
	err = db.QueryRow(`SELECT a FROM u ORDER BY b DESC NULLS LAST LIMIT 1`).Scan(&n)
	fmt.Printf("L nulls last: %d err=%v\n", n, err)
}
