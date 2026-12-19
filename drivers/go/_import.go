// Package polydb provides a PostgreSQL-compatible driver for PolyDB.
// Import this package to register the driver with database/sql.
//
// Usage:
//
//	import (
//	    "database/sql"
//	    _ "github.com/polydb/polydb-go"
//	)
//
//	func main() {
//	    db, err := sql.Open("polydb", "postgres://user:pass@localhost:5432/dbname")
//	    if err != nil {
//	        log.Fatal(err)
//	    }
//	    defer db.Close()
//	}
package polydb

import (
	"database/sql"
)

func init() {
	sql.Register("polydb", &Driver{})
}