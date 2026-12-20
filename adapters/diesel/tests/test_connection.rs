#[cfg(test)]
mod tests {
    use polydb_diesel::{PolydbConnection, PolydbBackend};
    use polydb_diesel::prelude::*;
    use diesel::{Queryable, Insertable, RunQueryDsl};
    use diesel::dsl::sql;
    use diesel::sql_types::Integer;
    
    table! {
        test_users (id) {
            id -> Integer,
            username -> Text,
            email -> Text,
            is_active -> Bool,
        }
    }
    
    #[derive(Queryable, Debug, PartialEq)]
    struct User {
        id: i32,
        username: String,
        email: String,
        is_active: bool,
    }
    
    #[derive(Insertable, Debug)]
    #[diesel(table_name = test_users)]
    struct NewUser {
        username: String,
        email: String,
        is_active: bool,
    }
    
    fn get_test_db_url() -> String {
        std::env::var("DATABASE_URL")
            .unwrap_or_else(|_| "polydb://postgres:postgres@localhost:5432/polydb_test".to_string())
    }
    
    fn setup_test_table(conn: &mut PolydbConnection) -> Result<(), Box<dyn std::error::Error>> {
        conn.batch_execute(r#"
            DROP TABLE IF EXISTS test_users;
            CREATE TABLE test_users (
                id SERIAL PRIMARY KEY,
                username TEXT NOT NULL UNIQUE,
                email TEXT NOT NULL UNIQUE,
                is_active BOOLEAN NOT NULL DEFAULT true
            )
        "#)?;
        Ok(())
    }
    
    #[test]
    #[serial_test::serial]
    fn test_connection() {
        let url = get_test_db_url();
        let conn = PolydbConnection::establish(&url);
        assert!(conn.is_ok());
    }
    
    #[test]
    #[serial_test::serial]
    fn test_crud_operations() {
        let url = get_test_db_url();
        let mut conn = PolydbConnection::establish(&url).unwrap();
        setup_test_table(&mut conn).unwrap();
        
        // Insert
        let new_user = NewUser {
            username: "test_user".to_string(),
            email: "test@example.com".to_string(),
            is_active: true,
        };
        
        let inserted: User = diesel::insert_into(test_users::table)
            .values(&new_user)
            .returning(test_users::all_columns)
            .get_result(&mut conn)
            .unwrap();
        
        assert_eq!(inserted.username, "test_user");
        assert_eq!(inserted.email, "test@example.com");
        assert!(inserted.is_active);
        assert!(inserted.id > 0);
        
        // Query
        let users: Vec<User> = test_users::table
            .select(test_users::all_columns)
            .load(&mut conn)
            .unwrap();
        
        assert_eq!(users.len(), 1);
        assert_eq!(users[0], inserted);
        
        // Update
        diesel::update(test_users::table.filter(test_users::username.eq("test_user")))
            .set(test_users::is_active.eq(false))
            .execute(&mut conn)
            .unwrap();
        
        let updated: User = test_users::table
            .filter(test_users::username.eq("test_user"))
            .select(test_users::all_columns)
            .first(&mut conn)
            .unwrap();
        
        assert!(!updated.is_active);
        
        // Delete
        diesel::delete(test_users::table.filter(test_users::username.eq("test_user")))
            .execute(&mut conn)
            .unwrap();
        
        let count: i64 = test_users::table.count().first(&mut conn).unwrap();
        assert_eq!(count, 0);
    }
    
    #[test]
    #[serial_test::serial]
    fn test_transaction() {
        let url = get_test_db_url();
        let mut conn = PolydbConnection::establish(&url).unwrap();
        setup_test_table(&mut conn).unwrap();
        
        // Successful transaction
        conn.transaction::<_, diesel::result::Error, _>(|conn| {
            let new_user = NewUser {
                username: "tx_user1".to_string(),
                email: "tx1@example.com".to_string(),
                is_active: true,
            };
            
            diesel::insert_into(test_users::table)
                .values(&new_user)
                .execute(conn)?;
            
            Ok(())
        }).unwrap();
        
        let count: i64 = test_users::table.count().first(&mut conn).unwrap();
        assert_eq!(count, 1);
        
        // Rolled back transaction
        let result: Result<(), diesel::result::Error> = conn.transaction(|conn| {
            let new_user = NewUser {
                username: "tx_user2".to_string(),
                email: "tx2@example.com".to_string(),
                is_active: true,
            };
            
            diesel::insert_into(test_users::table)
                .values(&new_user)
                .execute(conn)?;
            
            // Force rollback
            Err(diesel::result::Error::RollbackTransaction)
        });
        
        assert!(result.is_err());
        
        let count: i64 = test_users::table.count().first(&mut conn).unwrap();
        assert_eq!(count, 1); // Still only 1 user
    }
    
    #[test]
    #[serial_test::serial]
    fn test_jsonb_operations() {
        let url = get_test_db_url();
        let mut conn = PolydbConnection::establish(&url).unwrap();
        
        conn.batch_execute(r#"
            DROP TABLE IF EXISTS test_json;
            CREATE TABLE test_json (
                id SERIAL PRIMARY KEY,
                data JSONB NOT NULL
            )
        "#).unwrap();
        
        table! {
            test_json (id) {
                id -> Integer,
                data -> Jsonb,
            }
        }
        
        #[derive(Queryable, Debug)]
        struct JsonRow {
            id: i32,
            data: serde_json::Value,
        }
        
        use crate::types::Jsonb;
        use diesel::dsl::sql;
        
        // Insert JSON
        let json_data = serde_json::json!({
            "name": "Test",
            "value": 42,
            "nested": { "key": "value" }
        });
        
        diesel::insert_into(test_json::table)
            .values(test_json::data.eq(sql::<Jsonb>(&format!("'{}'", json_data))))
            .execute(&mut conn)
            .unwrap();
        
        // Query JSON
        let rows: Vec<JsonRow> = test_json::table
            .select(test_json::all_columns)
            .load(&mut conn)
            .unwrap();
        
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].data["name"], "Test");
        assert_eq!(rows[0].data["value"], 42);
    }
}