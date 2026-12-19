//! Basic usage example for polydb-diesel

use polydb_diesel::{PolydbConnection, PolydbBackend};
use polydb_diesel::prelude::*;
use diesel::{Queryable, Insertable, AsChangeset, RunQueryDsl};
use diesel::dsl::sql;
use diesel::sql_types::Integer;

table! {
    users (id) {
        id -> Integer,
        username -> Text,
        email -> Text,
        is_active -> Bool,
        created_at -> Timestamptz,
    }
}

#[derive(Queryable, Debug)]
struct User {
    id: i32,
    username: String,
    email: String,
    is_active: bool,
    created_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Insertable, Debug)]
#[diesel(table_name = users)]
struct NewUser {
    username: String,
    email: String,
    is_active: bool,
}

#[derive(AsChangeset, Debug)]
#[diesel(table_name = users)]
struct UpdateUser {
    username: Option<String>,
    email: Option<String>,
    is_active: Option<bool>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Connect to PolyDB
    let database_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "polydb://postgres:postgres@localhost:5432/polydb".to_string());
    
    let mut conn = PolydbConnection::establish(&database_url)?;
    
    // Create table (in real app, use migrations)
    conn.batch_execute(r#"
        CREATE TABLE IF NOT EXISTS users (
            id SERIAL PRIMARY KEY,
            username TEXT NOT NULL UNIQUE,
            email TEXT NOT NULL UNIQUE,
            is_active BOOLEAN NOT NULL DEFAULT true,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
    "#)?;
    
    // Insert
    let new_user = NewUser {
        username: "john_doe".to_string(),
        email: "john@example.com".to_string(),
        is_active: true,
    };
    
    diesel::insert_into(users::table)
        .values(&new_user)
        .returning(users::all_columns)
        .get_result(&mut conn)?;
    
    // Query all
    let users_list = users::table
        .select(users::all_columns)
        .load::<User>(&mut conn)?;
    
    for user in &users_list {
        println!("User: {} ({})", user.username, user.email);
    }
    
    // Update
    diesel::update(users::table.filter(users::username.eq("john_doe")))
        .set(users::is_active.eq(false))
        .execute(&mut conn)?;
    
    // Delete
    diesel::delete(users::table.filter(users::username.eq("john_doe")))
        .execute(&mut conn)?;
    
    // Transaction
    conn.transaction::<_, diesel::result::Error, _>(|conn| {
        let new_user = NewUser {
            username: "jane_doe".to_string(),
            email: "jane@example.com".to_string(),
            is_active: true,
        };
        
        diesel::insert_into(users::table)
            .values(&new_user)
            .execute(conn)?;
        
        Ok(())
    })?;
    
    println!("All operations completed successfully!");
    Ok(())
}