//! Diesel Expression Methods for PolyDB
//!
//! Provides PolyDB-specific expression methods and operators.

use diesel::expression::AsExpression;
use diesel::sql_types::*;
use crate::backend::PolydbBackend;

// PostGIS-like operators for vector operations (if needed)
#[cfg(feature = "vector")]
mod vector_ops {
    use super::*;
    use diesel::expression::operators::*;
    
    // Vector similarity operators
    // <-> L2 distance
    // <#> Inner product
    // <=> Cosine distance
}

// JSONB operators
mod jsonb_ops {
    use super::*;
    use diesel::expression::operators::*;
    
    // ->> Get JSON object field as text
    // -> Get JSON object field as JSON
    // @> Contains
    // <@ Contained by
    // ? Key exists
    // ?| Any key exists
    // ?& All keys exist
}

// Array operators
mod array_ops {
    use super::*;
    use diesel::expression::operators::*;
    
    // && Overlaps
    // @> Contains
    // <@ Contained by
    // || Concatenate
}

// Full-text search operators
mod tsvector_ops {
    use super::*;
    use diesel::expression::operators::*;
    
    // @@ Match
    // @@ Plainto_tsquery
    // @@ Phraseto_tsquery
    // @@ Websearch_to_tsquery
}

// UUID functions
mod uuid_funcs {
    use super::*;
    use diesel::expression::functions::*;
    
    // gen_random_uuid()
    // uuid_generate_v4()
}

// Custom expression methods trait
pub trait PolydbExpressionMethods: Sized {
    /// JSONB extraction: column->>'key'
    fn jsonb_extract_text<T>(self, key: T) -> JsonbExtractText<Self, T>
    where
        T: AsExpression<Text>,
        Self: AsExpression<Jsonb>,
    {
        JsonbExtractText::new(self, key)
    }
    
    /// JSONB extraction: column->'key'
    fn jsonb_extract<T>(self, key: T) -> JsonbExtract<Self, T>
    where
        T: AsExpression<Text>,
        Self: AsExpression<Jsonb>,
    {
        JsonbExtract::new(self, key)
    }
    
    /// JSONB contains: column @> value
    fn jsonb_contains<T>(self, other: T) -> JsonbContains<Self, T>
    where
        T: AsExpression<Jsonb>,
        Self: AsExpression<Jsonb>,
    {
        JsonbContains::new(self, other)
    }
    
    /// Array contains: column @> value
    fn array_contains<T>(self, other: T) -> ArrayContains<Self, T>
    where
        T: AsExpression<Array<Self::Element>>,
        Self: AsExpression<Array<Self::Element>>,
    {
        ArrayContains::new(self, other)
    }
    
    /// Array overlap: column && value
    fn array_overlaps<T>(self, other: T) -> ArrayOverlaps<Self, T>
    where
        T: AsExpression<Array<Self::Element>>,
        Self: AsExpression<Array<Self::Element>>,
    {
        ArrayOverlaps::new(self, other)
    }
}

// Implement for all expressions
impl<T> PolydbExpressionMethods for T {}

// JSONB extract as text (->>)
diesel::infix_operator!(JsonbExtractText, " ->> ", Jsonb);
diesel::infix_operator!(JsonbExtract, " -> ", Jsonb);
diesel::infix_operator!(JsonbContains, " @> ", Bool);
diesel::infix_operator!(ArrayContains, " @> ", Bool);
diesel::infix_operator!(ArrayOverlaps, " && ", Bool);

// Full-text search
diesel::infix_operator!(TsMatch, " @@ ", Bool);

// UUID generation function
diesel::sql_function! {
    fn gen_random_uuid() -> Uuid;
}

diesel::sql_function! {
    fn uuid_generate_v4() -> Uuid;
}

// Current timestamp functions
diesel::sql_function! {
    fn now() -> Timestamptz;
}

diesel::sql_function! {
    fn current_timestamp() -> Timestamptz;
}

diesel::sql_function! {
    fn current_date() -> Date;
}

diesel::sql_function! {
    fn current_time() -> Time;
}

#[cfg(test)]
mod tests {
    use super::*;
    use diesel::prelude::*;
    
    table! {
        users (id) {
            id -> Integer,
            data -> Jsonb,
            tags -> Array<Text>,
        }
    }
    
    #[test]
    fn test_jsonb_operators() {
        use crate::types::Jsonb;
        
        // These should compile with Diesel
        let _ = users::data.jsonb_extract_text("name");
        let _ = users::data.jsonb_extract("name");
        let _ = users::data.jsonb_contains(diesel::dsl::sql::<Jsonb>("'{\"name\": \"test\"}'"));
    }
    
    #[test]
    fn test_array_operators() {
        let _ = users::tags.array_contains(vec!["tag1", "tag2"]);
        let _ = users::tags.array_overlaps(vec!["tag1"]);
    }
}