//! SQL that SQLite keeps ready between runs. diesel's own `sql_query` is parsed again every time,
//! triggers included, which costs up to a third of the speed when history comes in.

use super::StoreError;
use diesel::prelude::*;
use diesel::query_builder::{AstPass, Query, QueryFragment, QueryId};
use diesel::query_dsl::methods::LoadQuery;
use diesel::sql_types::{BigInt, Binary, Nullable, Text};
use diesel::sqlite::{Sqlite, SqliteConnection};
use std::marker::PhantomData;

/// A value for a `?` in the SQL.
#[derive(Clone, Copy)]
pub(crate) enum Value<'a> {
    Number(Option<i64>),
    Text(Option<&'a str>),
    Bytes(Option<&'a [u8]>),
}

macro_rules! value_from {
    ($($from:ty => |$v:ident| $value:expr),+ $(,)?) => {
        $(impl<'a> From<$from> for Value<'a> { fn from($v: $from) -> Self { $value } })+
    };
}
value_from! {
    i64 => |v| Self::Number(Some(v)),
    Option<i64> => |v| Self::Number(v),
    bool => |v| Self::Number(Some(v.into())),
    &'a str => |v| Self::Text(Some(v)),
    &'a String => |v| Self::Text(Some(v)),
    Option<&'a str> => |v| Self::Text(v),
    Option<&'a [u8]> => |v| Self::Bytes(v),
}

/// `sql!(connection, "UPDATE … WHERE a = ?", a)` runs it and returns how many rows changed.
macro_rules! sql {
    ($c:expr, $text:expr $(, $value:expr)* $(,)?) => {
        $crate::engine::store::sql::run($c, $text, &[$($crate::engine::store::sql::Value::from($value)),*])
    };
}
/// `row!(connection, (BigInt, Text), "SELECT …", a)` returns the first row, if there is one.
macro_rules! row {
    ($c:expr, $types:ty, $text:expr $(, $value:expr)* $(,)?) => {
        $crate::engine::store::sql::rows::<$types, _>($c, $text, &[$($crate::engine::store::sql::Value::from($value)),*])
            .map(|rows| rows.into_iter().next())
    };
}
pub(crate) use {row, sql};

pub(crate) struct Sql<'a, Row> {
    text: &'a str,
    values: &'a [Value<'a>],
    row: PhantomData<Row>,
}

impl<Row> QueryFragment<Sqlite> for Sql<'_, Row> {
    fn walk_ast<'b>(&'b self, mut out: AstPass<'_, 'b, Sqlite>) -> QueryResult<()> {
        let mut values = self.values.iter();
        for (n, part) in self.text.split('?').enumerate() {
            if n > 0 {
                let missing = || diesel::result::Error::QueryBuilderError("a value is missing".into());
                match values.next().ok_or_else(missing)? {
                    Value::Number(v) => out.push_bind_param::<Nullable<BigInt>, _>(v)?,
                    Value::Text(v) => out.push_bind_param::<Nullable<Text>, _>(v)?,
                    Value::Bytes(v) => out.push_bind_param::<Nullable<Binary>, _>(v)?,
                }
            }
            out.push_sql(part);
        }
        Ok(())
    }
}

/// Without a static ID diesel looks the statement up by its text.
impl<Row> QueryId for Sql<'_, Row> {
    type QueryId = ();
    const HAS_STATIC_QUERY_ID: bool = false;
}

impl<Row> Query for Sql<'_, Row> {
    type SqlType = Row;
}

impl<Row> RunQueryDsl<SqliteConnection> for Sql<'_, Row> {}

pub(crate) fn run(c: &mut SqliteConnection, text: &str, values: &[Value]) -> Result<usize, StoreError> {
    Ok(Sql::<()> { text, values, row: PhantomData }.execute(c)?)
}

pub(crate) fn rows<Row, T>(c: &mut SqliteConnection, text: &str, values: &[Value]) -> Result<Vec<T>, StoreError>
where
    for<'q> Sql<'q, Row>: LoadQuery<'q, SqliteConnection, T>,
{
    Ok(Sql::<Row> { text, values, row: PhantomData }.load(c)?)
}