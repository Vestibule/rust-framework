//! A model's primary key, which may span one column or several columns.

use std::fmt;

use super::{Column, Model};
use crate::db::{Direction, Expr, Order};

/// A [`Model`]'s primary key: either a single column or a composite key of several columns.
///
/// `Meta::key` holds a `Key<M>`. Queries match rows by key through [`Key::expr`], which returns
/// the column for a single-column key or a SQL row value `(col1, col2, ...)` for a composite key.
pub struct Key<M: Model> {
    table: &'static str,
    columns: &'static [&'static str],
    get: fn(&M) -> M::Key,
    column: Option<Column<M, M::Key>>,
}

impl<M: Model> Clone for Key<M> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<M: Model> Copy for Key<M> {}

impl<M: Model> fmt::Debug for Key<M> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_tuple("Key").field(&self.columns).finish()
    }
}

impl<M: Model> Key<M> {
    /// Constructs a single-column key.
    #[doc(hidden)]
    pub const fn __single(
        table: &'static str,
        columns: &'static [&'static str],
        column: Column<M, M::Key>,
        get: fn(&M) -> M::Key,
    ) -> Self {
        Self {
            table,
            columns,
            get,
            column: Some(column),
        }
    }

    /// Constructs a composite key spanning several columns.
    #[doc(hidden)]
    pub const fn __composite(table: &'static str, columns: &'static [&'static str], get: fn(&M) -> M::Key) -> Self {
        Self {
            table,
            columns,
            get,
            column: None,
        }
    }

    /// Returns the names of the key's columns, in field order.
    #[must_use]
    pub const fn columns(&self) -> &'static [&'static str] {
        self.columns
    }

    /// Returns whether the key spans more than one column.
    #[must_use]
    pub const fn is_composite(&self) -> bool {
        self.columns.len() > 1
    }

    /// Returns the column's name when the key has one column, or `None` for a composite key.
    #[must_use]
    pub const fn single_name(&self) -> Option<&'static str> {
        match self.columns {
            [name] => Some(name),
            _ => None,
        }
    }

    /// Returns the single key [`Column`], or `None` for a composite key.
    #[must_use]
    pub const fn as_column(&self) -> Option<Column<M, M::Key>> {
        self.column
    }

    /// Returns the single key [`Column`].
    ///
    /// # Panics
    ///
    /// Panics (or fails at compile time in a `const` context) when the model has a composite key.
    #[must_use]
    pub const fn column(&self) -> Column<M, M::Key> {
        match self.column {
            Some(column) => column,
            None => panic!("this operation requires a model with a single-column primary key"),
        }
    }

    /// Returns the model's key value.
    #[must_use]
    pub fn get(&self, model: &M) -> M::Key {
        (self.get)(model)
    }

    /// Returns an expression for the key, qualified with the model's table: a single column or a
    /// SQL row value `(table.col1, table.col2, ...)`.
    #[must_use]
    pub fn expr(&self) -> Expr {
        match self.columns {
            [column] => Expr::qualified(self.table, column),
            columns => Expr::__row(
                columns
                    .iter()
                    .map(|column| Expr::qualified(self.table, column))
                    .collect(),
            ),
        }
    }

    /// Returns an `ORDER BY` item for each key column, in `direction`.
    #[must_use]
    pub(crate) fn orders(&self, direction: Direction) -> Vec<Order> {
        self.columns
            .iter()
            .map(|column| Expr::qualified(self.table, column).order(direction))
            .collect()
    }

    /// Returns each key column's name and JSON value for database testing assertions.
    #[doc(hidden)]
    #[must_use]
    pub fn __json_columns(&self, model: &M) -> serde_json::Map<String, serde_json::Value> {
        match self.columns {
            [name] => {
                let value = serde_json::to_value(self.get(model)).expect("a model's key serializes");
                serde_json::Map::from_iter([((*name).to_owned(), value)])
            }
            names => {
                let mut columns = serde_json::Map::with_capacity(names.len());
                for name in names {
                    let field = M::META
                        .columns
                        .iter()
                        .find(|field| field.name == *name)
                        .expect("a key column is in `META.columns`");
                    let value = (field.value)(model)
                        .to_json_value()
                        .expect("a model's key column serializes");
                    columns.insert((*name).to_owned(), value);
                }
                columns
            }
        }
    }
}
