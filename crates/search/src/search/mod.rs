//! `laravel::search`, which the `laravel-rust` package documents.

mod commands;
pub mod config;
mod engine;
mod engines;
mod filter;
mod index;
mod query;
mod semantic;
mod sync;

pub use self::commands::register as register_commands;
pub use self::engine::{Drivers, Engine, EngineDefinition, Engines, Hits, Ranking, Search, engines};
pub use self::filter::{Filter, Operator, Sort};
#[doc(hidden)]
pub use self::index::{
    __Checked, __Declared, __Document, __FieldType, __SearchText, __Values, __is_key, __is_text, __text,
};
pub use self::index::{Document, EMBEDDING_COLUMN, Field, Index, Kind, Text};
pub use self::query::Query;
#[doc(hidden)]
pub use self::sync::__Registration;
pub use self::sync::{IntoSync, check_registrations, listen, sync, without_syncing};

use crate::db::{Builder, BuilderInternals as _, Decode};
use crate::model::{Changes, Model};

/// A model whose rows a search can find, declared with `#[model(searchable)]`.
///
/// Every method has a default, so the implementation may be empty:
///
/// ```no_run
/// use laravel::model::model;
/// use laravel::search::Searchable;
///
/// #[model(searchable)]
/// pub struct Post {
///     pub id: i64,
///     #[search]
///     pub title: String,
///     #[search(filterable)]
///     pub published: bool,
/// }
///
/// impl Searchable for Post {}
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` is declared `#[model(searchable)]` but doesn't implement `Searchable`",
    label = "expected `impl Searchable for {Self}`",
    note = "add `impl laravel::search::Searchable for {Self} {{}}`, or remove `searchable` from `#[model(..)]`"
)]
pub trait Searchable: Model<Key: Decode> + __Declared {
    /// Narrow the query that decides which rows the index holds.
    ///
    /// Syncing and importing read rows through this query, and a search on the `database` engine
    /// starts from it. The index holds exactly the rows it returns, so a row that stops matching,
    /// such as a post that's unpublished, leaves the index when it syncs. The default returns the
    /// query unchanged, so the index holds every row.
    ///
    /// The query may also eager-load relations with `with`, which every search's results then
    /// hold.
    fn indexed(query: Builder<Self>) -> Builder<Self> {
        query
    }

    /// Whether an update with `changes` should sync the model.
    ///
    /// The default syncs when the update changes the key or a field marked `#[search(..)]`. A
    /// model whose [`indexed`](Self::indexed) filters its rows, that has a search document, or
    /// whose [`embedding_input`](Self::embedding_input) returns `Some`, syncs on every update,
    /// because Laravel can't tell which columns those read. An override decides on its own.
    #[must_use]
    fn needs_reindex(&self, changes: &Changes<Self>) -> bool {
        if Self::__DOCUMENT.is_some()
            || (Self::__DIMENSIONS.is_some() && self.embedding_input().is_some())
            || !Self::indexed(crate::model::__query::<Self>()).filters().is_empty()
        {
            return true;
        }

        changes.columns().any(|column| {
            column == Self::META.key.column().name() || Self::__FIELDS.iter().any(|field| field.name == column)
        })
    }

    /// The text that a sync embeds for this row, for a model that declares
    /// `#[model(searchable(embedding(dimensions = N)))]`.
    ///
    /// The default, `None`, embeds the fields that a search matches as text, joined with blank
    /// lines and skipping blank ones. Return `Some` to embed other text:
    ///
    /// ```no_run
    /// # use laravel::model::model;
    /// # use laravel::search::Searchable;
    /// # #[model(searchable(embedding(dimensions = 1536)))]
    /// # pub struct Recipe {
    /// #     pub id: i64,
    /// #     #[search]
    /// #     pub title: String,
    /// #     pub ingredients: String,
    /// # }
    /// impl Searchable for Recipe {
    ///     fn embedding_input(&self) -> Option<String> {
    ///         Some(format!("{}\n\nIngredients: {}", self.title, self.ingredients))
    ///     }
    /// }
    /// ```
    ///
    /// Blank text stores no embedding, so a semantic search doesn't find the row on the `database`
    /// engine. Laravel can't tell which columns your text reads, so a row whose `embedding_input`
    /// returns `Some` syncs on every update, unless [`needs_reindex`](Self::needs_reindex) is
    /// overridden.
    ///
    /// Laravel calls it only for a model that declares embeddings. A model without them ignores it,
    /// including when a search engine embeds its documents with its own model.
    #[must_use]
    fn embedding_input(&self) -> Option<String> {
        None
    }
}
