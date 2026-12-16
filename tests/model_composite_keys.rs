use std::fmt;
use std::sync::Mutex;
use std::time::Duration;

use crate::support::{queue::create_table as create_jobs_table, statements};
use futures_util::TryStreamExt;
use laravel::config::database::ConnectionConfig;
use laravel::db;
use laravel::http::Request;
use laravel::model::{
    BelongsTo, Changes, Draft, Faker, Fill, HasMany, HasManyThrough, Hooks, IntoCreate, ModelNotFound, MorphTo,
    MorphType, create, factory, model, morph, row, update,
};
use laravel::queue::{Queueable, job};
use laravel::testing::prelude::*;
use laravel::time::Timestamp;
use laravel::validation::{DatabaseRules, Rule, Rules, Valid, Validate, ValidatesRequest};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[model(table = "setting_users")]
#[derive(PartialEq)]
pub struct SettingUser {
    pub id: i64,
    pub email: String,
    #[has_many(foreign_key = "user_id")]
    pub settings: HasMany<UserSetting>,
}

#[model]
#[derive(PartialEq)]
pub struct UserSetting {
    #[key]
    pub user_id: i64,
    #[key]
    pub name: String,
    pub value: String,
    #[belongs_to]
    pub user: BelongsTo<SettingUser>,
}

#[model(table = "audit_entries")]
#[derive(PartialEq)]
pub struct AuditEntry {
    #[key]
    pub tenant_id: i64,
    #[key]
    pub region: String,
    #[key]
    pub year: i32,
    #[key]
    pub kind: String,
    #[key]
    pub seq: i64,
    pub message: String,
}

#[model(table = "item_owners")]
#[derive(PartialEq)]
pub struct ItemOwner {
    pub id: i64,
    pub name: String,
    #[has_many(foreign_key = "tenant_id")]
    pub items: HasMany<TenantItem>,
    #[has_many_through(ItemOwner::items, TenantItem::notes)]
    pub item_notes: HasManyThrough<ItemNote>,
}

#[model(table = "tenant_items", route_key = "slug")]
#[derive(PartialEq)]
pub struct TenantItem {
    #[key]
    #[column("org_id")]
    pub tenant_id: i64,
    #[key]
    #[column("item_code")]
    pub code: String,
    pub slug: String,
    pub title: String,
    pub external_ref: Option<String>,
    #[belongs_to(foreign_key = "tenant_id")]
    pub owner: BelongsTo<ItemOwner>,
    #[has_many(foreign_key = "item_slug", local_key = "slug")]
    pub notes: HasMany<ItemNote>,
}

#[model(table = "item_notes")]
#[derive(PartialEq)]
pub struct ItemNote {
    pub id: i64,
    pub item_slug: String,
    pub body: String,
    #[belongs_to(foreign_key = "item_slug", owner_key = "slug")]
    pub item: BelongsTo<TenantItem>,
}

#[morph]
#[derive(PartialEq)]
pub enum ReactionTarget {
    SettingUser(SettingUser),
    ItemOwner(ItemOwner),
}

#[model(table = "composite_reactions")]
#[derive(PartialEq)]
pub struct CompositeReaction {
    #[key]
    pub target_type: MorphType<ReactionTarget>,
    #[key]
    pub target_id: i64,
    #[key]
    pub emoji: String,
    pub weight: i64,
    #[morph_to]
    pub target: MorphTo<ReactionTarget>,
}

#[model(table = "stamped_flags")]
#[derive(PartialEq)]
pub struct StampedFlag {
    #[key]
    pub tenant_id: i64,
    #[key]
    pub flag: String,
    pub enabled: bool,
    pub created_at: Timestamp,
    pub updated_at: Timestamp,
}

#[model(table = "sensor_readings")]
#[derive(PartialEq)]
pub struct SensorReading {
    #[key]
    pub sensor_id: i64,
    #[key]
    pub created_at: Timestamp,
    pub reading: i64,
}

#[model(table = "camel_entries")]
#[derive(PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CamelEntry {
    #[key]
    pub org_id: i64,
    #[key]
    pub entry_key: String,
    pub display_name: String,
}

#[model(table = "unroutable_parents")]
#[derive(PartialEq)]
pub struct UnroutableParent {
    #[key]
    pub tenant_id: i64,
    #[key]
    pub code: String,
    pub external_key: String,
    #[has_many(foreign_key = "parent_key", local_key = "external_key")]
    pub children: HasMany<LinkedChild>,
}

#[model(table = "linked_children")]
#[derive(PartialEq)]
pub struct LinkedChild {
    pub id: i64,
    pub parent_key: String,
    pub label: String,
    #[belongs_to(foreign_key = "parent_key", owner_key = "external_key")]
    pub parent: BelongsTo<UnroutableParent>,
}

static HOOK_EVENTS: Mutex<Vec<&'static str>> = Mutex::new(Vec::new());

#[model(table = "hooked_metrics", hooks)]
#[derive(PartialEq)]
pub struct HookedMetric {
    #[key]
    pub tenant_id: i64,
    #[key]
    pub r#type: String,
    pub value: i64,
}

impl Hooks for HookedMetric {
    async fn creating(_draft: &mut Draft<Self>) -> laravel::Result<()> {
        HOOK_EVENTS.lock().unwrap().push("creating");
        Ok(())
    }

    async fn updating(&mut self, _changes: &Changes<Self>) -> laravel::Result<()> {
        HOOK_EVENTS.lock().unwrap().push("updating");
        Ok(())
    }

    async fn deleting(&self) -> laravel::Result<()> {
        HOOK_EVENTS.lock().unwrap().push("deleting");
        Ok(())
    }
}

static RESTORED_SETTINGS: Mutex<Vec<(i64, String, String)>> = Mutex::new(Vec::new());

#[derive(Queueable)]
struct SyncUserSettings {
    primary: UserSetting,
    all: Vec<UserSetting>,
}

#[job(name = "composite.sync_settings")]
impl SyncUserSettings {
    async fn handle(self) {
        let mut restored = RESTORED_SETTINGS.lock().unwrap();
        restored.push((self.primary.user_id, self.primary.name, self.primary.value));
        for setting in self.all {
            restored.push((setting.user_id, setting.name, setting.value));
        }
    }
}

/// Ensures generated `{Model}Key` structs and all their public fields carry doc comments.
#[deny(missing_docs)]
#[allow(dead_code)]
mod documented_composite_key {
    use laravel::model::model;

    /// A documented composite-key model.
    #[model(table = "doc_composites")]
    pub struct DocComposite {
        /// Organization ID.
        #[key]
        pub org_id: i64,
        /// Setting key.
        #[key]
        pub r#type: String,
    }
}

#[derive(Deserialize, Validate)]
#[validate(anyone)]
struct RenameTenantItem {
    #[validate(required, unique(TenantItem::slug, ignore = route))]
    slug: String,
}

#[derive(Deserialize, Validate)]
struct RenameTenantItemByColumn {
    #[validate(required)]
    slug: String,
}

impl ValidatesRequest for RenameTenantItemByColumn {
    async fn authorize(_: &Request) -> laravel::Result<bool> {
        Ok(true)
    }

    async fn rules(&self, _: &Request, rules: Rules) -> laravel::Result<Rules> {
        Ok(rules.field(
            "slug",
            [Rule::unique(TenantItem::slug)
                .ignore_route::<TenantItem>("tenant_item")
                .ignore_column("slug")],
        ))
    }
}

#[derive(Deserialize, Validate)]
struct RenameTenantItemInvalidColumn {
    #[validate(required)]
    slug: String,
}

impl ValidatesRequest for RenameTenantItemInvalidColumn {
    async fn authorize(_: &Request) -> laravel::Result<bool> {
        Ok(true)
    }

    async fn rules(&self, _: &Request, rules: Rules) -> laravel::Result<Rules> {
        Ok(rules.field(
            "slug",
            [Rule::unique(TenantItem::slug)
                .ignore_route::<TenantItem>("tenant_item")
                .ignore_column("nonexistent")],
        ))
    }
}

#[derive(Deserialize, Validate)]
struct RenameTenantItemAlias {
    #[validate(required)]
    slug: String,
}

impl ValidatesRequest for RenameTenantItemAlias {
    async fn authorize(_: &Request) -> laravel::Result<bool> {
        Ok(true)
    }

    async fn rules(&self, _: &Request, rules: Rules) -> laravel::Result<Rules> {
        Ok(rules.field(
            "slug",
            [Rule::unique_in::<String>("item_aliases", "slug").ignore_route::<TenantItem>("tenant_item")],
        ))
    }
}

#[derive(Deserialize, Validate)]
struct RenameTenantItemByNullableColumn {
    #[validate(required)]
    slug: String,
}

impl ValidatesRequest for RenameTenantItemByNullableColumn {
    async fn authorize(_: &Request) -> laravel::Result<bool> {
        Ok(true)
    }

    async fn rules(&self, _: &Request, rules: Rules) -> laravel::Result<Rules> {
        Ok(rules.field(
            "slug",
            [Rule::unique(TenantItem::slug)
                .ignore_route::<TenantItem>("tenant_item")
                .ignore_column("external_ref")],
        ))
    }
}

#[derive(Deserialize, Validate)]
struct RenameTenantItemBySqlColumn {
    #[validate(required)]
    slug: String,
}

impl ValidatesRequest for RenameTenantItemBySqlColumn {
    async fn authorize(_: &Request) -> laravel::Result<bool> {
        Ok(true)
    }

    async fn rules(&self, _: &Request, rules: Rules) -> laravel::Result<Rules> {
        Ok(rules.field(
            "slug",
            [Rule::unique(TenantItem::slug)
                .ignore_route::<TenantItem>("tenant_item")
                .ignore_column("item_code")],
        ))
    }
}

#[derive(Deserialize, Validate)]
struct RenameTenantItemByRustFieldName {
    #[validate(required)]
    slug: String,
}

impl ValidatesRequest for RenameTenantItemByRustFieldName {
    async fn authorize(_: &Request) -> laravel::Result<bool> {
        Ok(true)
    }

    async fn rules(&self, _: &Request, rules: Rules) -> laravel::Result<Rules> {
        Ok(rules.field(
            "slug",
            [Rule::unique(TenantItem::slug)
                .ignore_route::<TenantItem>("tenant_item")
                .ignore_column("code")],
        ))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, laravel::Newtype)]
pub struct AccountId(i64);

impl fmt::Display for AccountId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, db::Embed)]
pub struct LedgerMoney {
    pub amount: i64,
    pub currency: String,
}

#[model(table = "ledger_balances")]
#[derive(PartialEq)]
pub struct LedgerBalance {
    #[key]
    pub account_id: AccountId,
    #[key]
    pub code: String,
    #[embed]
    pub balance: LedgerMoney,
    pub label: String,
}

#[factory(LedgerBalance)]
pub struct LedgerBalanceFactory;

impl LedgerBalanceFactory {
    fn definition(fake: &mut Faker) -> impl IntoCreate<LedgerBalance> {
        create!(LedgerBalance {
            account_id: AccountId(fake.number(1..=10_000)),
            code: fake.unique().word(),
            balance: (LedgerMoney {
                amount: 100,
                currency: "USD".into(),
            }),
            label: fake.word(),
        })
    }
}

#[derive(Fill)]
#[fills(LedgerBalance)]
pub struct UpdateLedgerBalance {
    pub balance: LedgerMoney,
    pub label: String,
}

fn connection() -> ConnectionConfig {
    let mut connection = ConnectionConfig::new("sqlite::memory:");
    connection.max_connections = 1;
    connection
}

fn app() -> Application {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_config(move |config, _| {
            config.database.default = "app".into();
            config.database.add_connection("app", connection());
        })
        .with_routing(|routing, _| {
            routing.web(|route| {
                route.get("/items/{tenant_item}", |item: TenantItem| async move { item.title });
                route.put(
                    "/items/{tenant_item}",
                    |Valid(form): Valid<RenameTenantItem>| async move { form.slug },
                );
                route.put(
                    "/items/{tenant_item}/by-slug",
                    |Valid(form): Valid<RenameTenantItemByColumn>| async move { form.slug },
                );
                route.put(
                    "/items/{tenant_item}/bad-column",
                    |Valid(form): Valid<RenameTenantItemInvalidColumn>| async move { form.slug },
                );
                route.put(
                    "/items/{tenant_item}/alias",
                    |Valid(form): Valid<RenameTenantItemAlias>| async move { form.slug },
                );
                route.put(
                    "/items/{tenant_item}/by-ref",
                    |Valid(form): Valid<RenameTenantItemByNullableColumn>| async move { form.slug },
                );
                route.put(
                    "/items/{tenant_item}/by-item-code",
                    |Valid(form): Valid<RenameTenantItemBySqlColumn>| async move { form.slug },
                );
                route.put(
                    "/items/{tenant_item}/by-rust-field",
                    |Valid(form): Valid<RenameTenantItemByRustFieldName>| async move { form.slug },
                );
                route.scope_bindings().group(|route| {
                    route.get(
                        "/items/{tenant_item}/notes/{item_note}",
                        |item: TenantItem, note: ItemNote| async move { format!("{}: {}", item.title, note.body) },
                    );
                    route.get(
                        "/owners/{item_owner}/items/{tenant_item}",
                        |owner: ItemOwner, item: TenantItem| async move { format!("{}: {}", owner.name, item.title) },
                    );
                    route.get(
                        "/owners/{item_owner}/notes/{item_note}",
                        |owner: ItemOwner, note: ItemNote| async move { format!("{}: {}", owner.name, note.body) },
                    );
                });
                route.get(
                    "/linked/{linked_child}",
                    |child: LinkedChild| async move { child.label },
                );
            });
        })
        .create()
}

async fn create_tables() -> laravel::Result<()> {
    db::default_connection()?
        .schema()
        .create("setting_users", |table| {
            table.id();
            table.string("email");
        })
        .await?;
    db::default_connection()?
        .schema()
        .create("user_settings", |table| {
            table.big_integer("user_id");
            table.string("name");
            table.string("value");
            table.primary(["user_id", "name"]);
        })
        .await?;
    db::default_connection()?
        .schema()
        .create("audit_entries", |table| {
            table.big_integer("tenant_id");
            table.string("region");
            table.integer("year");
            table.string("kind");
            table.big_integer("seq");
            table.string("message");
            table.primary(["tenant_id", "region", "year", "kind", "seq"]);
        })
        .await?;
    db::default_connection()?
        .schema()
        .create("item_owners", |table| {
            table.id();
            table.string("name");
        })
        .await?;
    db::default_connection()?
        .schema()
        .create("tenant_items", |table| {
            table.big_integer("org_id");
            table.string("item_code");
            table.string("slug").unique();
            table.string("title");
            table.string("external_ref").nullable();
            table.primary(["org_id", "item_code"]);
        })
        .await?;
    db::default_connection()?
        .schema()
        .create("item_notes", |table| {
            table.id();
            table.string("item_slug");
            table.string("body");
        })
        .await?;
    db::default_connection()?
        .schema()
        .create("composite_reactions", |table| {
            table.string("target_type");
            table.big_integer("target_id");
            table.string("emoji");
            table.big_integer("weight");
            table.primary(["target_type", "target_id", "emoji"]);
        })
        .await?;
    db::default_connection()?
        .schema()
        .create("stamped_flags", |table| {
            table.big_integer("tenant_id");
            table.string("flag");
            table.boolean("enabled");
            table.timestamps();
            table.primary(["tenant_id", "flag"]);
        })
        .await?;
    db::default_connection()?
        .schema()
        .create("item_aliases", |table| {
            table.id();
            table.big_integer("org_id").nullable();
            table.string("item_code").nullable();
            table.string("slug");
        })
        .await?;
    db::default_connection()?
        .schema()
        .create("ledger_balances", |table| {
            table.big_integer("account_id");
            table.string("code");
            table.big_integer("balance_amount");
            table.string("balance_currency");
            table.string("label");
            table.primary(["account_id", "code"]);
        })
        .await?;
    db::default_connection()?
        .schema()
        .create("unroutable_parents", |table| {
            table.big_integer("tenant_id");
            table.string("code");
            table.string("external_key").unique();
            table.primary(["tenant_id", "code"]);
        })
        .await?;
    db::default_connection()?
        .schema()
        .create("linked_children", |table| {
            table.id();
            table.string("parent_key");
            table.string("label");
        })
        .await?;
    db::default_connection()?
        .schema()
        .create("hooked_metrics", |table| {
            table.big_integer("tenant_id");
            table.string("type");
            table.big_integer("value");
            table.primary(["tenant_id", "type"]);
        })
        .await?;
    db::default_connection()?
        .schema()
        .create("sensor_readings", |table| {
            table.big_integer("sensor_id");
            table.timestamp("created_at");
            table.big_integer("reading");
            table.primary(["sensor_id", "created_at"]);
        })
        .await?;
    db::default_connection()?
        .schema()
        .create("camel_entries", |table| {
            table.big_integer("org_id");
            table.string("entry_key");
            table.string("display_name");
            table.primary(["org_id", "entry_key"]);
        })
        .await?;

    Ok(())
}

#[tokio::test]
async fn update_and_delete_match_every_column_of_a_composite_primary_key() -> laravel::Result<()> {
    let app = app();

    app.scope(async || {
        create_tables().await?;

        let mut theme = create!(UserSetting {
            user_id: 1,
            name: "theme",
            value: "dark",
        })
        .await?;
        let language = create!(UserSetting {
            user_id: 1,
            name: "language",
            value: "en",
        })
        .await?;
        let other_user_theme = create!(UserSetting {
            user_id: 2,
            name: "theme",
            value: "dark",
        })
        .await?;

        update!(theme { value: "light" }).await?;

        assert_eq!(theme.value, "light");
        assert_eq!(
            UserSetting::find_or_fail((1, "theme")).await?.value,
            "light",
            "only the updated row changed"
        );
        assert_eq!(
            UserSetting::find_or_fail((1, "language")).await?.value,
            "en",
            "other settings of the same user stayed unchanged"
        );
        assert_eq!(
            UserSetting::find_or_fail((2, "theme")).await?.value,
            "dark",
            "the same setting of another user stayed unchanged"
        );

        theme.delete().await?;

        assert_eq!(UserSetting::find((1, "theme")).await?, None);
        assert_eq!(UserSetting::find((1, "language")).await?, Some(language));
        assert_eq!(UserSetting::find((2, "theme")).await?, Some(other_user_theme));

        Ok(())
    })
    .await
}

#[tokio::test]
async fn find_find_many_destroy_fresh_refresh_is_and_replicate_work_with_composite_keys() -> laravel::Result<()> {
    let app = app();

    app.scope(async || {
        create_tables().await?;

        let mut theme = create!(UserSetting {
            user_id: 1,
            name: "theme",
            value: "dark",
        })
        .await?;
        let language = create!(UserSetting {
            user_id: 1,
            name: "language",
            value: "en",
        })
        .await?;
        let other = create!(UserSetting {
            user_id: 2,
            name: "theme",
            value: "solarized",
        })
        .await?;

        // Find with key struct, reference, owned tuple, and borrowed tuple
        let key = UserSettingKey {
            user_id: 1,
            name: "theme".into(),
        };
        assert_eq!(UserSetting::find(key.clone()).await?, Some(theme.clone()));
        assert_eq!(UserSetting::find(&key).await?, Some(theme.clone()));
        assert_eq!(UserSetting::find((1, "theme")).await?, Some(theme.clone()));
        assert_eq!(UserSetting::find(&(1, "theme")).await?, Some(theme.clone()));
        assert_eq!(UserSettingKey::from((1, "theme")), key);

        // find_or_fail formats all key fields in ModelNotFound
        let error = UserSetting::find_or_fail((1, "missing")).await.unwrap_err();
        let not_found = error.downcast_ref::<ModelNotFound>().expect("ModelNotFound");
        assert_eq!(not_found.model, "UserSetting");
        assert_eq!(not_found.key.as_deref(), Some("user_id=1, name=missing"));

        // find_many with tuples, borrowed slices/vecs of tuples, and key structs
        let found = UserSetting::find_many([(1, "theme"), (2, "theme")]).await?;
        assert_eq!(found.len(), 2);
        assert!(found.contains(&theme));
        assert!(found.contains(&other));

        let found_borrowed = UserSetting::find_many(&[(1, "theme"), (2, "theme")]).await?;
        assert_eq!(found_borrowed.len(), 2);
        assert!(found_borrowed.contains(&theme));
        assert!(found_borrowed.contains(&other));

        let owned_tuples = vec![(1_i64, String::from("theme"))];
        let found_vec_ref = UserSetting::find_many(&owned_tuples).await?;
        assert_eq!(found_vec_ref, vec![theme.clone()]);

        let found_structs = UserSetting::find_many([key.clone(), UserSettingKey::from((1, "language"))]).await?;
        assert_eq!(found_structs.len(), 2);

        // is / is_not compare every key column
        assert!(theme.is(&UserSetting::find_or_fail((1, "theme")).await?));
        assert!(theme.is_not(&language));
        assert!(theme.is_not(&other));

        // fresh and refresh
        UserSetting::query()
            .filter(UserSetting::user_id.eq(1) & UserSetting::name.eq("theme"))
            .update()
            .value("high-contrast")
            .await?;
        assert_eq!(theme.fresh().await?.unwrap().value, "high-contrast");
        theme.refresh().await?;
        assert_eq!(theme.value, "high-contrast");

        // update_values updates only the single row
        theme.update_values(db::values! { value: "sepia" }).await?;
        assert_eq!(theme.value, "sepia");
        assert_eq!(UserSetting::find_or_fail((1, "language")).await?.value, "en");

        // replicate copies non-key columns and requires key columns to be set
        let copy = create!(UserSetting {
            user_id: 3,
            name: "theme",
            ..theme.replicate()
        })
        .await?;
        assert_eq!(copy.value, "sepia");

        // Updating a key column itself targets the old composite key
        update!(theme { name: "color_theme" }).await?;
        assert_eq!(UserSetting::find((1, "theme")).await?, None);
        assert_eq!(UserSetting::find_or_fail((1, "color_theme")).await?.value, "sepia");

        // destroy accepts borrowed and owned tuples and key structs
        let deleted = UserSetting::destroy(&[(1, "color_theme"), (3, "theme")]).await?;
        assert_eq!(deleted, 2);
        assert_eq!(UserSetting::all().await?, vec![language.clone(), other.clone()]);

        // database assertions check every key column
        app.assert_model_exists(&language).await;
        app.assert_model_missing(&theme).await;

        Ok(())
    })
    .await
}

#[tokio::test]
async fn composite_keys_work_for_five_columns_mass_updates_and_cursor_pagination() -> laravel::Result<()> {
    let app = app();

    app.scope(async || {
        create_tables().await?;

        AuditEntry::insert([
            row!(AuditEntry {
                tenant_id: 1,
                region: "eu",
                year: 2026,
                kind: "login",
                seq: 1,
                message: "first",
            }),
            row!(AuditEntry {
                tenant_id: 1,
                region: "eu",
                year: 2026,
                kind: "login",
                seq: 2,
                message: "second",
            }),
            row!(AuditEntry {
                tenant_id: 1,
                region: "us",
                year: 2026,
                kind: "login",
                seq: 1,
                message: "third",
            }),
        ])
        .await?;

        let mut second = AuditEntry::find_or_fail((1, "eu", 2026, "login", 2)).await?;
        assert_eq!(second.message, "second");

        update!(second { message: "updated" }).await?;
        assert_eq!(
            AuditEntry::find_or_fail((1, "eu", 2026, "login", 1)).await?.message,
            "first"
        );
        assert_eq!(
            AuditEntry::find_or_fail((1, "eu", 2026, "login", 2)).await?.message,
            "updated"
        );
        assert_eq!(
            AuditEntry::find_or_fail((1, "us", 2026, "login", 1)).await?.message,
            "third"
        );

        // Mass update with limit uses a composite-key subquery
        let updated = AuditEntry::query()
            .order_by(AuditEntry::region.asc())
            .order_by(AuditEntry::seq.asc())
            .limit(1)
            .update()
            .message("limited")
            .await?;
        assert_eq!(updated, 1);
        assert_eq!(
            AuditEntry::find_or_fail((1, "eu", 2026, "login", 1)).await?.message,
            "limited"
        );
        assert_eq!(
            AuditEntry::find_or_fail((1, "eu", 2026, "login", 2)).await?.message,
            "updated"
        );

        // Cursor pagination orders by every key column by default
        let page = AuditEntry::query().cursor_paginate(2).await?;
        assert_eq!(page.items().len(), 2);
        assert!(page.has_more_pages());

        let next = AuditEntry::query()
            .cursor_paginate(2)
            .cursor(page.next_cursor().unwrap())
            .await?;
        assert_eq!(next.items().len(), 1);
        assert_eq!(next.items()[0].region, "us");

        // Limited delete with order_by uses a composite-key subquery
        let deleted = AuditEntry::query()
            .order_by(AuditEntry::region.asc())
            .order_by(AuditEntry::seq.asc())
            .limit(1)
            .delete()
            .await?;
        assert_eq!(deleted, 1);
        assert_eq!(AuditEntry::find((1, "eu", 2026, "login", 1)).await?, None);
        assert!(AuditEntry::find((1, "eu", 2026, "login", 2)).await?.is_some());
        assert!(AuditEntry::find((1, "us", 2026, "login", 1)).await?.is_some());

        Ok(())
    })
    .await
}

#[tokio::test]
async fn composite_key_with_custom_columns_and_explicit_route_key() -> laravel::Result<()> {
    let app = app();

    app.scope(async || {
        create_tables().await?;

        let mut item = create!(TenantItem {
            tenant_id: 7,
            code: "A-1",
            slug: "alpha",
            title: "Alpha",
        })
        .await?;
        let other = create!(TenantItem {
            tenant_id: 7,
            code: "A-2",
            slug: "beta",
            title: "Beta",
        })
        .await?;

        update!(item { title: "Alpha Prime" }).await?;
        assert_eq!(TenantItem::find_or_fail((7, "A-1")).await?.title, "Alpha Prime");
        assert_eq!(TenantItem::find_or_fail((7, "A-2")).await?, other);

        let response = app.get("/items/alpha").await;
        response.assert_ok().assert_see("Alpha Prime");

        // Creating without all composite key columns fails with a clear error
        let err = UserSetting::create().value("dark").await.unwrap_err().to_string();
        assert!(err.contains("`user_id`"), "{err}");
        assert!(err.contains("`name`"), "{err}");

        Ok(())
    })
    .await
}

#[tokio::test]
async fn composite_key_sql_find_or_create_relations_and_chunk_by_id_error() -> laravel::Result<()> {
    let app = app();

    app.scope(async || {
        create_tables().await?;

        let user = create!(SettingUser {
            email: "taylor@laravel.com",
        })
        .await?;
        let mut theme = user.settings().create().name("theme").value("dark").await?;
        let _language = user.settings().create().name("language").value("en").await?;

        // Verify generated SQL matches every key column
        let ((), sql) = statements(async || update!(theme { value: "light" }).await).await?;
        assert_eq!(sql.len(), 1);
        assert!(
            sql[0].contains("(`user_settings`.`user_id`, `user_settings`.`name`) = (?, ?)"),
            "expected composite key WHERE clause, got: {}",
            sql[0]
        );

        // Relations between single-key parents and composite-key children work
        let loaded_user = SettingUser::query()
            .with(SettingUser::settings)
            .find_or_fail(user.id)
            .await?;
        assert_eq!(loaded_user.settings.len(), 2);

        let loaded_setting = UserSetting::query()
            .with(UserSetting::user)
            .find_or_fail((user.id, "theme"))
            .await?;
        assert_eq!(loaded_setting.user.email, "taylor@laravel.com");

        // Empty find_many returns empty vec
        let none = UserSetting::find_many(Vec::<UserSettingKey>::new()).await?;
        assert!(none.is_empty());

        // first_or_create and update_or_create work with composite keys
        let existing = UserSetting::first_or_create(
            UserSetting::user_id.eq(user.id) & UserSetting::name.eq("theme"),
            create!(UserSetting {
                user_id: user.id,
                name: "theme",
                value: "ignored",
            }),
        )
        .await?;
        assert_eq!(existing.value, "light");

        let updated = UserSetting::update_or_create(
            UserSetting::user_id.eq(user.id) & UserSetting::name.eq("theme"),
            create!(UserSetting {
                user_id: user.id,
                name: "theme",
                value: "system",
            }),
        )
        .await?;
        assert_eq!(updated.value, "system");
        assert_eq!(UserSetting::find_or_fail((user.id, "language")).await?.value, "en");

        // chunk_by_id / lazy_by_id (and _desc variants) return actionable errors naming the method
        let err = UserSetting::query()
            .chunk_by_id(10)
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("`chunk_by_id`"), "{err}");
        assert!(err.contains("composite keys"), "{err}");

        let err_desc = UserSetting::query()
            .chunk_by_id_desc(10)
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err()
            .to_string();
        assert!(err_desc.contains("`chunk_by_id_desc`"), "{err_desc}");
        assert!(err_desc.contains("composite keys"), "{err_desc}");

        let err_lazy = UserSetting::query()
            .lazy_by_id(10)
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err()
            .to_string();
        assert!(err_lazy.contains("`lazy_by_id`"), "{err_lazy}");
        assert!(err_lazy.contains("composite keys"), "{err_lazy}");

        let err_lazy_desc = UserSetting::query()
            .lazy_by_id_desc(10)
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err()
            .to_string();
        assert!(err_lazy_desc.contains("`lazy_by_id_desc`"), "{err_lazy_desc}");
        assert!(err_lazy_desc.contains("composite keys"), "{err_lazy_desc}");

        // first_or_create / update_or_create pull composite key columns from condition
        let created_from_cond = UserSetting::first_or_create(
            UserSetting::user_id.eq(user.id) & UserSetting::name.eq("timezone"),
            create!(UserSetting { value: "UTC", .. }),
        )
        .await?;
        assert_eq!(created_from_cond.user_id, user.id);
        assert_eq!(created_from_cond.name, "timezone");
        assert_eq!(created_from_cond.value, "UTC");

        let updated_from_cond = UserSetting::update_or_create(
            UserSetting::user_id.eq(user.id) & UserSetting::name.eq("timezone"),
            create!(UserSetting {
                value: "Europe/Paris",
                ..
            }),
        )
        .await?;
        assert_eq!(updated_from_cond.value, "Europe/Paris");

        let inserted_from_cond = UserSetting::update_or_create(
            UserSetting::user_id.eq(user.id) & UserSetting::name.eq("locale"),
            create!(UserSetting { value: "fr", .. }),
        )
        .await?;
        assert_eq!(inserted_from_cond.name, "locale");
        assert_eq!(inserted_from_cond.value, "fr");

        // upsert on a composite-key model inserts new rows and updates conflicting ones
        UserSetting::upsert(
            [
                row!(UserSetting {
                    user_id: user.id,
                    name: "locale",
                    value: "en",
                }),
                row!(UserSetting {
                    user_id: user.id,
                    name: "currency",
                    value: "EUR",
                }),
            ],
            (UserSetting::user_id, UserSetting::name),
            [UserSetting::value],
        )
        .await?;
        assert_eq!(UserSetting::find_or_fail((user.id, "locale")).await?.value, "en");
        assert_eq!(UserSetting::find_or_fail((user.id, "currency")).await?.value, "EUR");

        Ok(())
    })
    .await
}

#[tokio::test]
async fn relations_to_unroutable_composite_key_parents_and_has_many_with_count_work() -> laravel::Result<()> {
    let app = app();

    app.scope(async || {
        create_tables().await?;

        let parent = create!(UnroutableParent {
            tenant_id: 10,
            code: "P-1",
            external_key: "ext-1",
        })
        .await?;
        let other_parent = create!(UnroutableParent {
            tenant_id: 10,
            code: "P-2",
            external_key: "ext-2",
        })
        .await?;

        let child_a = create!(LinkedChild {
            parent_key: "ext-1",
            label: "first",
        })
        .await?;
        let _child_b = create!(LinkedChild {
            parent_key: "ext-1",
            label: "second",
        })
        .await?;

        // Single-key child with #[belongs_to(foreign_key, owner_key)] to composite-key parent without route_key
        let loaded_child = LinkedChild::query()
            .with(LinkedChild::parent)
            .find_or_fail(child_a.id)
            .await?;
        assert_eq!(*loaded_child.parent, parent);
        assert_eq!(child_a.parent().first().await?, Some(parent.clone()));

        // Route binding on the routable child still works cleanly
        app.get(format!("/linked/{}", child_a.id))
            .await
            .assert_ok()
            .assert_see("first");

        // Composite-key parent with #[has_many(local_key)] supports eager loading and with_count
        let loaded_parent = UnroutableParent::query()
            .with(UnroutableParent::children)
            .with_count(UnroutableParent::children)
            .find_or_fail((10, "P-1"))
            .await?;
        assert_eq!(loaded_parent.children.len(), 2);
        assert_eq!(loaded_parent.children.count(), 2);

        let empty_parent = UnroutableParent::query()
            .with(UnroutableParent::children)
            .with_count(UnroutableParent::children)
            .find_or_fail((other_parent.tenant_id, other_parent.code.as_str()))
            .await?;
        assert!(empty_parent.children.is_empty());
        assert_eq!(empty_parent.children.count(), 0);

        Ok(())
    })
    .await
}

#[tokio::test]
async fn unique_ignore_route_works_on_composite_key_models_with_route_key() -> laravel::Result<()> {
    let app = app();

    app.scope(async || {
        create_tables().await?;

        create!(TenantItem {
            tenant_id: 7,
            code: "A-1",
            slug: "alpha",
            title: "Alpha",
        })
        .await?;
        create!(TenantItem {
            tenant_id: 7,
            code: "A-2",
            slug: "beta",
            title: "Beta",
        })
        .await?;

        // Default composite-key ignore via #[validate(unique(TenantItem::slug, ignore = route))]
        app.put("/items/alpha")
            .json(json!({ "slug": "alpha" }))
            .await
            .assert_ok()
            .assert_see("alpha");
        app.put("/items/alpha")
            .json(json!({ "slug": "gamma" }))
            .await
            .assert_ok()
            .assert_see("gamma");
        app.put("/items/alpha")
            .json(json!({ "slug": "beta" }))
            .await
            .assert_status(422)
            .assert_invalid_messages(&[("slug", "The slug has already been taken.")]);

        // Explicit .ignore_column("slug") on a composite-key route model
        app.put("/items/alpha/by-slug")
            .json(json!({ "slug": "alpha" }))
            .await
            .assert_ok()
            .assert_see("alpha");
        app.put("/items/alpha/by-slug")
            .json(json!({ "slug": "gamma" }))
            .await
            .assert_ok()
            .assert_see("gamma");
        app.put("/items/alpha/by-slug")
            .json(json!({ "slug": "beta" }))
            .await
            .assert_status(422)
            .assert_invalid_messages(&[("slug", "The slug has already been taken.")]);

        // Unknown ignore_column fails cleanly with 500 instead of panicking
        app.put("/items/alpha/bad-column")
            .json(json!({ "slug": "alpha" }))
            .await
            .assert_status(500);

        // ignore_column matches the exact SQL column name ("item_code"), not the Rust field name ("code")
        app.put("/items/alpha/by-item-code")
            .json(json!({ "slug": "alpha" }))
            .await
            .assert_ok()
            .assert_see("alpha");
        app.put("/items/alpha/by-item-code")
            .json(json!({ "slug": "beta" }))
            .await
            .assert_status(422)
            .assert_invalid_messages(&[("slug", "The slug has already been taken.")]);
        app.put("/items/alpha/by-rust-field")
            .json(json!({ "slug": "alpha" }))
            .await
            .assert_status(500);

        // Unique::ignore_route works with unique_in on another table (unqualified columns)
        // and does not ignore rows whose composite key columns are NULL (null-safety)
        db::table("item_aliases")
            .insert([
                db::values! { org_id: 7, item_code: "A-1", slug: "alpha-alias" },
                db::values! { org_id: 7, item_code: "A-2", slug: "beta-alias" },
                db::values! { org_id: 7, item_code: None::<String>, slug: "null-code-alias" },
                db::values! { org_id: None::<i64>, item_code: "A-1", slug: "null-org-alias" },
                db::values! { org_id: None::<i64>, item_code: None::<String>, slug: "both-null-alias" },
            ])
            .await?;

        app.put("/items/alpha/alias")
            .json(json!({ "slug": "alpha-alias" }))
            .await
            .assert_ok()
            .assert_see("alpha-alias");
        app.put("/items/alpha/alias")
            .json(json!({ "slug": "fresh-alias" }))
            .await
            .assert_ok()
            .assert_see("fresh-alias");
        for taken in ["beta-alias", "null-code-alias", "null-org-alias", "both-null-alias"] {
            app.put("/items/alpha/alias")
                .json(json!({ "slug": taken }))
                .await
                .assert_status(422)
                .assert_invalid_messages(&[("slug", "The slug has already been taken.")]);
        }

        // ignore_column on a composite-key route model whose column is None skips no row
        // (matching Unique::ignore(None)), so existing rows whose column is NULL still conflict
        app.put("/items/alpha/by-ref")
            .json(json!({ "slug": "beta" }))
            .await
            .assert_status(422)
            .assert_invalid_messages(&[("slug", "The slug has already been taken.")]);
        app.put("/items/alpha/by-ref")
            .json(json!({ "slug": "alpha" }))
            .await
            .assert_status(422)
            .assert_invalid_messages(&[("slug", "The slug has already been taken.")]);
        app.put("/items/alpha/by-ref")
            .json(json!({ "slug": "brand-new" }))
            .await
            .assert_ok()
            .assert_see("brand-new");

        // When the route model's ignore_column is Some(..), its own row is skipped while
        // other rows (including rows where that column is NULL) still trigger duplicate detection
        let mut alpha = TenantItem::find_or_fail((7, "A-1")).await?;
        update!(alpha {
            external_ref: "ref-alpha"
        })
        .await?;
        app.put("/items/alpha/by-ref")
            .json(json!({ "slug": "alpha" }))
            .await
            .assert_ok()
            .assert_see("alpha");
        app.put("/items/alpha/by-ref")
            .json(json!({ "slug": "beta" }))
            .await
            .assert_status(422)
            .assert_invalid_messages(&[("slug", "The slug has already been taken.")]);

        Ok(())
    })
    .await
}

#[tokio::test]
async fn eager_loading_with_limit_on_composite_key_children_ranks_per_parent() -> laravel::Result<()> {
    let app = app();

    app.scope(async || {
        create_tables().await?;

        let alice = create!(SettingUser {
            email: "alice@laravel.com",
        })
        .await?;
        let bob = create!(SettingUser {
            email: "bob@laravel.com",
        })
        .await?;

        for (user, name, value) in [
            (&alice, "theme", "dark"),
            (&alice, "language", "en"),
            (&alice, "accent", "indigo"),
            (&bob, "theme", "light"),
            (&bob, "language", "fr"),
        ] {
            user.settings().create().name(name).value(value).await?;
        }

        // Explicit ordering + limit exercises ranked() on composite-key children
        let users = SettingUser::query()
            .with(SettingUser::settings.query(|q| q.order_by(UserSetting::name.asc()).limit(1)))
            .order_by(SettingUser::id.asc())
            .get()
            .await?;
        assert_eq!(users.len(), 2);
        assert_eq!(users[0].settings.len(), 1);
        assert_eq!(users[0].settings[0].name, "accent");
        assert_eq!(users[1].settings.len(), 1);
        assert_eq!(users[1].settings[0].name, "language");

        // Limit without explicit order_by falls back to ordering by every composite key column
        let users_default_order = SettingUser::query()
            .with(SettingUser::settings.query(|q| q.limit(1)))
            .order_by(SettingUser::id.asc())
            .get()
            .await?;
        assert_eq!(users_default_order[0].settings.len(), 1);
        assert_eq!(users_default_order[0].settings[0].name, "accent");
        assert_eq!(users_default_order[1].settings.len(), 1);
        assert_eq!(users_default_order[1].settings[0].name, "language");

        Ok(())
    })
    .await
}

#[tokio::test]
async fn composite_key_model_supports_embed_factory_fill_and_newtype_key() -> laravel::Result<()> {
    let app = app();

    app.scope(async || {
        create_tables().await?;

        let mut created = LedgerBalance::factory().create().await?;
        let batch = LedgerBalance::factory().count(2).create().await?;
        assert_eq!(batch.len(), 2);
        assert_eq!(LedgerBalance::query().count().await?, 3);

        let key = LedgerBalanceKey {
            account_id: created.account_id,
            code: created.code.clone(),
        };
        assert_eq!(LedgerBalance::find_or_fail(&key).await?, created);
        assert_eq!(
            LedgerBalance::find_or_fail((created.account_id, created.code.as_str())).await?,
            created
        );

        let updated_money = LedgerMoney {
            amount: 2500,
            currency: "EUR".into(),
        };
        let fill = UpdateLedgerBalance {
            balance: updated_money.clone(),
            label: "Primary".into(),
        };
        update!(created { ..fill }).await?;
        assert_eq!(created.balance, updated_money);
        assert_eq!(created.label, "Primary");

        let found_by_embed = LedgerBalance::query()
            .filter(LedgerBalance::balance.amount.gt(1000) & LedgerBalance::balance.eq(&updated_money))
            .get()
            .await?;
        assert_eq!(found_by_embed, vec![created.clone()]);

        created.delete().await?;
        assert_eq!(LedgerBalance::find(&key).await?, None);
        assert_eq!(LedgerBalance::query().count().await?, 2);

        Ok(())
    })
    .await
}

#[tokio::test]
async fn hooks_raw_key_identifiers_and_queued_key_round_trip_work_with_composite_keys() -> laravel::Result<()> {
    let app = app();

    app.scope(async || {
        create_tables().await?;
        HOOK_EVENTS.lock().unwrap().clear();

        let mut metric = create!(HookedMetric {
            tenant_id: 42,
            r#type: "cpu",
            value: 75,
        })
        .await?;
        assert_eq!(
            HookedMetric::find_or_fail(HookedMetricKey {
                tenant_id: 42,
                r#type: "cpu".into(),
            })
            .await?,
            metric
        );
        assert_eq!(HookedMetric::find(&(42, "cpu")).await?, Some(metric.clone()));

        update!(metric { value: 90 }).await?;
        assert_eq!(HookedMetric::find_or_fail((42, "cpu")).await?.value, 90);

        metric.delete().await?;
        assert_eq!(HookedMetric::find((42, "cpu")).await?, None);
        assert_eq!(*HOOK_EVENTS.lock().unwrap(), ["creating", "updating", "deleting"]);

        // Queue serialization and restoration of composite-key models
        let queue_app = Application::configure()
            .for_testing(env!("CARGO_MANIFEST_DIR"))
            .with_config(move |config, _| {
                config.queue.default = "database".into();
                config.database.default = "app".into();
                config.database.add_connection("app", connection());
            })
            .create();

        queue_app
            .scope(async || {
                create_tables().await?;
                let conn = db::default_connection()?;
                conn.query(db::AssertSqlSafe(create_jobs_table(conn.driver())))
                    .statement()
                    .await?;

                let mut theme = create!(UserSetting {
                    user_id: 9,
                    name: "theme",
                    value: "dark",
                })
                .await?;
                let language = create!(UserSetting {
                    user_id: 9,
                    name: "language",
                    value: "en",
                })
                .await?;

                RESTORED_SETTINGS.lock().unwrap().clear();
                SyncUserSettings {
                    primary: theme.clone(),
                    all: vec![theme.clone(), language],
                }
                .dispatch()
                .await?;

                // Verify the queued payload stores the composite keys as JSON objects
                let payload: String = conn
                    .query("SELECT payload FROM jobs ORDER BY id")
                    .select_as()
                    .await?
                    .remove(0);
                let data = serde_json::from_str::<Value>(&payload).unwrap()["data"].clone();
                assert_eq!(
                    data,
                    json!({
                        "primary": { "user_id": 9, "name": "theme" },
                        "all": [
                            { "user_id": 9, "name": "theme" },
                            { "user_id": 9, "name": "language" },
                        ],
                    })
                );

                // Update the row before the worker runs so we confirm restoration reloads from DB
                update!(theme { value: "light" }).await?;
                Ok::<_, laravel::Error>(())
            })
            .await?;

        tokio::time::timeout(
            Duration::from_secs(30),
            queue_app.command("queue:work --stop-when-empty"),
        )
        .await
        .expect("worker finishes")
        .assert_successful();

        assert_eq!(
            *RESTORED_SETTINGS.lock().unwrap(),
            vec![
                (9, "theme".into(), "light".into()),
                (9, "theme".into(), "light".into()),
                (9, "language".into(), "en".into()),
            ]
        );

        Ok(())
    })
    .await
}

#[tokio::test]
async fn nested_scoped_route_bindings_and_has_many_through_work_with_composite_key_models() -> laravel::Result<()> {
    let app = app();

    app.scope(async || {
        create_tables().await?;

        let acme = create!(ItemOwner { name: "Acme" }).await?;
        let globex = create!(ItemOwner { name: "Globex" }).await?;

        let alpha = create!(TenantItem {
            tenant_id: acme.id,
            code: "A-1",
            slug: "alpha",
            title: "Alpha",
        })
        .await?;
        let beta = create!(TenantItem {
            tenant_id: globex.id,
            code: "B-1",
            slug: "beta",
            title: "Beta",
        })
        .await?;

        let alpha_note = create!(ItemNote {
            item_slug: alpha.slug.as_str(),
            body: "first alpha note",
        })
        .await?;
        let second_alpha_note = create!(ItemNote {
            item_slug: alpha.slug.as_str(),
            body: "second alpha note",
        })
        .await?;
        let beta_note = create!(ItemNote {
            item_slug: beta.slug.as_str(),
            body: "beta note",
        })
        .await?;

        // Routable composite-key model as parent in scoped route binding
        app.get(format!("/items/alpha/notes/{}", alpha_note.id))
            .await
            .assert_ok()
            .assert_see("Alpha: first alpha note");
        app.get(format!("/items/alpha/notes/{}", beta_note.id))
            .await
            .assert_not_found();

        // Routable composite-key model as child in scoped route binding
        app.get(format!("/owners/{}/items/alpha", acme.id))
            .await
            .assert_ok()
            .assert_see("Acme: Alpha");
        app.get(format!("/owners/{}/items/beta", acme.id))
            .await
            .assert_not_found();

        // Scoped route binding through a composite-key intermediate model (has_many_through)
        app.get(format!("/owners/{}/notes/{}", acme.id, alpha_note.id))
            .await
            .assert_ok()
            .assert_see("Acme: first alpha note");
        app.get(format!("/owners/{}/notes/{}", acme.id, beta_note.id))
            .await
            .assert_not_found();

        // has_many_through eager loading, with_count, and relation query through composite-key intermediate
        let loaded_acme = ItemOwner::query()
            .with(ItemOwner::item_notes)
            .with_count(ItemOwner::item_notes)
            .find_or_fail(acme.id)
            .await?;
        assert_eq!(loaded_acme.item_notes.count(), 2);
        assert_eq!(loaded_acme.item_notes.len(), 2);
        assert!(loaded_acme.item_notes.contains(&alpha_note));
        assert!(loaded_acme.item_notes.contains(&second_alpha_note));

        let queried_notes = globex.item_notes().get().await?;
        assert_eq!(queried_notes, vec![beta_note]);

        Ok(())
    })
    .await
}

#[tokio::test]
async fn morph_to_works_on_a_composite_key_model() -> laravel::Result<()> {
    let app = app();

    app.scope(async || {
        create_tables().await?;

        let user = create!(SettingUser {
            email: "alice@laravel.com",
        })
        .await?;
        let owner = create!(ItemOwner { name: "Acme" }).await?;

        let mut user_fire = create!(CompositeReaction {
            target: &user,
            emoji: "fire",
            weight: 1,
        })
        .await?;
        let user_star = create!(CompositeReaction {
            target: &user,
            emoji: "star",
            weight: 2,
        })
        .await?;
        let owner_fire = create!(CompositeReaction {
            target: &owner,
            emoji: "fire",
            weight: 5,
        })
        .await?;

        assert_eq!(*user_fire.target, ReactionTarget::SettingUser(user.clone()));
        assert_eq!(
            CompositeReaction::find_or_fail((MorphType::of::<SettingUser>(), user.id, "fire")).await?,
            user_fire.without_relations()
        );

        // Eager loading #[morph_to] on composite-key models resolves each target variant
        let loaded = CompositeReaction::query()
            .with(CompositeReaction::target)
            .order_by(CompositeReaction::weight.asc())
            .get()
            .await?;
        assert_eq!(loaded.len(), 3);
        assert_eq!(*loaded[0].target, ReactionTarget::SettingUser(user.clone()));
        assert_eq!(*loaded[1].target, ReactionTarget::SettingUser(user.clone()));
        assert_eq!(*loaded[2].target, ReactionTarget::ItemOwner(owner.clone()));

        assert_eq!(
            owner_fire.target().first().await?,
            Some(ReactionTarget::ItemOwner(owner.clone()))
        );

        // Updates and deletes target only the matching composite key row
        update!(user_fire { weight: 10 }).await?;
        assert_eq!(
            CompositeReaction::find_or_fail((MorphType::of::<SettingUser>(), user.id, "fire"))
                .await?
                .weight,
            10
        );
        assert_eq!(
            CompositeReaction::find_or_fail((MorphType::of::<SettingUser>(), user.id, "star"))
                .await?
                .weight,
            2
        );
        assert_eq!(
            CompositeReaction::find_or_fail((MorphType::of::<ItemOwner>(), owner.id, "fire"))
                .await?
                .weight,
            5
        );

        user_fire.delete().await?;
        assert_eq!(
            CompositeReaction::find((MorphType::of::<SettingUser>(), user.id, "fire")).await?,
            None
        );
        assert_eq!(
            CompositeReaction::find((MorphType::of::<SettingUser>(), user.id, "star")).await?,
            Some(user_star.without_relations())
        );
        assert_eq!(
            CompositeReaction::find((MorphType::of::<ItemOwner>(), owner.id, "fire")).await?,
            Some(owner_fire.without_relations())
        );

        Ok(())
    })
    .await
}

#[tokio::test]
async fn timestamps_are_set_and_updated_for_composite_key_models() -> laravel::Result<()> {
    let app = app();

    app.scope(async || {
        create_tables().await?;

        let created_time: Timestamp = "2026-11-03T09:00:00Z".parse().unwrap();
        let updated_time: Timestamp = "2026-11-03T10:30:00Z".parse().unwrap();

        app.travel_to(created_time);
        let mut beta = create!(StampedFlag {
            tenant_id: 1,
            flag: "beta",
            enabled: false,
        })
        .await?;
        let dark_mode = create!(StampedFlag {
            tenant_id: 1,
            flag: "dark_mode",
            enabled: true,
        })
        .await?;

        assert_eq!(beta.created_at, created_time);
        assert_eq!(beta.updated_at, created_time);
        assert_eq!(dark_mode.created_at, created_time);
        assert_eq!(dark_mode.updated_at, created_time);

        app.travel_to(updated_time);
        update!(beta { enabled: true }).await?;

        assert_eq!(beta.created_at, created_time);
        assert_eq!(beta.updated_at, updated_time);

        let reloaded_beta = StampedFlag::find_or_fail((1, "beta")).await?;
        assert!(reloaded_beta.enabled);
        assert_eq!(reloaded_beta.created_at, created_time);
        assert_eq!(reloaded_beta.updated_at, updated_time);

        let reloaded_dark = StampedFlag::find_or_fail((1, "dark_mode")).await?;
        assert!(reloaded_dark.enabled);
        assert_eq!(reloaded_dark.created_at, created_time);
        assert_eq!(reloaded_dark.updated_at, created_time);

        Ok(())
    })
    .await
}

#[tokio::test]
async fn composite_key_with_created_at_timestamp_is_populated_and_addressable() -> laravel::Result<()> {
    let app = app();

    app.scope(async || {
        create_tables().await?;

        let first_time: Timestamp = "2026-11-04T08:00:00Z".parse().unwrap();
        let second_time: Timestamp = "2026-11-04T08:05:00Z".parse().unwrap();

        app.travel_to(first_time);
        let mut first = create!(SensorReading {
            sensor_id: 1,
            reading: 42,
        })
        .await?;
        assert_eq!(first.created_at, first_time);

        app.travel_to(second_time);
        let second = create!(SensorReading {
            sensor_id: 1,
            reading: 55,
        })
        .await?;
        assert_eq!(second.created_at, second_time);

        assert_eq!(SensorReading::find_or_fail((1, first_time)).await?, first);
        assert_eq!(SensorReading::find((1, second_time)).await?, Some(second.clone()));

        update!(first { reading: 99 }).await?;
        assert_eq!(SensorReading::find_or_fail((1, first_time)).await?.reading, 99);
        assert_eq!(SensorReading::find_or_fail((1, second_time)).await?.reading, 55);

        first.delete().await?;
        assert_eq!(SensorReading::find((1, first_time)).await?, None);
        assert_eq!(SensorReading::find((1, second_time)).await?, Some(second));

        Ok(())
    })
    .await
}

#[tokio::test]
async fn composite_key_model_with_serde_rename_all_round_trips_json_and_queued_key() -> laravel::Result<()> {
    let app = app();

    app.scope(async || {
        create_tables().await?;

        let alpha = create!(CamelEntry {
            org_id: 7,
            entry_key: "alpha",
            display_name: "Alpha Entry",
        })
        .await?;
        let beta = create!(CamelEntry {
            org_id: 7,
            entry_key: "beta",
            display_name: "Beta Entry",
        })
        .await?;

        let serialized = serde_json::to_value(&alpha).unwrap();
        assert_eq!(
            serialized,
            json!({
                "orgId": 7,
                "entryKey": "alpha",
                "displayName": "Alpha Entry",
            })
        );
        let deserialized: CamelEntry = serde_json::from_value(serialized).unwrap();
        assert_eq!(deserialized, alpha);
        assert!(deserialized.is(&alpha));
        assert!(alpha.is(&deserialized));
        assert!(deserialized.is_not(&beta));

        app.assert_model_exists(&deserialized).await;

        let queued = laravel_database::model::QueuedKey::of(&alpha);
        assert_eq!(queued, laravel_database::model::QueuedKey::of(&deserialized));
        let queued_json = serde_json::to_value(&queued).unwrap();
        let restored: laravel_database::model::QueuedKey<CamelEntryKey> = serde_json::from_value(queued_json).unwrap();
        assert_eq!(restored, queued);

        let named = laravel_database::model::QueuedKey {
            key: queued.key,
            connection: Some("replica".into()),
        };
        let named_json = serde_json::to_value(&named).unwrap();
        let restored_named: laravel_database::model::QueuedKey<CamelEntryKey> =
            serde_json::from_value(named_json).unwrap();
        assert_eq!(restored_named, named);

        Ok(())
    })
    .await
}
