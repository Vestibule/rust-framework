use crate::support::statements;
use futures_util::TryStreamExt;
use laravel::config::database::ConnectionConfig;
use laravel::db;
use laravel::model::{BelongsTo, HasMany, ModelNotFound, create, model, row, update};
use laravel::testing::prelude::*;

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
        .create("tenant_items", |table| {
            table.big_integer("org_id");
            table.string("item_code");
            table.string("slug").unique();
            table.string("title");
            table.primary(["org_id", "item_code"]);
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

        // Find with key struct, reference, and tuple
        let key = UserSettingKey {
            user_id: 1,
            name: "theme".into(),
        };
        assert_eq!(UserSetting::find(key.clone()).await?, Some(theme.clone()));
        assert_eq!(UserSetting::find(&key).await?, Some(theme.clone()));
        assert_eq!(UserSetting::find((1, "theme")).await?, Some(theme.clone()));
        assert_eq!(UserSettingKey::from((1, "theme")), key);

        // find_or_fail formats all key fields in ModelNotFound
        let error = UserSetting::find_or_fail((1, "missing")).await.unwrap_err();
        let not_found = error.downcast_ref::<ModelNotFound>().expect("ModelNotFound");
        assert_eq!(not_found.model, "UserSetting");
        assert_eq!(not_found.key.as_deref(), Some("user_id=1, name=missing"));

        // find_many with tuples and key structs
        let found = UserSetting::find_many([(1, "theme"), (2, "theme")]).await?;
        assert_eq!(found.len(), 2);
        assert!(found.contains(&theme));
        assert!(found.contains(&other));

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

        // destroy accepts tuples and key structs
        let deleted = UserSetting::destroy([(1, "color_theme"), (3, "theme")]).await?;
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

        // chunk_by_id returns an actionable error instead of panicking
        let err = UserSetting::query()
            .chunk_by_id(10)
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("composite keys"), "{err}");

        let err_desc = UserSetting::query()
            .chunk_by_id_desc(10)
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err()
            .to_string();
        assert!(err_desc.contains("composite keys"), "{err_desc}");

        Ok(())
    })
    .await
}
