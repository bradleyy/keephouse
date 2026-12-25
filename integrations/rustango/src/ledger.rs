//! What rustango has applied, as its ledger says. With tenants there are several: one of the registry, and one of each
//! tenant.

use std::collections::BTreeSet;

use keephouse_app::ledger::elsewhere;
use keephouse_core::{Error, Result};
use rustango::manage::CommandContext;
use rustango::sql::{DialectKind, ExecError, Pool, raw_query_pool};

use crate::APP;
use crate::files::Body;

const TABLE: &str = "__rustango_migrations_v2";

/// Whose ledger it is.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(not(feature = "tenancy"), allow(dead_code, reason = "there are no tenants then"))]
pub(crate) enum Place {
    /// The only database of a project without tenants.
    Project,
    Registry,
    Tenant {
        slug: String,
        /// rustango migrates only the active ones.
        is_active: bool,
        /// If it has no database of its own: its schema in PostgreSQL.
        schema: Option<String>,
    },
}

impl Place {
    /// For a sentence, as in `shop:0001_init is applied for the tenant acme`.
    pub fn at(&self) -> String {
        match self {
            Self::Project => String::new(),
            Self::Registry => " in the registry".into(),
            Self::Tenant { slug, .. } => format!(" for the tenant {slug}"),
        }
    }

    /// For the command `manage dbmigrate down`, which has to be told.
    fn flag(&self) -> String {
        match self {
            Self::Project => String::new(),
            Self::Registry => " --registry".into(),
            Self::Tenant { slug, .. } => format!(" --tenant {slug}"),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Row {
    pub app: String,
    pub id: String,
    /// `applied`, or how far it has come. Later versions of rustango may have more words.
    pub state: String,
    /// It has failed before anything of it was done, as one does whose gate is shut.
    pub is_untouched: bool,
    pub body: Body,
}

impl Row {
    pub fn is_applied(&self) -> bool {
        self.state == "applied"
    }

    /// Whether `id` is this one, or one whose place it has taken.
    pub fn is(&self, id: &str) -> bool {
        self.id == id || self.body.replaces.iter().any(|replaced| replaced == id)
    }
}

#[derive(Debug)]
pub(crate) struct Ledger {
    pub place: Place,
    /// In the order in which they ran. `None` if there is no such table, and the reason if nobody can tell.
    pub rows: Result<Option<Vec<Row>>, String>,
}

impl Ledger {
    /// rustango makes the ledger of a project or a registry with its first `dbmigrate apply`, even if that has nothing to
    /// do. The database of a tenant was found through the registry, so it is the right one, and only new.
    pub fn is_missing(&self) -> bool {
        matches!((&self.place, &self.rows), (Place::Project | Place::Registry, Ok(None)))
    }

    pub fn known(&self) -> &[Row] {
        self.rows.as_ref().ok().and_then(Option::as_ref).map_or(&[], Vec::as_slice)
    }

    fn applied(&self) -> BTreeSet<String> {
        let names = |row: &Row| -> Vec<String> {
            std::iter::once(&row.id).chain(&row.body.replaces).map(|id| APP.token(&row.app, id)).collect()
        };
        self.known().iter().filter(|row| row.is_applied()).flat_map(names).collect()
    }

    /// The command that takes back the row with this index.
    ///
    /// `--to` keeps the one that it names and takes back what descends from that, so it has to name a parent: another
    /// file of the app may be on another branch. The first file of an app has none, and only a number of steps is left.
    pub fn way_back(&self, index: usize) -> String {
        let rows = self.known();
        let (app, parents) = (&rows[index].app, &rows[index].body.parents);
        let is_parent = |row: &Row| row.app == *app && parents.iter().any(|parent| row.is(parent));
        let parent = rows.iter().rev().find(|row| is_parent(row) && row.is_applied() && !self.is_note(row));
        let how_far = parent.map_or_else(
            || rows[index..].iter().filter(|row| self.is_step(row)).count().to_string(),
            |row| format!("--to {app}:{}", row.id),
        );
        format!("manage dbmigrate down {how_far}{}", self.place.flag())
    }

    /// Whether it is a squash that was only noted, beside the files that it replaces. A new database has run it.
    fn is_note(&self, row: &Row) -> bool {
        self.known().iter().any(|other| other.app == row.app && row.body.replaces.contains(&other.id))
    }

    /// Whether `dbmigrate down N` counts it, in whatever state. It passes over what `adopt` has noted.
    fn is_step(&self, row: &Row) -> bool {
        row.body.base.is_none() && !self.is_note(row)
    }
}

#[derive(Debug)]
pub(crate) struct Ledgers(pub Vec<Ledger>);

impl Ledgers {
    /// Whether the database that `DATABASE_URL` names has no ledger, so that nobody can tell what it has.
    pub fn is_missing(&self) -> bool {
        self.0.iter().any(Ledger::is_missing)
    }

    /// What is applied wherever it belongs: for a tenant's migration that is with every active tenant.
    pub fn applied(&self) -> BTreeSet<String> {
        let mut all = BTreeSet::new();
        let mut tenants: Option<BTreeSet<String>> = None;
        for ledger in &self.0 {
            match &ledger.place {
                Place::Tenant { is_active: false, .. } => (),
                Place::Tenant { .. } => {
                    let here = ledger.applied();
                    tenants = Some(tenants.map_or_else(|| here.clone(), |others| &others & &here));
                }
                _ => all.extend(ledger.applied()),
            }
        }
        all.extend(tenants.into_iter().flatten());
        all
    }

    /// Where `token` is missing, if some tenants have it and others do not.
    pub fn lacking(&self, token: &str) -> String {
        let tenants: Vec<(&str, bool)> = self
            .0
            .iter()
            .filter_map(|ledger| match &ledger.place {
                Place::Tenant { slug, is_active: true, .. } => Some((slug.as_str(), ledger.applied().contains(token))),
                _ => None,
            })
            .collect();
        let without: Vec<&str> = tenants.iter().filter(|(_, has)| !has).map(|(slug, _)| *slug).collect();
        if without.len() == tenants.len() { String::new() } else { format!(" for {}", without.join(", ")) }
    }
}

/// The databases of the project, to read their ledgers.
#[derive(Clone)]
pub(crate) struct Databases {
    project: Pool,
    #[cfg(feature = "tenancy")]
    tenancy: Option<Tenancy>,
}

#[cfg(feature = "tenancy")]
#[derive(Clone)]
struct Tenancy {
    /// It opens the database of each tenant, also of one in maintenance. rustango puts a tenant there when it stops at a
    /// gate, and it is `clickhouse apply` that opens the gate.
    context: std::sync::Arc<std::sync::Mutex<CommandContext>>,
    /// The one that the command is for. `None` if it is for all, who share one database of ClickHouse.
    one: Option<(rustango::core::tenant::Org, Pool)>,
}

/// A program can have rustango's feature `tenancy` without ours, and this crate would then not know of the tenants. In
/// such a program the method of the same name that rustango has is taken instead of this one.
#[cfg(not(feature = "tenancy"))]
trait WithoutTenants {
    #[allow(dead_code, reason = "see above")]
    fn tenant_pools(&self) -> Option<()> {
        None
    }
}

#[cfg(not(feature = "tenancy"))]
impl WithoutTenants for CommandContext {}

impl Databases {
    /// # Errors
    /// [`Error::Refused`] when there are tenants and this crate was built without them.
    pub fn of(context: CommandContext) -> Result<Self> {
        #[cfg(not(feature = "tenancy"))]
        if context.tenant_pools().is_some() {
            let reason = "this project has tenants, and rustango-keephouse was built without them";
            let fix = "Add the feature \"tenancy\" to rustango-keephouse in Cargo.toml";
            return Err(keephouse_core::Refusal::new("feature-missing", reason).with_fix(fix).into());
        }
        Ok(Self {
            project: context.pool().clone(),
            #[cfg(feature = "tenancy")]
            tenancy: context.tenant_pools().is_some().then(|| Tenancy {
                one: context.tenant().cloned().zip(context.tenant_pool().cloned()),
                context: std::sync::Arc::new(context.into()),
            }),
        })
    }

    pub fn has_tenants(&self) -> bool {
        #[cfg(feature = "tenancy")]
        return self.tenancy.is_some();
        #[cfg(not(feature = "tenancy"))]
        false
    }

    /// # Errors
    /// When a ledger cannot be read, or may be where this user does not see it. The one of an inactive tenant is an
    /// exception, because its database may be gone for good: [`Ledger::rows`] says it.
    pub async fn read(&self, with_inactive: bool) -> Result<Ledgers> {
        #[cfg(feature = "tenancy")]
        if let Some(tenancy) = &self.tenancy {
            return self.read_tenants(tenancy, with_inactive).await;
        }
        #[cfg(not(feature = "tenancy"))]
        let _ = with_inactive;
        let rows = read(&self.project, &Place::Project, &[]).await.map_err(|why| wrong(&Place::Project, &why))?;
        Ok(Ledgers(vec![Ledger { place: Place::Project, rows: Ok(rows) }]))
    }

    #[cfg(feature = "tenancy")]
    async fn read_tenants(&self, tenancy: &Tenancy, with_inactive: bool) -> Result<Ledgers> {
        use rustango::core::tenant::{Org, StorageMode};
        use rustango::sql::FetcherPool as _;

        let orgs: Vec<Org> = Org::objects()
            .fetch(&self.project)
            .await
            .map_err(|e| Error::Other(format!("cannot read the tenants from the registry: {e}").into()))?;
        let schema = |org: &Org| {
            (org.storage_mode == StorageMode::Schema)
                .then(|| org.schema_name.clone().unwrap_or_else(|| org.slug.clone()))
        };
        let place = |org: &Org| Place::Tenant { slug: org.slug.clone(), is_active: org.active, schema: schema(org) };
        let of_tenants: Vec<String> = orgs.iter().filter_map(schema).collect();
        let rows = read(&self.project, &Place::Registry, &of_tenants).await;
        let rows = rows.map_err(|why| wrong(&Place::Registry, &why))?;
        let mut ledgers = vec![Ledger { place: Place::Registry, rows: Ok(rows) }];
        if let Some((org, pool)) = &tenancy.one {
            let place = place(org);
            let rows = read(pool, &place, &of_tenants).await.map_err(|why| wrong(&place, &why))?;
            ledgers.push(Ledger { place, rows: Ok(rows) });
            return Ok(Ledgers(ledgers));
        }
        for org in orgs.iter().filter(|org| org.active || with_inactive) {
            let place = place(org);
            let rows = match tenancy.open(org.slug.clone()).await {
                Ok(pool) => read(&pool, &place, &of_tenants).await,
                Err(why) => Err(why),
            };
            if let (Err(why), true) = (&rows, org.active) {
                return Err(wrong(&place, why));
            }
            ledgers.push(Ledger { place, rows });
        }
        Ok(Ledgers(ledgers))
    }
}

#[cfg(feature = "tenancy")]
impl Tenancy {
    async fn open(&self, slug: String) -> Result<Pool, String> {
        let context = self.context.clone();
        // On a thread of its own, because a future that holds the context cannot move to another one.
        let work = move || {
            let context = context.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            tokio::runtime::Handle::current().block_on(context.tenant_by_slug(&slug))
        };
        let opened = tokio::task::spawn_blocking(work).await.map_err(|error| error.to_string())?;
        opened.map(|(_, pool)| pool).map_err(|error| error.to_string())
    }
}

fn wrong(place: &Place, why: &str) -> Error {
    Error::Other(format!("cannot read rustango's table {TABLE}{}: {why}", place.at()).into())
}

/// `None` if there is no ledger, see [`Ledger::is_missing`]. `of_tenants` are the schemas of PostgreSQL in which tenants
/// have theirs.
async fn read(pool: &Pool, place: &Place, of_tenants: &[String]) -> Result<Option<Vec<Row>>, String> {
    let dialect = pool.dialect();
    let mut table = dialect.quote_ident(TABLE);
    match dialect.kind() {
        DialectKind::Postgres => {
            let Some(schema) = schema_with_ledger(pool, place, of_tenants).await? else { return Ok(None) };
            table = format!("{}.{table}", dialect.quote_ident(&schema));
        }
        DialectKind::Sqlite => {
            let sql = format!("SELECT name FROM sqlite_master WHERE type = 'table' AND name = '{TABLE}'");
            let found: Vec<(String,)> = raw_query_pool(&sql, Vec::new(), pool).await.map_err(|e| e.to_string())?;
            if found.is_empty() {
                return Ok(None);
            }
        }
        // MySQL says by itself whether there is no table or no right to read it.
        _ => (),
    }
    let sql = format!("SELECT app, id, state, pos, started_unit, applied_body FROM {table} ORDER BY seq");
    let rows: Vec<(String, String, String, i64, Option<i64>, String)> =
        match raw_query_pool(&sql, Vec::new(), pool).await {
            Ok(rows) => rows,
            Err(error) if is_missing_in_mysql(&error) => return Ok(None),
            Err(error) => return Err(error.to_string()),
        };
    let row = |(app, id, state, position, started, body): (String, String, String, i64, Option<i64>, String)| {
        let body = serde_json::from_str(&body).map_err(|e| format!("the text of {app}:{id} in it is no JSON: {e}"))?;
        // The position is that of the last part that was done, counted from 0.
        let is_untouched = state == "failed" && position < 0 && started.is_none();
        Ok(Row { app, id, state, is_untouched, body })
    };
    rows.into_iter().map(row).collect::<Result<_, String>>().map(Some)
}

fn is_missing_in_mysql(error: &ExecError) -> bool {
    let ExecError::Driver(error) = error else { return false };
    error.as_database_error().and_then(|error| error.code()).as_deref() == Some("42S02")
}

/// The schema that this user looks in, if it has the ledger. Another schema's is not ours, and the search path would
/// find it all the same: with tenants the registry's stands behind each of theirs. Every user can read these catalogs.
async fn schema_with_ledger(pool: &Pool, place: &Place, of_tenants: &[String]) -> Result<Option<String>, String> {
    let sql = format!(
        "SELECT coalesce(current_schema()::text, ''), coalesce(n.nspname::text, '') FROM (SELECT 1) one \
         LEFT JOIN (pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace) \
         ON c.relname = '{TABLE}' ORDER BY 2"
    );
    let rows: Vec<(String, String)> =
        raw_query_pool(&sql, Vec::new(), pool).await.map_err(|error| error.to_string())?;
    let Some((here, _)) = rows.first().cloned() else { return Err("the database says nothing".into()) };
    let with: Vec<&String> = rows.iter().map(|(_, schema)| schema).filter(|schema| !schema.is_empty()).collect();
    choose(&here, &with, place, of_tenants)
}

/// `here` is the schema that this user looks in, and `with` are those with a ledger.
fn choose(here: &str, with: &[&String], place: &Place, of_tenants: &[String]) -> Result<Option<String>, String> {
    if let Place::Tenant { schema: Some(schema), .. } = place {
        if schema != here {
            return Err(format!("its schema `{schema}` does not exist, or this user may not use it"));
        }
    } else if !with.iter().any(|schema| *schema == here) {
        let other = with.iter().find(|schema| !of_tenants.contains(schema)).map(|schema| schema.as_str());
        if other.is_some() || here.is_empty() {
            return Err(elsewhere(here, other, "run `manage dbmigrate apply` there first"));
        }
    }
    Ok(with.iter().any(|schema| *schema == here).then(|| here.to_owned()))
}

/// Why nobody can tell what a project without a ledger has applied.
pub(crate) fn no_ledger() -> String {
    format!(
        "the SQL database has no table {TABLE}. Either `dbmigrate` has never run on it, or DATABASE_URL names the \
             wrong one"
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// Rows as `app:id`, in the state `applied` unless `/` and another one follow.
    pub fn ledger(place: Place, rows: &[&str]) -> Ledger {
        let row = |text: &&str| {
            let (name, state) = text.split_once('/').unwrap_or((text, "applied"));
            let (app, id) = name.split_once(':').unwrap();
            Row {
                app: app.into(),
                id: id.into(),
                state: state.into(),
                is_untouched: state == "untouched",
                body: Body::default(),
            }
        };
        Ledger { place, rows: Ok(Some(rows.iter().map(row).collect())) }
    }

    pub fn tenant(slug: &str, is_active: bool) -> Place {
        Place::Tenant { slug: slug.into(), is_active, schema: None }
    }

    #[test]
    fn a_tenants_migration_counts_when_every_active_tenant_has_it() {
        let ledgers = Ledgers(vec![
            ledger(Place::Registry, &["billing:0001"]),
            ledger(tenant("acme", true), &["shop:0001", "shop:0002"]),
            ledger(tenant("big", true), &["shop:0001", "shop:0002/failed"]),
            ledger(tenant("gone", false), &[]),
        ]);
        assert_eq!(ledgers.applied().into_iter().collect::<Vec<_>>(), ["rustango:billing:0001", "rustango:shop:0001"]);
        assert_eq!(ledgers.lacking("rustango:shop:0002"), " for big");
        assert_eq!(ledgers.lacking("rustango:shop:0003"), "", "nobody has it");
        let none = Ledgers(vec![ledger(Place::Registry, &[]), ledger(tenant("gone", false), &["shop:0001"])]);
        assert!(none.applied().is_empty(), "no active tenant has it");
    }

    #[test]
    fn a_squash_stands_for_what_it_replaced() {
        let body = r#"{"replaces": ["0001", "0002"], "engine": 2}"#;
        let ledger = with_bodies(ledger(Place::Project, &["shop:0003_squash"]), &[body]);
        let rows = ledger.known();
        assert!(rows[0].is("0002") && rows[0].is("0003_squash") && !rows[0].is("0004"));
        let applied = Ledgers(vec![ledger]).applied();
        assert!(applied.contains("rustango:shop:0001") && applied.contains("rustango:shop:0003_squash"));
    }

    /// The rows of a ledger get the texts of their files.
    pub fn with_bodies(mut ledger: Ledger, bodies: &[&str]) -> Ledger {
        let Ok(Some(rows)) = &mut ledger.rows else { panic!() };
        for (row, body) in rows.iter_mut().zip(bodies) {
            row.body = serde_json::from_str(body).unwrap();
        }
        ledger
    }

    const SECOND: &str = r#"{"parents": ["0001"]}"#;

    #[test]
    fn the_way_back_keeps_the_parent_or_counts_the_steps() {
        let rows = &["shop:0001", "crm:0001", "shop:0002", "crm:0002"];
        let of = |place| with_bodies(ledger(place, rows), &["{}", "{}", SECOND, SECOND]);
        assert_eq!(of(Place::Project).way_back(2), "manage dbmigrate down --to shop:0001");
        assert_eq!(of(Place::Project).way_back(1), "manage dbmigrate down 3");
        assert_eq!(of(Place::Registry).way_back(3), "manage dbmigrate down --to crm:0001 --registry");
        assert_eq!(of(tenant("acme", true)).way_back(0), "manage dbmigrate down 4 --tenant acme");
    }

    /// `--to` takes back what descends from the file that it names, and nothing of another branch.
    #[test]
    fn the_way_back_from_a_branch_is_its_parent_and_not_what_ran_before() {
        let rows = &["shop:0001", "shop:0002_left", "shop:0002_right", "shop:0003"];
        let merged = r#"{"parents": ["0002_left", "0002_right"]}"#;
        let project = with_bodies(ledger(Place::Project, rows), &["{}", SECOND, SECOND, merged]);
        assert_eq!(project.way_back(2), "manage dbmigrate down --to shop:0001");
        assert_eq!(project.way_back(3), "manage dbmigrate down --to shop:0002_right");
        // The parent has another name after a squash.
        let squashed = with_bodies(
            ledger(Place::Project, &["shop:0003_squash", "shop:0004"]),
            &[r#"{"replaces": ["0001", "0002"]}"#, r#"{"parents": ["0002"]}"#],
        );
        assert_eq!(squashed.way_back(1), "manage dbmigrate down --to shop:0003_squash");
        // Where it was only noted, it comes after what it replaces.
        let noted = with_bodies(
            ledger(Place::Project, &["shop:0001", "shop:0002", "shop:0002_squash"]),
            &["{}", SECOND, r#"{"replaces": ["0001", "0002"]}"#],
        );
        assert_eq!(noted.way_back(1), "manage dbmigrate down --to shop:0001");
    }

    #[test]
    fn steps_are_counted_as_rustango_counts_them() {
        let rows = &["shop:0001", "crm:0001/failed", "crm:0002/untouched", "shop:0002_squash", "crm:0003_base"];
        let bodies = ["{}", "{}", "{}", r#"{"replaces": ["0001"]}"#, r#"{"base": {"migrations": 7}}"#];
        let project = with_bodies(ledger(Place::Project, rows), &bodies);
        assert_eq!(project.way_back(0), "manage dbmigrate down 3", "without the squash and the one of adopt");
        // On a new database a squash has run by itself.
        let new = with_bodies(ledger(Place::Project, &["shop:0002_squash"]), &[r#"{"replaces": ["0001"]}"#]);
        assert_eq!(new.way_back(0), "manage dbmigrate down 1");
    }

    #[test]
    fn a_ledger_in_another_schema_is_not_taken_for_none() {
        let own = Place::Tenant { slug: "big-co".into(), is_active: true, schema: Some("big".into()) };
        let of_tenants = ["acme".to_owned(), "big".to_owned()];
        let choose = |here: &str, with: &[&str], place: &Place| {
            let with: Vec<String> = with.iter().map(ToString::to_string).collect();
            choose(here, &with.iter().collect::<Vec<_>>(), place, &of_tenants)
        };
        for place in [Place::Project, Place::Registry, tenant("solo", true)] {
            assert_eq!(choose("public", &["public"], &place), Ok(Some("public".to_owned())), "{place:?}");
            assert_eq!(choose("postgres", &[], &place), Ok(None), "{place:?}");
            let error = choose("postgres", &["acme", "public"], &place).unwrap_err();
            assert!(error.contains("in the schema `public`, and this user looks in `postgres`"), "{place:?}: {error}");
            assert!(error.contains("USAGE"), "{error}");
        }
        assert_eq!(choose("public", &["acme", "big"], &Place::Registry), Ok(None), "those are of tenants");
        // The registry's is behind that of each tenant.
        assert_eq!(choose("big", &["public"], &own), Ok(None));
        assert_eq!(choose("big", &["big", "public"], &own), Ok(Some("big".to_owned())));
        assert!(choose("big-co", &["big-co"], &own).unwrap_err().contains("its schema `big` does not exist"));
        assert!(choose("", &["public"], &own).unwrap_err().contains("its schema `big` does not exist"));
        // It may not use the schema that has the ledger, so a search_path alone would not help.
        let error = choose("", &["acme", "public"], &Place::Project).unwrap_err();
        assert!(error.contains("in the schema `public`") && error.contains("Give it USAGE"), "{error}");
        assert!(choose("", &["acme"], &Place::Project).unwrap_err().contains("may not use any schema"));
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn a_ledger_that_cannot_be_read_is_no_empty_one() {
        let run = async |statements: &[&str]| {
            let pool = Pool::connect("sqlite::memory:").await.unwrap();
            for sql in statements {
                rustango::sql::raw_execute_pool(sql, Vec::new(), &pool).await.unwrap();
            }
            read(&pool, &Place::Project, &[]).await.map(|rows| rows.map(|rows| rows.len()))
        };
        assert_eq!(run(&[]).await, Ok(None));
        let table = "CREATE TABLE __rustango_migrations_v2 (app TEXT, id TEXT, seq INTEGER, state TEXT, pos INTEGER, \
                     started_unit INTEGER, applied_body TEXT)";
        assert_eq!(run(&[table]).await, Ok(Some(0)));
        let row = "INSERT INTO __rustango_migrations_v2 VALUES ('shop', '0001', 1, 'applied', 0, NULL, '{}')";
        assert_eq!(run(&[table, row]).await, Ok(Some(1)));
        assert!(run(&["CREATE TABLE __rustango_migrations_v2 (x INTEGER)"]).await.is_err());
        let error = run(&[table, &row.replace("{}", "{")]).await.unwrap_err();
        assert!(error.contains("shop:0001"), "{error}");
    }
}
