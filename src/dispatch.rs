//! The plugin's component side: the lifecycle hooks and each workload's state.
//!
//! This code runs on the component-model executor, outside tokio, so
//! everything that touches the database goes to tokio through
//! [`runtime::on_tokio`].

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::hash::BuildHasher as _;
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};

use anyhow::Context as _;
use tracing::{debug, info};

use crate::bindings::exports::wasmcloud::host::workload_lifecycle::{
    InterfaceBinding, WorkloadInfo,
};
use crate::bindings::exports::wasmcloud::mysql::types::Error;
use crate::bindings::wasmcloud::host::identity;
use crate::config::Settings;
use crate::db::{self, Database, Ended};
use crate::runtime;

/// What a call from an import without a connection returns.
const NO_BINDING: &str = "this workload has no wasmcloud:mysql binding for this import";

/// The most distinct statements one workload may have prepared, so that a
/// guest preparing generated text cannot grow the plugin without limit.
const MAX_PREPARED: usize = 1000;

/// Which of a workload's imports: `None` for the plain one, or the
/// `(implements ..)` label of a named one.
type Label = Option<String>;

/// One workload's pools, one per import, and its prepared statements.
#[derive(Default)]
struct Binding {
    databases: BTreeMap<Label, Database>,
    statements: Statements,
}

/// A workload's prepared statements, and the import each was prepared through.
/// A token is this instance's random number and the statement's position, so
/// that a token from before a plugin restart is unknown rather than naming
/// whatever was prepared first since.
#[derive(Default)]
struct Statements(Vec<(Label, String)>);

impl Statements {
    fn nonce() -> u64 {
        static NONCE: LazyLock<u64> = LazyLock::new(|| RandomState::new().hash_one(0u8));
        *NONCE
    }

    /// The token for `sql`, the same one for the same text and import.
    fn add(&mut self, label: Label, sql: String) -> Result<String, Error> {
        let statement = (label, sql);
        let index = match self.0.iter().position(|known| *known == statement) {
            Some(index) => index,
            None if self.0.len() < MAX_PREPARED => {
                self.0.push(statement);
                self.0.len() - 1
            }
            None => {
                return Err(Error::Other(format!(
                    "this workload already has {MAX_PREPARED} prepared statements"
                )));
            }
        };
        Ok(format!("{:016x}-{index}", Self::nonce()))
    }

    /// The statement `token` names, if it was prepared through this import: a
    /// statement checked against one server is never run on another.
    fn get(&self, label: &Label, token: &str) -> Option<&String> {
        let (nonce, index) = token.split_once('-')?;
        if u64::from_str_radix(nonce, 16).ok()? != Self::nonce() {
            return None;
        }
        let (prepared_on, sql) = self.0.get(index.parse::<usize>().ok()?)?;
        (prepared_on == label).then_some(sql)
    }
}

/// Every bound workload, by workload id.
static BINDINGS: Mutex<BTreeMap<String, Binding>> = Mutex::new(BTreeMap::new());

/// Locks [`BINDINGS`], carrying on past a panic in another holder: the map is
/// valid between any two statements. Never held across an await.
fn bindings() -> MutexGuard<'static, BTreeMap<String, Binding>> {
    BINDINGS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The config of each of a workload's imports that needs a connection. A
/// workload may spread one import's config over several entries; together they
/// are its config.
fn connections(entries: Vec<InterfaceBinding>) -> BTreeMap<Label, HashMap<String, String>> {
    let mut imports: BTreeMap<Label, (bool, HashMap<String, String>)> = BTreeMap::new();
    for entry in entries {
        if entry.namespace != "wasmcloud" || entry.package != "mysql" {
            continue;
        }
        let (calls, config) = imports.entry(entry.name).or_default();
        // `types` has no functions. A workload with only named imports still
        // declares it plainly, and that connects nowhere.
        *calls |= entry.interfaces.is_empty()
            || entry
                .interfaces
                .iter()
                .any(|name| ["query", "prepared", "transactions"].contains(&name.as_str()));
        config.extend(entry.config);
    }
    imports
        .into_iter()
        .filter_map(|(label, (calls, config))| calls.then_some((label, config)))
        .collect()
}

/// Opens a pool for each of the workload's imports. An unreachable server, a
/// refused login or a bad config fails the deployment, not the first query.
pub(crate) async fn bind(workload: WorkloadInfo) -> Result<(), String> {
    let id = workload.id;
    let mut binding = Binding::default();
    // The host has already laid the workload's config over the operator's, and
    // refused a workload that sets a key the operator owns.
    for (label, config) in connections(workload.interfaces) {
        match open(&id, &label, config).await {
            Ok(database) => {
                binding.databases.insert(label, database);
            }
            Err(e) => {
                close(binding);
                let import = label.map(|l| format!(", import `{l}`")).unwrap_or_default();
                return Err(format!("workload `{id}`{import}: {e:#}"));
            }
        }
    }
    if binding.databases.is_empty() {
        return Ok(());
    }
    // A binding already here is one whose unbind never ran.
    let stale = bindings().insert(id, binding);
    if let Some(stale) = stale {
        close(stale);
    }
    Ok(())
}

async fn open(
    id: &str,
    label: &Label,
    config: HashMap<String, String>,
) -> anyhow::Result<Database> {
    let settings = Settings::from_map(&config).context("invalid wasmcloud:mysql configuration")?;
    let server = format!("{}:{}", settings.host, settings.options.get_port());
    info!(
        workload.id = id, import = ?label, %server, database = settings.database,
        tls = settings.tls, "workload is binding, connecting to MySQL"
    );
    let database = runtime::on_tokio(Database::connect(settings))
        .await
        .with_context(|| format!("could not connect to MySQL at {server}"))?;
    info!(workload.id = id, import = ?label, %server, "connected to MySQL, pool is ready");
    Ok(database)
}

/// Drops the workload's statements and closes its pools.
pub(crate) async fn unbind(id: String) {
    let removed = bindings().remove(&id);
    if let Some(binding) = removed {
        close(binding);
        debug!(workload.id = %id, "closing wasmcloud:mysql pools");
    }
}

/// Closes in the background: a pool closes only once its calls have finished,
/// and the workload's teardown does not wait on a slow query.
fn close(binding: Binding) {
    for database in binding.databases.into_values() {
        runtime::spawn(database.close());
    }
}

/// Runs `work` on tokio against the database of the import being called.
pub(crate) async fn with_database<T, F>(work: impl FnOnce(Database) -> F) -> Result<T, Error>
where
    F: Future<Output = Result<T, Error>> + Send + 'static,
    T: Send + 'static,
{
    let workload = identity::get_workload_id();
    let label = identity::get_binding_name();
    let database = bindings()
        .get(&workload)
        .and_then(|binding| binding.databases.get(&label).cloned());
    let Some(database) = database else {
        return Err(Error::Other(NO_BINDING.to_string()));
    };
    runtime::on_tokio(work(database)).await
}

/// Has the database check `sql`, then remembers it for the calling workload.
pub(crate) async fn prepare(sql: String) -> Result<String, Error> {
    let workload = identity::get_workload_id();
    let label = identity::get_binding_name();
    let text = sql.clone();
    with_database(|database| async move { database.prepare(text).await }).await?;
    match bindings().get_mut(&workload) {
        Some(binding) => binding.statements.add(label, sql),
        None => Err(Error::Other(NO_BINDING.to_string())),
    }
}

/// An open transaction, as a workload holds it. Dropping it undoes it, unless
/// it already ended.
pub(crate) struct Transaction(db::Transaction);

impl Transaction {
    pub(crate) fn new(transaction: db::Transaction) -> Self {
        Self(transaction)
    }

    /// Runs `work` on tokio against the transaction.
    pub(crate) async fn with<T, F>(&self, work: impl FnOnce(db::Transaction) -> F) -> T
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        runtime::on_tokio(work(self.0.clone())).await
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        let transaction = self.0.clone();
        runtime::spawn(async move {
            transaction.undo(Ended::RolledBack).await;
        });
    }
}

/// The text of a statement the calling workload prepared through this import.
pub(crate) fn prepared(token: &str) -> Result<String, Error> {
    let label = identity::get_binding_name();
    bindings()
        .get(&identity::get_workload_id())
        .and_then(|binding| binding.statements.get(&label, token).cloned())
        .ok_or(Error::UnknownPreparedStatement)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(name: Option<&str>, interface: &str, url: Option<&str>) -> InterfaceBinding {
        InterfaceBinding {
            namespace: "wasmcloud".into(),
            package: "mysql".into(),
            interfaces: vec![interface.into()],
            version: None,
            name: name.map(Into::into),
            external_id: None,
            config: url
                .map(|url| ("url".to_string(), url.to_string()))
                .into_iter()
                .collect(),
        }
    }

    #[test]
    fn each_import_that_can_be_called_has_its_own_config() {
        let found = connections(vec![
            entry(None, "types", None),
            entry(Some("a"), "query", Some("mysql://a")),
            entry(Some("a"), "prepared", None),
            entry(Some("b"), "query", Some("mysql://b")),
            entry(Some("c"), "transactions", Some("mysql://c")),
        ]);
        // The plain entry declares only `types`, so it connects nowhere.
        assert_eq!(
            found.keys().collect::<Vec<_>>(),
            [&Some("a".into()), &Some("b".into()), &Some("c".into())]
        );
        assert_eq!(found[&Some("a".into())]["url"], "mysql://a");
        assert_eq!(found[&Some("b".into())]["url"], "mysql://b");
    }

    #[test]
    fn the_same_text_gets_the_same_token() {
        let mut statements = Statements::default();
        let first = statements.add(None, "select 1".into()).unwrap();
        let second = statements.add(None, "select 2".into()).unwrap();
        assert_ne!(first, second);
        assert_eq!(statements.add(None, "select 1".into()).unwrap(), first);
        assert_eq!(statements.get(&None, &second).unwrap(), "select 2");
    }

    #[test]
    fn a_token_runs_only_through_the_import_that_prepared_it() {
        let mut statements = Statements::default();
        let plain = statements.add(None, "select 1".into()).unwrap();
        let named = statements.add(Some("a".into()), "select 1".into()).unwrap();
        assert_ne!(plain, named);
        assert!(statements.get(&None, &named).is_none());
        assert!(statements.get(&Some("a".into()), &plain).is_none());
        assert!(statements.get(&Some("b".into()), &named).is_none());
    }

    #[test]
    fn a_token_this_instance_did_not_issue_is_unknown() {
        let mut statements = Statements::default();
        let token = statements.add(None, "select 1".into()).unwrap();
        let stale = format!("{:016x}-0", Statements::nonce().wrapping_add(1));
        for unknown in [stale.as_str(), "", "0", "x-0", &format!("{token}9")] {
            assert!(statements.get(&None, unknown).is_none(), "{unknown:?}");
        }
    }

    #[test]
    fn a_workload_cannot_prepare_without_limit() {
        let mut statements = Statements::default();
        for n in 0..MAX_PREPARED {
            statements.add(None, format!("select {n}")).unwrap();
        }
        assert!(statements.add(None, "select 'one more'".into()).is_err());
        assert!(statements.add(None, "select 0".into()).is_ok());
    }
}
