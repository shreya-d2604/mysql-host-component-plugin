//! One binding's connection pool, and the statements and transactions run on
//! it. Everything here is sqlx, so it all runs on tokio.

use std::net::{IpAddr, ToSocketAddrs as _};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, anyhow};
use futures::TryStreamExt as _;
use log::LevelFilter;
use sqlx::mysql::{
    MySql, MySqlConnectOptions, MySqlConnection, MySqlDatabaseError, MySqlPool, MySqlPoolOptions,
    MySqlSslMode, MySqlStatement,
};
use sqlx::pool::PoolConnection;
use sqlx::{
    AssertSqlSafe, Column as _, ConnectOptions as _, Connection as _, Either, Executor as _,
    Row as _, SqlSafeStr as _, Statement as _,
};
use tokio::sync::Mutex;
use tokio::time::Instant;
use tokio::time::error::Elapsed;
use tracing::debug;

use crate::bindings::exports::wasmcloud::mysql::query::QueryResult;
use crate::bindings::exports::wasmcloud::mysql::types::{DbError, Error, ExecResult, MysqlValue};
use crate::config::Settings;
use crate::convert;

/// How long a deployment waits for one address to accept a login.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a call waits for a free connection.
const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a statement takes before its log line calls it slow.
const SLOW_STATEMENT: Duration = Duration::from_secs(1);
/// How long a transaction may stay open. It holds a connection and row locks,
/// and a workload that crashes never says it is done.
const TRANSACTION_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub(crate) struct Database {
    pool: MySqlPool,
    max_rows: u32,
}

impl Database {
    /// Logs in once, so that an unreachable server, a refused login or a
    /// missing database fails here, then sets up the pool.
    pub(crate) async fn connect(settings: Settings) -> anyhow::Result<Self> {
        // Resolved here, and sqlx is given an address: for a name, tokio
        // looks it up on a helper thread, and WASI has none.
        let addresses = (settings.host.as_str(), settings.options.get_port())
            .to_socket_addrs()
            .with_context(|| format!("could not resolve `{}`", settings.host))?;
        let mut failure = anyhow!("`{}` resolved to no address", settings.host);
        for address in addresses {
            let options = options(&settings, address.ip());
            match tokio::time::timeout(CONNECT_TIMEOUT, options.connect()).await {
                Ok(Ok(connection)) => {
                    // The login worked; a failed goodbye changes nothing.
                    let _ = connection.close().await;
                    let pool = MySqlPoolOptions::new()
                        .max_connections(settings.pool_size)
                        .acquire_timeout(ACQUIRE_TIMEOUT)
                        .after_connect(|_, _| {
                            Box::pin(async {
                                debug!("pool opened a connection to MySQL");
                                Ok(())
                            })
                        })
                        .connect_lazy_with(options);
                    return Ok(Self {
                        pool,
                        max_rows: settings.max_rows,
                    });
                }
                // As text: sqlx repeats a database error as its own source.
                Ok(Err(e)) => failure = anyhow!("{e}"),
                Err(_) => failure = anyhow!("timed out after {CONNECT_TIMEOUT:?}"),
            }
        }
        Err(failure)
    }

    /// Closes the pool, once the calls still using it have finished.
    pub(crate) async fn close(self) {
        self.pool.close().await;
    }

    pub(crate) async fn query(
        &self,
        sql: String,
        params: Vec<MysqlValue>,
    ) -> Result<QueryResult, Error> {
        let mut connection = self.acquire().await?;
        let result = fetch(&mut connection, sql, params, self.max_rows).await;
        if result.as_ref().is_err_and(left_unread) {
            // The rest of the result is still on the wire, and may be huge.
            // Dropping the connection is cheaper than reading it.
            connection.close_on_drop();
            return result;
        }
        tidy(&mut connection, result).await
    }

    pub(crate) async fn query_batch(&self, sql: String) -> Result<(), Error> {
        let mut connection = self.acquire().await?;
        // A batch can leave the session changed (`USE`, `SET`, an open
        // transaction), so no later call gets this connection.
        connection.close_on_drop();
        // `raw_sql` uses the text protocol, which allows several statements.
        sqlx::raw_sql(AssertSqlSafe(sql))
            .execute(&mut *connection)
            .await
            .map_err(to_wit)?;
        Ok(())
    }

    /// Has the server check `sql`.
    pub(crate) async fn prepare(&self, sql: String) -> Result<(), Error> {
        let mut connection = self.acquire().await?;
        (&mut *connection)
            .prepare(AssertSqlSafe(sql).into_sql_str())
            .await
            .map_err(to_wit)?;
        Ok(())
    }

    pub(crate) async fn exec(
        &self,
        sql: String,
        params: Vec<MysqlValue>,
    ) -> Result<ExecResult, Error> {
        let mut connection = self.acquire().await?;
        let result = execute(&mut connection, sql, params).await;
        tidy(&mut connection, result).await
    }

    /// Opens a transaction on a connection of its own.
    pub(crate) async fn begin(&self) -> Result<Transaction, Error> {
        let mut connection = self.acquire().await?;
        // Rather than `START TRANSACTION`: with `autocommit` off, the work after
        // a statement that saves by itself is still held.
        if let Err(e) = sqlx::raw_sql("SET autocommit = 0")
            .execute(&mut *connection)
            .await
        {
            connection.close_on_drop();
            return Err(to_wit(e));
        }
        let transaction = Transaction {
            state: Arc::new(Mutex::new(Ok(connection))),
            deadline: Instant::now() + TRANSACTION_TIMEOUT,
            max_rows: self.max_rows,
        };
        // Undoes the transaction when its time is up, or when the pool starts
        // closing, which would otherwise wait for it.
        let watched = transaction.clone();
        let closing = self.pool.close_event();
        tokio::spawn(async move {
            let why = tokio::select! {
                () = tokio::time::sleep_until(watched.deadline) => Ended::TimedOut,
                () = closing => Ended::Closed,
            };
            watched.undo(why).await;
        });
        Ok(transaction)
    }

    async fn acquire(&self) -> Result<PoolConnection<MySql>, Error> {
        self.pool.acquire().await.map_err(to_wit)
    }
}

/// The settings as sqlx takes them, aimed at one address of the host.
fn options(settings: &Settings, address: IpAddr) -> MySqlConnectOptions {
    let options = settings
        .options
        .clone()
        .host(&address.to_string())
        // What the certificate is checked against, in place of the address.
        .tls_sni_servername(&settings.host)
        .database(&settings.database)
        .ssl_mode(if settings.tls {
            MySqlSslMode::VerifyIdentity
        } else {
            MySqlSslMode::Disabled
        })
        // Debug only, slow ones too: statement text can hold data. The values
        // of `?` parameters are never logged.
        .log_statements(LevelFilter::Debug)
        .log_slow_statements(LevelFilter::Debug, SLOW_STATEMENT);
    match &settings.ssl_ca {
        Some(pem) => options.ssl_ca_from_pem(pem.clone().into_bytes()),
        None => options,
    }
}

/// How a transaction ended.
#[derive(Clone, Copy)]
pub(crate) enum Ended {
    Committed,
    CommitFailed,
    RolledBack,
    Failed,
    TimedOut,
    Closed,
}

impl Ended {
    fn error(self) -> Error {
        let how = match self {
            Self::Committed => "it was committed",
            Self::CommitFailed => "its commit failed",
            Self::RolledBack => "it was rolled back",
            Self::Failed => "a statement in it failed, so it was rolled back",
            Self::TimedOut => "it passed its time limit, so it was rolled back",
            Self::Closed => "its pool is closing, so it was rolled back",
        };
        Error::Other(format!("the transaction has ended: {how}"))
    }
}

/// The connection while a transaction is open, then how it ended.
type State = Result<PoolConnection<MySql>, Ended>;

/// Takes the connection of an open transaction, which is `how` it ends.
fn take(state: &mut State, how: Ended) -> Result<PoolConnection<MySql>, Ended> {
    match state {
        Ok(_) => std::mem::replace(state, Err(how)),
        Err(before) => Err(*before),
    }
}

/// A transaction and the connection it keeps until it ends. Clones are the same
/// transaction.
#[derive(Clone)]
pub(crate) struct Transaction {
    state: Arc<Mutex<State>>,
    deadline: Instant,
    max_rows: u32,
}

impl Transaction {
    pub(crate) async fn query(
        &self,
        sql: String,
        params: Vec<MysqlValue>,
    ) -> Result<QueryResult, Error> {
        let mut state = self.state.lock().await;
        let connection = state.as_mut().map_err(|ended| ended.error())?;
        let work = fetch(connection, sql, params, self.max_rows);
        let result = tokio::time::timeout_at(self.deadline, work).await;
        settle(&mut state, result).await
    }

    pub(crate) async fn exec(
        &self,
        sql: String,
        params: Vec<MysqlValue>,
    ) -> Result<ExecResult, Error> {
        let mut state = self.state.lock().await;
        let connection = state.as_mut().map_err(|ended| ended.error())?;
        let work = execute(connection, sql, params);
        let result = tokio::time::timeout_at(self.deadline, work).await;
        settle(&mut state, result).await
    }

    pub(crate) async fn commit(&self) -> Result<(), Error> {
        let mut state = self.state.lock().await;
        let mut connection = take(&mut state, Ended::CommitFailed).map_err(Ended::error)?;
        end(&mut connection, true).await?;
        *state = Err(Ended::Committed);
        Ok(())
    }

    /// Succeeds if the transaction's work is undone, now or already.
    pub(crate) async fn rollback(&self) -> Result<(), Error> {
        match self.undo(Ended::RolledBack).await {
            ended @ (Ended::Committed | Ended::CommitFailed) => Err(ended.error()),
            _ => Ok(()),
        }
    }

    /// Undoes the transaction if it is still open, and says how it ended.
    pub(crate) async fn undo(&self, how: Ended) -> Ended {
        let mut state = self.state.lock().await;
        match take(&mut state, how) {
            Ok(mut connection) => {
                // A connection that cannot roll back is closed, which does.
                let _ = end(&mut connection, false).await;
                how
            }
            Err(before) => before,
        }
    }
}

/// Ends the transaction unless its statement succeeded: a failure may already
/// have undone some of it, as a deadlock does, and the rest must not be saved.
async fn settle<T>(
    state: &mut State,
    result: Result<Result<T, Error>, Elapsed>,
) -> Result<T, Error> {
    let (how, error) = match result {
        Ok(Ok(done)) => return Ok(done),
        Ok(Err(error)) => (Ended::Failed, error),
        Err(_) => (Ended::TimedOut, Error::Timeout),
    };
    if let Ok(mut connection) = take(state, how) {
        if matches!(how, Ended::TimedOut) || left_unread(&error) {
            // The statement or its result is still on the wire.
            connection.close_on_drop();
        } else {
            let _ = end(&mut connection, false).await;
        }
    }
    Err(error)
}

/// Runs one statement and collects its rows.
async fn fetch(
    connection: &mut MySqlConnection,
    sql: String,
    params: Vec<MysqlValue>,
    max_rows: u32,
) -> Result<QueryResult, Error> {
    let statement = prepare_for(connection, sql, params.len()).await?;
    // Taken from the prepared statement, so that an empty result still names
    // its columns.
    let mut columns = names(statement.columns());
    let mut stream = statement
        .query_with(convert::arguments(params)?)
        .fetch(connection);
    let mut rows = Vec::new();
    while let Some(row) = stream.try_next().await.map_err(to_wit)? {
        if rows.len() >= max_rows as usize {
            return Err(Error::TooManyRows(max_rows));
        }
        if rows.is_empty() {
            columns = names(row.columns());
        }
        rows.push(convert::row(&row)?);
    }
    Ok(QueryResult { rows, columns })
}

/// Runs one statement for its effect.
async fn execute(
    connection: &mut MySqlConnection,
    sql: String,
    params: Vec<MysqlValue>,
) -> Result<ExecResult, Error> {
    let statement = prepare_for(connection, sql, params.len()).await?;
    let done = statement
        .query_with(convert::arguments(params)?)
        .execute(connection)
        .await
        .map_err(to_wit)?;
    Ok(ExecResult {
        rows_affected: done.rows_affected(),
        last_insert_id: done.last_insert_id(),
    })
}

/// Whether a statement stopped with part of its result unread.
fn left_unread(error: &Error) -> bool {
    matches!(
        error,
        Error::TooManyRows(_) | Error::ValueConversionFailed(_)
    )
}

/// Runs after a statement whose connection goes back to the pool, since it, or a
/// procedure it called, may have left a transaction open or turned autocommit
/// off. Work still waiting is saved if the statement worked and undone if it
/// failed.
async fn tidy<T>(
    connection: &mut PoolConnection<MySql>,
    result: Result<T, Error>,
) -> Result<T, Error> {
    match end(connection, result.is_ok()).await {
        Ok(()) => result,
        // A statement that failed keeps its own error. One that worked takes
        // this one: its work may not be saved.
        Err(e) => result.and(Err(e)),
    }
}

/// Ends any open transaction, saving its work if `save` and undoing it if not,
/// and turns autocommit on. A connection this fails on is closed, so that no
/// later call gets one that may still hold work.
async fn end(connection: &mut PoolConnection<MySql>, save: bool) -> Result<(), Error> {
    // `NO CHAIN NO RELEASE` overrides `completion_type`, under which a bare
    // `COMMIT` opens the next transaction or hangs up.
    let sql = if save {
        "COMMIT AND NO CHAIN NO RELEASE; SET autocommit = 1"
    } else {
        "ROLLBACK AND NO CHAIN NO RELEASE; SET autocommit = 1"
    };
    match sqlx::raw_sql(sql).execute(&mut **connection).await {
        Ok(_) => Ok(()),
        Err(e) => {
            connection.close_on_drop();
            Err(to_wit(e))
        }
    }
}

/// Prepares `sql`, which sqlx caches per connection, and checks that it takes
/// `given` parameters.
async fn prepare_for(
    connection: &mut MySqlConnection,
    sql: String,
    given: usize,
) -> Result<MySqlStatement, Error> {
    let statement = connection
        .prepare(AssertSqlSafe(sql).into_sql_str())
        .await
        .map_err(to_wit)?;
    match statement.parameters() {
        Some(Either::Right(wanted)) if wanted != given => Err(Error::InvalidParams(format!(
            "the statement takes {wanted} parameters, but {given} were given"
        ))),
        _ => Ok(statement),
    }
}

fn names(columns: &[sqlx::mysql::MySqlColumn]) -> Vec<String> {
    columns.iter().map(|c| c.name().to_owned()).collect()
}

fn to_wit(error: sqlx::Error) -> Error {
    match error {
        sqlx::Error::Database(e) => match e.try_downcast_ref::<MySqlDatabaseError>() {
            Some(e) => Error::QueryFailed(DbError {
                code: e.code().unwrap_or_default().to_string(),
                number: e.number(),
                message: e.message().to_string(),
            }),
            None => Error::Other(e.to_string()),
        },
        sqlx::Error::PoolTimedOut => Error::Timeout,
        e @ (sqlx::Error::Io(_) | sqlx::Error::PoolClosed) => {
            Error::ConnectionFailed(e.to_string())
        }
        sqlx::Error::Encode(e) => Error::InvalidParams(e.to_string()),
        e => Error::Other(e.to_string()),
    }
}
