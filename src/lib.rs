//! `wasmcloud:mysql` as a host component plugin: query MySQL from workloads.
//!
//! The plugin is a Wasm component the host loads at start, modelled on the
//! `wasmcloud:postgres` host plugin. Each of a workload's imports of
//! `wasmcloud:mysql/query`, `/prepared` and `/transactions`, plain or
//! `(implements ..)` named, gets its own connection pool, opened when the
//! workload deploys.
//!
//! It is one long-lived instance on one thread, in two halves:
//!
//! - **tokio** runs sqlx: [`db`] holds each pool and runs the statements, and
//!   [`runtime`] gives tokio the thread in short slices.
//! - The **component-model executor** takes the calls and lifecycle hooks:
//!   [`dispatch`].
//!
//! [`config`] reads a binding's config, and [`convert`] maps values between
//! WIT and sqlx.

mod bindings {
    wit_bindgen::generate!({
        world: "plugin",
        generate_all,
    });
}

mod config;
mod convert;
mod db;
mod dispatch;
mod log;
mod runtime;

use bindings::exports::wasi::cli::run::Guest as RunGuest;
use bindings::exports::wasmcloud::host::workload_lifecycle::{
    Guest as LifecycleGuest, WorkloadInfo,
};
use bindings::exports::wasmcloud::mysql::prepared::Guest as PreparedGuest;
use bindings::exports::wasmcloud::mysql::query::{Guest as QueryGuest, QueryResult};
use bindings::exports::wasmcloud::mysql::transactions::{
    self, Guest as TransactionsGuest, GuestTransaction,
};
use bindings::exports::wasmcloud::mysql::types::{Error, ExecResult, MysqlValue};

struct Component;

impl QueryGuest for Component {
    async fn query(query: String, params: Vec<MysqlValue>) -> Result<QueryResult, Error> {
        log::init();
        dispatch::with_database(|database| async move { database.query(query, params).await }).await
    }

    async fn query_batch(query: String) -> Result<(), Error> {
        log::init();
        dispatch::with_database(|database| async move { database.query_batch(query).await }).await
    }
}

impl PreparedGuest for Component {
    async fn prepare(statement: String) -> Result<String, Error> {
        log::init();
        dispatch::prepare(statement).await
    }

    async fn exec(stmt_token: String, params: Vec<MysqlValue>) -> Result<ExecResult, Error> {
        log::init();
        let sql = dispatch::prepared(&stmt_token)?;
        dispatch::with_database(|database| async move { database.exec(sql, params).await }).await
    }
}

impl TransactionsGuest for Component {
    type Transaction = dispatch::Transaction;

    async fn begin() -> Result<transactions::Transaction, Error> {
        log::init();
        let transaction =
            dispatch::with_database(|database| async move { database.begin().await }).await?;
        Ok(transactions::Transaction::new(dispatch::Transaction::new(
            transaction,
        )))
    }
}

impl GuestTransaction for dispatch::Transaction {
    async fn query(&self, query: String, params: Vec<MysqlValue>) -> Result<QueryResult, Error> {
        self.with(|transaction| async move { transaction.query(query, params).await })
            .await
    }

    async fn exec(&self, query: String, params: Vec<MysqlValue>) -> Result<ExecResult, Error> {
        self.with(|transaction| async move { transaction.exec(query, params).await })
            .await
    }

    async fn commit(&self) -> Result<(), Error> {
        self.with(|transaction| async move { transaction.commit().await })
            .await
    }

    async fn rollback(&self) -> Result<(), Error> {
        self.with(|transaction| async move { transaction.rollback().await })
            .await
    }
}

impl LifecycleGuest for Component {
    async fn on_workload_bind(workload: WorkloadInfo) -> Result<(), String> {
        log::init();
        dispatch::bind(workload).await
    }

    async fn on_workload_unbind(id: String) {
        log::init();
        dispatch::unbind(id).await;
    }
}

impl RunGuest for Component {
    async fn run() -> Result<(), ()> {
        log::init();
        tracing::info!("plugin started");
        runtime::drive().await;
        Ok(())
    }
}

bindings::export!(Component with_types_in bindings);
