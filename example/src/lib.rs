//! Notes over HTTP, kept in MySQL through the `wasmcloud:mysql` plugin, and
//! cinema seats, booked in a transaction.
//!
//! - `POST /init` creates the table.
//! - `POST /notes` saves the request body as a note and answers its id.
//! - `GET /notes` lists the notes, one `id<TAB>text` line each.
//! - `PUT /notes/{id}` replaces a note's text with the request body.
//! - `DELETE /notes/{id}` deletes a note.
//! - `POST /seats/init` creates the seats and tickets tables, with seats A1 to
//!   A3 free. Run again, it frees them all.
//! - `GET /seats` lists the seats, and whose ticket each one is.
//! - `POST /book/{seat}?owner=Sam` takes the seat and writes the ticket, in one
//!   transaction. With `&crash=1` it stops between the two, so neither is
//!   saved.

mod bindings {
    wit_bindgen::generate!({
        world: "notes",
        generate_all
    });
}

use bindings::exports::wasi::http::handler::Guest;
use bindings::wasi::http::types::{ErrorCode, Fields, Method, Request, Response};
use bindings::wasmcloud::mysql::types::{Error, ExecResult, MysqlValue};
use bindings::wasmcloud::mysql::{prepared, query, transactions};

struct Component;

impl Guest for Component {
    async fn handle(request: Request) -> Result<Response, ErrorCode> {
        let method = request.get_method();
        let path = request.get_path_with_query().unwrap_or_default();
        let (route, params) = path.split_once('?').unwrap_or((&path, ""));
        let answer = match (method, route) {
            (Method::Post, "/init") => init().await.map(ok),
            (Method::Post, "/notes") => add(body(request).await).await.map(ok),
            (Method::Get, "/notes") => list().await.map(ok),
            (Method::Put, r) if r.starts_with("/notes/") => {
                change(&r["/notes/".len()..], body(request).await).await
            }
            (Method::Delete, r) if r.starts_with("/notes/") => remove(&r["/notes/".len()..]).await,
            (Method::Post, "/seats/init") => init_seats().await.map(ok),
            (Method::Get, "/seats") => seats().await.map(ok),
            (Method::Post, r) if r.starts_with("/book/") => {
                book(&r["/book/".len()..], params).await
            }
            _ => return Ok(respond(404, "not found\n".to_string())),
        };
        Ok(match answer {
            Ok((status, text)) => respond(status, text),
            Err(e) => respond(500, format!("{e:?}\n")),
        })
    }
}

fn ok(text: String) -> (u16, String) {
    (200, text)
}

async fn init() -> Result<String, Error> {
    // `query-batch` takes no parameters, so it only ever gets fixed text.
    query::query_batch(
        "CREATE TABLE IF NOT EXISTS notes (\
           id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY, \
           text TEXT NOT NULL\
         )"
        .to_string(),
    )
    .await?;
    Ok("ready\n".to_string())
}

async fn add(text: String) -> Result<String, Error> {
    let insert = prepared::prepare("INSERT INTO notes (text) VALUES (?)".to_string()).await?;
    let done = prepared::exec(insert, vec![MysqlValue::Text(text)]).await?;
    Ok(format!("{}\n", done.last_insert_id))
}

async fn list() -> Result<String, Error> {
    let result = query::query(
        "SELECT id, text FROM notes ORDER BY id LIMIT ?".to_string(),
        vec![MysqlValue::IntUnsigned(100)],
    )
    .await?;
    let mut lines = String::new();
    for row in result.rows {
        if let [MysqlValue::BigintUnsigned(id), MysqlValue::Text(text)] = row.as_slice() {
            lines.push_str(&format!("{id}\t{text}\n"));
        }
    }
    Ok(lines)
}

async fn change(id: &str, text: String) -> Result<(u16, String), Error> {
    let Ok(id) = id.parse::<u64>() else {
        return Ok((404, "not found\n".to_string()));
    };
    let done = exec(
        "UPDATE notes SET text = ? WHERE id = ?",
        vec![MysqlValue::Text(text), MysqlValue::BigintUnsigned(id)],
    )
    .await?;
    Ok(match done.rows_affected {
        0 => (404, format!("no note {id}\n")),
        _ => (200, format!("updated {id}\n")),
    })
}

async fn remove(id: &str) -> Result<(u16, String), Error> {
    let Ok(id) = id.parse::<u64>() else {
        return Ok((404, "not found\n".to_string()));
    };
    let done = exec(
        "DELETE FROM notes WHERE id = ?",
        vec![MysqlValue::BigintUnsigned(id)],
    )
    .await?;
    Ok(match done.rows_affected {
        0 => (404, format!("no note {id}\n")),
        _ => (200, format!("deleted {id}\n")),
    })
}

async fn exec(sql: &str, params: Vec<MysqlValue>) -> Result<ExecResult, Error> {
    let statement = prepared::prepare(sql.to_string()).await?;
    prepared::exec(statement, params).await
}

async fn init_seats() -> Result<String, Error> {
    query::query_batch(
        "CREATE TABLE IF NOT EXISTS seats (\
           seat VARCHAR(8) PRIMARY KEY, \
           taken BOOLEAN NOT NULL DEFAULT FALSE\
         ); \
         CREATE TABLE IF NOT EXISTS tickets (\
           seat VARCHAR(8) PRIMARY KEY, \
           owner VARCHAR(50) NOT NULL\
         ); \
         DELETE FROM tickets; \
         DELETE FROM seats; \
         INSERT INTO seats (seat) VALUES ('A1'), ('A2'), ('A3')"
            .to_string(),
    )
    .await?;
    Ok("ready\n".to_string())
}

async fn seats() -> Result<String, Error> {
    let result = query::query(
        "SELECT s.seat, s.taken, t.owner FROM seats s \
         LEFT JOIN tickets t ON t.seat = s.seat ORDER BY s.seat"
            .to_string(),
        vec![],
    )
    .await?;
    let mut lines = String::new();
    for row in result.rows {
        if let [MysqlValue::Text(seat), MysqlValue::Boolean(taken), owner] = row.as_slice() {
            let state = match owner {
                MysqlValue::Text(owner) => format!("taken, ticket for {owner}"),
                _ if *taken => "taken, but nobody has a ticket".to_string(),
                _ => "free".to_string(),
            };
            lines.push_str(&format!("{seat}\t{state}\n"));
        }
    }
    Ok(lines)
}

/// Takes the seat and writes the ticket: both are saved, or neither.
async fn book(seat: &str, params: &str) -> Result<(u16, String), Error> {
    let owner = param(params, "owner").unwrap_or("guest");
    let seat = MysqlValue::Text(seat.to_string());
    let tx = transactions::begin().await?;
    // Only a free seat changes, so this says whether we got it.
    let taken = tx
        .exec(
            "UPDATE seats SET taken = TRUE WHERE seat = ? AND taken = FALSE".to_string(),
            vec![seat.clone()],
        )
        .await?;
    if taken.rows_affected == 0 {
        tx.rollback().await?;
        return Ok((409, "that seat is not free\n".to_string()));
    }
    if param(params, "crash") == Some("1") {
        // Returning drops `tx` without a commit, which undoes taking the seat.
        return Ok((
            500,
            "crashed after taking the seat, before writing the ticket\n".to_string(),
        ));
    }
    tx.exec(
        "INSERT INTO tickets (seat, owner) VALUES (?, ?)".to_string(),
        vec![seat, MysqlValue::Text(owner.to_string())],
    )
    .await?;
    tx.commit().await?;
    Ok((200, format!("booked for {owner}\n")))
}

/// The value of `key` in a query string such as `owner=Sam&crash=1`.
fn param<'a>(params: &'a str, key: &str) -> Option<&'a str> {
    params
        .split('&')
        .find_map(|pair| pair.split_once('=').filter(|(k, _)| *k == key))
        .map(|(_, value)| value)
}

async fn body(request: Request) -> String {
    let (_done, handled) = bindings::wit_future::new(|| Ok(()));
    let (stream, _trailers) = Request::consume_body(request, handled);
    String::from_utf8_lossy(&stream.collect().await).into_owned()
}

fn respond(status: u16, body: String) -> Response {
    let headers = Fields::new();
    let _ = headers.set("content-type", &[b"text/plain; charset=utf-8".to_vec()]);
    let (mut tx, rx) = bindings::wit_stream::new();
    let (trailers_tx, trailers_rx) = bindings::wit_future::new(|| Ok(None));
    wit_bindgen::spawn_local(async move {
        tx.write_all(body.into_bytes()).await;
        drop(tx);
        let _ = trailers_tx.write(Ok(None)).await;
    });
    let (response, _result) = Response::new(headers, Some(rx), trailers_rx);
    let _ = response.set_status_code(status);
    response
}

bindings::export!(Component with_types_in bindings);
