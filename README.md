# mysql-host-component-plugin

Use MySQL from wasmCloud workloads.

This is a [host component plugin](https://wasmcloud.com/docs/runtime/creating-host-component-plugins):
a Wasm component that the wasmCloud host loads at start. Your workload calls
functions such as `query`, and the plugin talks to MySQL for it, using
[sqlx](https://crates.io/crates/sqlx).

```
workload ── query() ──▶ plugin ── TCP ──▶ MySQL
         ◀── rows ─────        ◀─────────
```

> Community plugin, not an official wasmCloud project.

## What it offers

| Interface | Use it to |
|---|---|
| `query` | Run a statement and get its rows, or run a batch of statements |
| `prepared` | Prepare a statement once and run it many times |
| `transactions` | Run several statements that are saved together or not at all |

[`wit/mysql.wit`](wit/mysql.wit) documents every function, type and error.

## Try it

You need Linux, Docker, `clang`, [`wash`](https://wasmcloud.com/docs/installation)
2.11.0, and Rust through `rustup`, which installs the pinned version.

1. Start MySQL:

   ```sh
   docker run -d --name mysql -p 127.0.0.1:3307:3306 \
     -e MYSQL_ROOT_PASSWORD=root -e MYSQL_DATABASE=notes \
     -e MYSQL_USER=app -e MYSQL_PASSWORD=app mysql:8.4
   ```

2. When `docker logs mysql` says `ready for connections` on port 3306, build and
   run the plugin with the example app:

   ```sh
   ./example/dev.sh
   ```

3. In another terminal, create the table, then add, read, update and delete a
   note:

   ```sh
   # Create the table
   curl -X POST http://127.0.0.1:8000/init

   # Add a note. This prints its id
   curl -X POST http://127.0.0.1:8000/notes --data-binary 'hello from mysql'

   # Read all notes
   curl http://127.0.0.1:8000/notes

   # Update note 1
   curl -X PUT http://127.0.0.1:8000/notes/1 --data-binary 'hello again'

   # Delete note 1
   curl -X DELETE http://127.0.0.1:8000/notes/1
   ```

   If your note has another id, use it in place of `1`.

The script runs `wash` from a Docker image because the released `wash` binaries
leave out the `host-component-plugins` feature. If your `wash` has it, run
`wash build && cd example && wash dev` instead.

## Use it in your component

Tell `wkg` where the interface is, in `wkg.toml`:

```toml
[overrides]
"wasmcloud:mysql" = { path = "path/to/this/repo/wit" }
```

Add it to your world:

```wit
include wasmcloud:mysql/imports@0.1.0;
```

Call it, writing parameters as `?`:

```rust
let result = query::query(
    "SELECT id, text FROM notes WHERE id > ?".to_string(),
    vec![MysqlValue::BigintUnsigned(10)],
)
.await?;
```

Or use a transaction. Without `commit`, nothing is saved:

```rust
let tx = transactions::begin().await?;
tx.exec("UPDATE accounts SET balance = balance - 50 WHERE id = 1".to_string(), vec![]).await?;
tx.exec("UPDATE accounts SET balance = balance + 50 WHERE id = 2".to_string(), vec![]).await?;
tx.commit().await?;
```

[`example/`](example/) is a complete app.

## Configure it

| Key | Default | Meaning |
|---|---|---|
| `url` | required | `mysql://user:password@host:3306` |
| `database` | from the `url` | Database to use |
| `max_rows` | `10000` | Most rows one `query` returns |
| `ssl_ca` | none | Private certificate authority to trust, in PEM |

Add these to the end of the `url`, as in `?sslmode=require&pool_size=5`:

| Parameter | Default | Meaning |
|---|---|---|
| `sslmode` | `disable` | `require` turns TLS on and checks the server's certificate |
| `pool_size` | `10` | Most connections per workload import |

The host's operator sets the `url`, and each workload normally sets only its
`database`. [`example/.wash/config.yaml`](example/.wash/config.yaml) shows both.

The plugin can reach only the servers you allow:

- **On the network:** add `host:port` to `allowedHosts`.
- **On the same machine as the host:** use `host.wasmcloud.internal` in the `url`
  and add the port to `allowedHostLoopbackPorts`.

## Good to know

- **TLS is off by default.** Without `sslmode=require`, data crosses the network
  in plain text.
- **`database` does not restrict access.** A workload can reach everything its
  MySQL user can, so limit that user with grants.
- **List `url` and `ssl_ca` in `hostOwnedKeys`** so that workloads cannot change
  them. `wash dev` enforces this only with `workloadConfig: deny`.
- **A transaction lasts 30 seconds at most**, then it is undone. A failed
  statement also undoes all of it.
- **Other statements have no time limit.**
- **Results are not streamed.** Page through large ones with `LIMIT`.
- **Session settings do not carry over reliably.** Calls share a pool, so the
  next call may use another connection.

## Development

```sh
wash build          # builds the plugin
cargo test --lib    # runs the unit tests
```

Tested with `wash dev` 2.11.0 and MySQL 8.4. Not tested with `wash host` or
MariaDB.

## License

Apache-2.0
