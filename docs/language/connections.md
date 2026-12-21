# Connections

```sql
CREATE CONNECTION erp TYPE sqlserver OPTIONS (
  host     = 'sql.internal',
  database = 'totvs',
  tls      = 'require'
);
```

The connection types are `postgres`, `mysql`, `sqlserver`, `starrocks`,
`doris`, `clickhouse`, `http`, `sftp`, `smb`, `ftp`, `azure`, `iceberg` and `unity`; any other
`TYPE` is a plan-time error.

- `postgres`, `mysql`, `sqlserver`: `host port database user password tls`
  (`off`, `require` or `insecure`). `require` verifies the server's certificate
  against the system's roots and, when `BASALT_CA_BUNDLE` (or else
  `SSL_CERT_FILE`) names a PEM file, its certificates too, as an internal CA needs; a file that cannot be read fails the
  connection, naming it. TLS 1.3 offers the post-quantum hybrid group
  X25519MLKEM768 first, as every HTTPS request does, and a server without it
  gets X25519 or P-256. `sqlserver` adds `auth` (`sql`, the default;
  `aad` with `client_id` `resource` `token`; `ntlm`; `kerberos`) and, for
  Windows authentication, `domain realm kdc spn` (below).
- `starrocks` and `doris`: `fe_host`/`host`, `fe_port`/`port`, `user`
  `password` `tls`, a required `database`, and for loading `be_url` (also `load_url`)
  `buckets replication_num auto_create label_prefix load_size compression`;
  `arrow_flight_port` reads over Arrow Flight SQL, under `tls` as the MySQL port
  is ([StarRocks](../connectors/databases.md#reading-over-arrow-flight-sql)).
- `clickhouse`: `host port database user password tls join_pushdown`, over HTTP
  (port 8123 by default) ([ClickHouse](../connectors/databases.md#clickhouse)).
- `postgres`, `mysql` and `sqlserver` also take `join_pushdown` (`true`, the
  default, or `false`): `false` keeps every join between the connection's
  tables in the engine rather than sending it to the database ([Join
  pushdown](pushdown.md)).
- Every database, `sftp` and `smb` connection also takes `connect_timeout`
  (seconds, default 60) and `query_timeout` (seconds, default none); see
  [Timeouts and dead peers](../connectors/databases.md#timeouts-and-dead-peers).
- `azure`: `account endpoint key sas_token`, below.
- `iceberg`: `uri warehouse token client_id client_secret oauth_uri scope`, below.
- `unity`: `uri token catalog`, below.
- An option the type does not read is a plan-time error, as is a database
  connection with no `host`.
- `http`, `sftp`, `smb` and `ftp` have pages of their own: [HTTP APIs](../connectors/http.md),
  [SFTP](../connectors/sftp.md), [SMB file shares](../connectors/smb.md) and
  [FTP](../connectors/ftp.md); the
  databases' particulars are under [SQL databases](../connectors/databases.md).

## Credentials

**Credentials by convention:** connection `erp` resolves `ERP_USER` / `ERP_PASS`
from the environment at connect time — the common case costs zero characters.
Explicit `user = ...` / `password = ...` options override the convention. An
`http` connection reads them only for `auth = 'basic'` (and `oauth2` without
`client_id`/`client_secret`), so a public API needs none. Azure Blob paths
(`az://...`, see [Sources](sources.md)) resolve `AZURE_STORAGE_KEY`, or without
it a SAS token in `AZURE_STORAGE_SAS_TOKEN`, and `AZURE_BLOB_ENDPOINT` points
them at an emulator. S3 paths (`s3://...`) resolve `AWS_ACCESS_KEY_ID` /
`AWS_SECRET_ACCESS_KEY` (+ optional `AWS_SESSION_TOKEN`, `AWS_REGION`), and
`AWS_ENDPOINT_URL` points them at an emulator such as MinIO. Secrets are never
literals in the script; always environment indirection.

**Certificates:** every HTTPS request — a URL, an object store, an `http`
connection — verifies the server against the system's CA certificates
(`/etc/ssl/certs/ca-certificates.crt` and the other usual places), plus the PEM
file `BASALT_CA_BUNDLE` or, without it, `SSL_CERT_FILE` names, as an internal CA
or a minimal container image needs. A handshake that fails says which it was: no
CA certificate found at all (install `ca-certificates`, or name a file), or a
server chain the ones found do not verify.

**Proxies:** every HTTP and HTTPS request goes through the proxy the environment
names, as curl's do: `HTTPS_PROXY` for HTTPS, `HTTP_PROXY` for HTTP, `ALL_PROXY`
for either when its own is not set (each also in lower case), as a URL
(`http://proxy.corp:3128`, credentials as `http://user:password@proxy.corp:3128`,
sent as the proxy's basic authorization). The request opens a tunnel with
`CONNECT` and runs TLS to the server inside it, so the certificate checked is the
server's, and its name is resolved by the proxy, not the machine. `NO_PROXY` lists
the hosts reached directly, comma-separated: a host, which takes its subdomains
too (`corp.example` or `.corp.example`), an IP address as written, or `*` for
every host; a port on an entry is ignored. A proxy that asks for credentials
fails the request as `ProxyAuthenticationRequired`, one that will not open the
tunnel as `ProxyTunnelRefused`; an HTTPS request is never sent to a proxy
unencrypted. A database, SFTP, SMB or FTP connection does not use them.

An `azure` connection gives one storage account its own credential, so each
tenant's paths carry the SAS token issued for it:

```sql
CREATE CONNECTION acme TYPE azure OPTIONS (account = 'acmestore', sas_token = secret('ACME_SAS'));
CREATE CONNECTION globex TYPE azure OPTIONS (account = 'lakehub', sas_token = secret('GLOBEX_SAS'));
LOAD INTO 'az://globex/landing/acme.parquet' AS SELECT * FROM 'az://acme/exports/2026-12/';
```

`az://name/container/path` then reaches `account` (the name itself when unset),
signed with `key` (Shared Key) or carrying `sas_token` (the query Azure issued,
`sv=…&sig=…`, a leading `?` allowed), and `endpoint` points it at an emulator. A
connection needs one of the two and never falls back to the variables above, so
a tenant whose secret is unset fails rather than reading with another's key. A
SAS token is sent in each request's URL, never shown in a message or a log; what
it allows (a container, read or write, an expiry) is Azure's to enforce, and a
request it does not allow fails as `AzureAuthFailed`.

An `iceberg` connection is an Iceberg REST catalog (Polaris, Nessie, Lakekeeper,
Unity Catalog, AWS Glue's or S3 Tables' REST endpoint, Snowflake Open Catalog, the
Apache reference server), whose tables read as `name.namespace.table`, a
namespace of several levels as several names:

```sql
CREATE CONNECTION lake TYPE iceberg OPTIONS (uri = 'https://catalog.example.com',
  warehouse = 's3://lake/', client_id = env('LAKE_ID'), client_secret = secret('LAKE_SECRET'));
SELECT country, count(*) AS orders FROM lake.sales.orders GROUP BY ALL;
SELECT * FROM lake.sales.eu.orders WITH (snapshot_id = 3774582023518655585);
```

Each read asks the catalog to load the table (`GET …/v1/config`, then
`…/namespaces/{namespace}/tables/{table}` under the prefix the configuration
names) and reads the metadata file it answers with, as an
[Iceberg table](formats.md#apache-iceberg) read by its path does; one copied
elsewhere and registered is read below the folder its metadata file is in.
`uri` is required and `warehouse` is sent with the configuration request. The
catalog is called with `token` as a bearer token, or with one fetched by
`client_id` and `client_secret` (OAuth 2 client credentials, at `oauth_uri` or
the catalog's own `v1/oauth/tokens`, for `scope`, `catalog` by default), or
with neither. The table's files are read with the storage's own credentials
(`AWS_*`, an `az://` connection), not ones a catalog may vend. A table the
catalog does not have fails the read, naming it.

A catalog's table is also written: `LOAD INTO lake.sales.orders` creates it
(`POST …/tables`) when the catalog has none of that name, `INSERT`, `DELETE`,
`UPDATE` and `UPSERT` change it, `CALL iceberg_optimize('lake.sales.orders')`
compacts it, `CALL iceberg_expire_snapshots('lake.sales.orders')` expires its
snapshots and `CALL iceberg_remove_orphan_files('lake.sales.orders')` deletes
the files below its location that nothing of it names. Each commit is the catalog's (`POST …/tables/{table}`,
requiring the table's uuid and its branch's snapshot), made again over a newer
snapshot when another writer's comes first; the files go below the location the
catalog gives the table, written with the storage's own credentials
([Writing Iceberg](formats.md#writing-iceberg)).

A `unity` connection is a Unity Catalog (the open-source server, or another that
offers its Delta API), whose Delta tables read and write as
`name.catalog.schema.table`, or `name.schema.table` with the connection's
`catalog`:

```sql
CREATE CONNECTION uc TYPE unity OPTIONS (uri = 'https://uc.example.com', token = secret('UC_TOKEN'), catalog = 'main');
LOAD INTO uc.sales.orders AS SELECT * FROM 'orders_2026.parquet';
DELETE FROM uc.sales.orders WHERE status = 'void';
SELECT version, operation FROM table_history('uc.sales.orders');
```

Each statement asks the catalog's Delta API for the table (`GET
…/api/2.1/unity-catalog/delta/v1/catalogs/{catalog}/schemas/{schema}/tables/{table}`,
`token` sent as a bearer token) and reads or writes the
[Delta table](formats.md#delta-lake) at the location it answers with, with the
storage's own credentials (`AWS_*`, an `az://` connection, a local path), not ones
the catalog may vend. A local location (`file:///…`) is taken only from a catalog
on a loopback host (`localhost`, `127.0.0.1`, `::1`), as the open-source server's
local tables in development are, so another machine's catalog cannot have this
one's disk read and written; a local location from a catalog elsewhere, or a
relative one, fails the statement, naming it. A table the catalog manages (MANAGED, with the
`catalogManaged` feature) is the catalog's to commit, as the Delta protocol asks:
a read takes the commits the catalog has ratified and not yet published from
`_delta_log/_staged_commits/`, each from the file the protocol names a staged
commit (`<version>.<uuid>.json`, a catalog naming any other failing the
statement), ignoring any published version past the catalog's latest; a write stages its commit there, adds it through the catalog
(`add-commit`, with `set-columns`, `set-properties`, `set-partition-columns` and
`set-protocol` when the commit changes them, on the condition that the table is
the one read), and then publishes it, and any earlier ratified one, as
`_delta_log/<v>.json` in order, telling the catalog. A commit another writer wins
is made again over the newer version, as a Delta commit by folder is. Such a table
read or written by its folder rather than through the catalog is refused, and its
log is never cleaned. An external table is read and written at its location as
any Delta folder.

A write to a table the catalog does not have creates a managed one: a staging
table (`POST …/staging-tables`) gives its location and the protocol and
properties a managed table must carry (deletion vectors, V2 checkpoints, vacuum
protocol checks, in-commit timestamps, `catalogManaged`), its first version is
written there with them, and the table is then registered (`POST …/tables`) with
its columns, partitioning, protocol and properties.

An option's value is a literal, `env('NAME')` / `secret('NAME')`, or the script's
own: a `$name` that names a PARAM or LET takes its value, and a `${...}` in a text
option (or in the connection's `PAGINATE` / `WITH`) is filled in from them, once,
before any read — as in a read's own `WITH`. So a value computed from a secret
reaches the connection:

```sql
LET token = sha256(env('API_PASS') || strftime(now(), '%d/%m/%Y'));
CREATE CONNECTION api TYPE http OPTIONS (base_url = 'https://api.example.com',
  auth = 'header', header_name = 'X-Token', header_value = $token);
```

`basalt check` leaves such a value to the run, as it does an `env()`, but refuses
a `$name` that no PARAM or LET declares.

A second `CREATE CONNECTION` of a name replaces the first from that statement
on; `CREATE OR REPLACE CONNECTION` says the same thing explicitly.

A connection is its file's own: `EXPORT CONNECTION` (in place of `CREATE`)
shares it with the files that `@include` this one, by its name, or as
`st.erp.dbo.t` and `'smb://st.share/...'` through a library included `AS st`
([Scripts](scripts.md)). Two files may each keep a private `erp`; both read
`ERP_USER` / `ERP_PASS` unless their options say otherwise.
