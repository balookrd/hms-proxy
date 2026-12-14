# HMS Proxy

[![CI](https://github.com/balookrd/hms-proxy/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/balookrd/hms-proxy/actions/workflows/ci.yml)

Russian documentation: [README.md](README.md), [SMOKE.md](SMOKE.md), [FAILOVER.md](FAILOVER.md)

HMS Proxy is a catalog-aware Hive Metastore federation and compatibility proxy for mixed
Apache Hive `3.1.3`, Hive `4.1.x`, and Hortonworks Data Platform `3.1.0.x` environments.

It gives you one (or several) production-facing HMS Thrift endpoint(s) that can federate
catalogs across multiple backend metastores, bridge Apache 3.1.3 / HDP 3.1.0.x / Hive 4.1.x
API differences in either direction, and establish a security boundary between clients
and backend HMS services.

## Proxy functions

### 1. Federation

Use one production-facing HMS Thrift endpoint for HiveServer2 and direct HMS API clients (or
several, on different ports, when clients of different Hive versions cannot share a single
front door — Thrift has no version-negotiation handshake), while routing requests to multiple
backend metastores by explicit `catName` or by legacy `catalog<separator>db` database names.

This lets you centralize catalog-aware routing and selective exposure without forcing clients to
understand backend metastore layout.

### 2. Compatibility bridge

Expose an Apache Hive Metastore `3.1.3`, Hortonworks `3.1.0.x` or Hive `4.1.x` front door (one
primary listener plus optional additional listeners on separate ports) and connect it to any
mix of Apache 3.1.3, Hortonworks 3.1.0.x, or Hive 4.1.x backends. The proxy downgrades
selected `*_req` APIs for older Hortonworks backends, upgrades the two positional read methods
Hive 4 removed (`get_table`, `get_table_objects_by_name`) when fronting a Hive 4 backend with
an Apache 3.1.3 client, and downgrades Hive 4-only read/standard-DDL `*_req` wrappers to their
positional Apache 3.1.3 equivalents when serving Hive 4 clients against an Apache 3.1.3
backend. Hortonworks-specific RPCs are exposed via the HDP `standalone-metastore` jar when a
matching HDP backend is configured; Hive 4-only APIs (data connectors, scheduled
queries, stored procedures, packages, ACID v2 extensions) respond with
`TApplicationException UNKNOWN_METHOD`.

In practice, the proxy can serve mixed Apache/HDP/Hive 4 estates and staged migrations in
either direction.

### 3. Security boundary

Run the proxy as the security boundary between clients and backend metastores with optional
Kerberos/SASL on the front door, optional outbound Kerberos to backends, and optional
impersonation of the authenticated Kerberos caller.

This keeps authentication, identity propagation, and backend exposure policy concentrated in one
place.

## Canonical routing model

Two naming layers appear throughout this README:

| Term | Meaning |
| --- | --- |
| External name | The client-facing proxy namespace. Examples: `catName=catalog2`, `catalogName=catalog2`, legacy `dbName=catalog2__sales`. |
| Internal name | The real names on the selected backend HMS. Example: backend `catName=hive`, `dbName=sales`. |
| Default catalog | `routing.default-catalog`, used when a request does not carry an authoritative catalog hint. |
| Ambiguous request | The request carries conflicting catalog hints, or a multi-catalog write does not resolve to exactly one catalog. |

Routing is then decided like this:

| Request shape | How the proxy picks a backend | What happens without namespace |
| --- | --- | --- |
| Object-scoped reads and writes | Prefer explicit proxy `catName`. Otherwise parse external `dbName` / `fullTableName` such as `catalog2__sales`. Otherwise use `routing.default-catalog` for compatibility. | Routed to `routing.default-catalog`. |
| Session-level and global reads | Use `routing.default-catalog`. | Routed to `routing.default-catalog`. |
| ACID RPCs whose payload still names an object | Route by that payload, for example `dbName` or `fullTableName` in `get_valid_write_ids`, `allocate_table_write_ids`, `compact`, or `add_dynamic_partitions`. | If no routable object namespace remains, fall through to the next row. |
| Txn / lock lifecycle RPCs that only carry ids | Pin to `routing.default-catalog`, for example `open_txns`, `commit_txn`, `abort_txn`, `check_lock`, `unlock`, and `heartbeat`. | Routed to `routing.default-catalog`; non-ACID `SELECT`, eligible `NO_TXN` DDL and non-transactional write locks on non-default catalogs can use the synthetic shim. |
| Global writes and catalog-registry changes | Require exactly one owned namespace in a multi-catalog deployment. | If that ownership is ambiguous, the proxy fails safely instead of guessing a target catalog. |

If a request carries a backend `catName` such as `hive` instead of a proxy catalog id, the proxy
treats that field as non-authoritative for compatibility and falls back to `dbName` or
`routing.default-catalog`.

For mutations, the proxy does not guess a target catalog: routing is deterministic, namespace
ownership is explicit, writes do not split across backends (no silent split-brain writes), and a
mutation that stays ambiguous fails.

These switches change client-visible names or SQL text, not backend selection:

| Switch | Effect |
| --- | --- |
| `routing.catalog-db-separator` | Changes the external legacy spelling, for example `catalog2__sales` instead of `catalog2.sales`. |
| `federation.preserve-backend-catalog-name=true` | Returns backend `catName` / `catalogName` such as `hive`, but routing still follows the external `dbName` or explicit proxy catalog. |
| `federation.view-text-rewrite.mode=REWRITE` | Rewrites view SQL between external and internal names (enabled by default); it does not change backend selection for the RPC itself. |

## RPC behavior matrix

| RPC group | Status | Behavior |
| --- | --- | --- |
| Catalog-aware metadata reads and writes with explicit namespace (`catName`, `dbName`, `fullTableName`) | supported | Routed to the resolved catalog/backend normally. |
| Legacy reads and writes using `catalog<separator>db` database names | supported | Routed by externalized database name; table/database objects are rewritten on the way back. |
| Apache `3.1.3` wrapper RPCs against older Hortonworks `3.1.0.x` backends | degraded | Proxy retries selected `*_req` APIs through older legacy methods such as `get_table`. |
| Apache `3.1.3` positional RPCs against Hive `4.1.x` backends (`catalog.<name>.runtime-profile=APACHE_4_1_0`) | degraded | Backend adapter auto-upgrades the two positional methods Hive 4 removed (`get_table`, `get_table_objects_by_name`) to their `*_req` equivalents; everything else flows through binary-compatible Thrift delegation unchanged. |
| Hive `4.1.x` clients (`compatibility.frontend-profile=APACHE_4_1_0`) against Apache `3.1.3` or Hortonworks `3.1.0.x` backends | degraded | Frontend bridge downgrades selected Hive 4-only `*_req` wrappers on read and standard-DDL paths (`get_database_req`, `get_table_req`, `get_partition*_req`, `create_table_req`, `alter_table_req`, etc.) to their positional Apache 3.1.3 equivalents; the 199 shared methods flow through binary-compatible delegation. |
| Hive 4-only APIs (data connectors, scheduled queries, stored procedures, packages, ACID v2 extensions) on `APACHE_4_1_0` front door | rejected | Responded with `TApplicationException UNKNOWN_METHOD`; there is no safe downgrade to an Apache 3.1.3 backend for these RPCs. |
| Session-level and global read-only RPCs without catalog context | degraded | Routed to `routing.default-catalog`, including `getMetaConf`, `get_all_functions`, `get_metastore_db_uuid`, `get_current_notificationEventId`, `get_open_txns`, and `get_open_txns_info`. |
| Read-only service APIs missing on a backend (`TApplicationException UNKNOWN_METHOD` on notifications, privilege refresh/introspection, token/key listings except delegation-token issuance, txn/lock/compaction status) | degraded | Proxy returns an empty compatibility response instead of failing the caller. A backend that *has* the method but fails the call (any other `TApplicationException` type, transport failure, or `MetaException`) is reported as an error, so an empty answer never masquerades as real ACID, lock, or privilege state. |
| Optional service reads (`get_active_resource_plan`, `get_all_resource_plans`, `get_runtime_stats`) | degraded | Proxy returns an empty compatibility response on any backend failure, because these RPCs only expose optional workload-management and diagnostic state. |
| ACID / txn / lock lifecycle RPCs without routable namespace (`open_txns`, `commit_txn`, `abort_txn`, `check_lock`, `unlock`, `heartbeat`) | degraded | Pinned to `routing.default-catalog`; non-ACID `SELECT` locks, eligible non-transactional `NO_TXN` DDL locks and non-transactional write locks on non-default catalogs can use the proxy's synthetic lock shim, but this is still not a distributed ACID coordinator and the shim does not serialize concurrent writers. |
| Global write operations without clear catalog context | rejected | Proxy enforces deterministic routing and explicit namespace ownership: namespace-less service writes such as `setMetaConf`, `grant_role`, `revoke_role`, and `add_token` fail safely instead of guessing a catalog. |
| Catalog registry management (`create_catalog`, `drop_catalog`) | rejected | Catalog ownership is policy-managed in proxy config, not delegated to client RPCs. |
| HDP-only front-door methods with an explicit Apache bridge mapping | supported | Proxy adapts selected Hortonworks request-wrapper methods to Apache equivalents. |
| HDP-only methods that require a matching Hortonworks runtime (`add_write_notification_log`, `get_tables_ext`, `get_all_materialized_view_objects_for_rewriting`) | passthrough | Forwarded only to compatible Hortonworks backends/front doors when configured. |
| HDP-only methods without a safe Apache mapping | rejected | Proxy fails explicitly instead of returning a misleading success response. |

## Public compatibility matrix

This matrix is the public contract for how to think about the proxy. It is intentionally grouped by
client shape, advertised front door, backend runtime, auth mode, and method family rather than by
individual thrift method names. The table is generated from [capabilities.yaml](capabilities.yaml)
and each capability row is linked to smoke-test coverage in the test suite.

For a method-level spreadsheet view of backend support, routing mode, fallback strategy, and
semantic risk, see [COMPATIBILITY.en.md](COMPATIBILITY.en.md).

Refresh the generated table with:

```bash
mvn -o -q -Dtest=CapabilityMatrixDocSyncTest -Dcapabilities.updateReadme=true test
```

<!-- BEGIN GENERATED: capability-matrix -->
| Client version | Front-door profile | Backend profile | Auth mode | Method families | Expected result |
| --- | --- | --- | --- | --- | --- |
| Apache Hive / Spark clients that speak Apache HMS `3.1.3` request wrappers | `APACHE_3_1_3` | `APACHE_3_1_3` | `NONE` or `KERBEROS` | catalog-aware reads/writes, legacy `catalog<separator>db` routing, view rewrite | Supported as the baseline deployment. |
| Apache Hive / Spark clients that speak Apache HMS `3.1.3` request wrappers | `APACHE_3_1_3` | Hortonworks `3.1.0.x` | `NONE` or `KERBEROS` | read paths, selected metadata writes that can fall back from `*_req` APIs | Supported with compatibility downgrade; some calls are degraded to legacy RPCs. |
| Hive `4.1.x` clients (beeline, JDBC, Spark, Trino-Hive) that speak the Hive 4 request-wrapper Thrift API | `APACHE_4_1_0` | `APACHE_3_1_3`, Hortonworks `3.1.0.x`, or `APACHE_4_1_0` | `NONE` or `KERBEROS` | 199 read/write methods shared with Apache 3.1.3 (binary-compatible), selected Hive 4-only `*_req` wrappers downgraded to positional Apache 3.1.3 RPCs (including `create_table_req`, `get_table_objects_by_name_req`, `get_all_table_constraints`, `delete_column_statistics_req`, `get_max_allocated_table_write_id`, `append_partition_req`), `lock` with the Hive 4-only `EXCL_WRITE` lock type downgraded to `EXCLUSIVE` | Supported with compatibility downgrade for read + standard DDL; Hive 4-only APIs (data connectors, scheduled queries, stored procedures, packages, ACID v2 extensions) respond with `TApplicationException UNKNOWN_METHOD`. |
| Apache Hive / Spark clients that speak Apache HMS `3.1.3` request wrappers | `APACHE_3_1_3` | Hive `4.1.x` | `NONE` or `KERBEROS` | 199 read/write methods shared with Hive 4 via binary-compatible Thrift delegation, positional `get_table` and `get_table_objects_by_name` (removed in Hive 4) auto-upgraded to their `*_req` equivalents | Supported with compatibility upgrade for the two positional methods Hive 4 removed; all other RPCs flow through unchanged. Hive 4-only APIs (data connectors, scheduled queries, etc.) are not reachable from an Apache 3.1.3 front door because Apache 3.1.3 has no Thrift bindings for them. |
| Hortonworks clients that only expect a Hortonworks front-door identity via `getVersion()` | `HORTONWORKS_*` without standalone jar | `APACHE_3_1_3` or Hortonworks `3.1.0.x` | `NONE` or `KERBEROS` | overlapping Apache/HDP method families | Supported when changing the advertised profile is enough for the client. |
| Hortonworks clients that call HDP-only thrift request-wrapper methods | `HORTONWORKS_*` with standalone jar | Hortonworks `3.1.0.x` | `NONE` or `KERBEROS` | mapped HDP-only methods, runtime-specific passthrough methods | Supported when the matching Hortonworks front-door and backend runtime jars are configured. |
| Hortonworks clients that call HDP-only thrift request-wrapper methods | `HORTONWORKS_*` with standalone jar | `APACHE_3_1_3` | `NONE` or `KERBEROS` | HDP-only passthrough methods such as `add_write_notification_log` | Rejected explicitly when the target backend does not provide a compatible Hortonworks runtime. |
| HiveServer2 / Beeline SQL workloads across multiple catalogs | `APACHE_3_1_3` or `HORTONWORKS_*` | mixed Apache + Hortonworks backends | `NONE` or `KERBEROS` | reads, DDL/DML, namespace rewrite, optional view rewrite | Supported as long as routing can resolve the target catalog. |
| HiveServer2 / direct HMS clients using txn/lock lifecycle RPCs without namespace in the payload | any | mixed Apache + Hortonworks backends | `NONE` or `KERBEROS` | `open_txns`, `commit_txn`, `abort_txn`, `check_lock`, `unlock`, `heartbeat` | Degraded: pinned to `routing.default-catalog`; eligible non-ACID `SELECT`, `NO_TXN` DDL and non-transactional write (`INSERT`/`UPDATE`/`DELETE`) locks can still be synthesized on non-default catalogs, but otherwise treat this as a single-catalog control plane unless you validated otherwise. |
| Kerberized HiveServer2 / HMS clients that require end-user identity on the backend | any | any | `KERBEROS` with optional impersonation | front-door SASL (`GSSAPI` required for delegation-token issuance/renewal), local delegation-token issuance (token-store admin RPCs gated by `security.token-store-admin-principals`), backend Hadoop proxy-user, delegation tokens, and `set_ugi()` impersonation on unsecure backends (`set_ugi()` cannot override identity under Kerberos) | Supported when proxy-user rules and backend impersonation permissions are configured correctly. |
| Clients attempting mutations without explicit namespace ownership or dynamic catalog registry management | any | any | `NONE` or `KERBEROS` | policy-guarded ambiguous mutations, `create_catalog`, `drop_catalog` | Safely failed by design to preserve deterministic routing, explicit namespace ownership, and no silent split-brain writes. |
| HiveServer2 / HMS clients with end-user impersonation or Kerberos identity querying metadata | any | any | `NONE` or `KERBEROS` | metadata reads (`get_all_databases`, `get_databases`, `get_database`, `get_all_tables`, `get_tables`, `get_tables_ext`, `get_table`, `get_table_req`, `get_table_meta`), shared global metadata caching across users, per-catalog Ranger policy engine evaluation | Metadata is cached once across users when `shared-across-users=true`, and embedded Apache Ranger plugins filter database and table listings per user without redundant backend metastore RPCs. |
<!-- END GENERATED: capability-matrix -->

## Routing and ACID limitations

- legacy database references without a catalog prefix are routed to `routing.default-catalog`
- this keeps Spark/Hive compatibility while still preserving deterministic routing and avoiding silent split-brain metadata writes
- in practice this means ACID write lifecycle is supported only for the default catalog unless the
  request payload itself carries routable namespace information such as `dbName` or `fullTableName`
- the proxy can synthesize non-ACID `SHARED_READ` `SELECT` locks, eligible non-transactional
  `NO_TXN` DDL locks and non-transactional write locks (`INSERT`, `UPDATE`, `DELETE`) for
  non-default catalogs so HiveServer2 read, non-ACID DDL and non-ACID `INSERT` paths stop
  depending on backend txn state alignment
- that synthetic lock state is in-memory by default and can be moved to ZooKeeper for multi-instance
  proxy failover, but it still does not make ACID writes or write-id coordination multi-catalog safe
- Hive ACID, locks, tokens, and other global metastore operations still need careful
  validation in your environment before turning them on behind a multi-catalog proxy

### Hard database mapping to remote catalogs (`unprefixed-databases`)

In a multi-catalog environment, databases from remote catalogs normally receive a catalog prefix (e.g. `remote__beemetrics`).
Using `catalog.<name>.unprefixed-databases`, specific databases can be mapped to a remote catalog without any catalog prefix:

```properties
catalog.remote.unprefixed-databases=beemetrics,another_db
```

- Shadowing: if a database with the same name exists in the default catalog (`routing.default-catalog`), the remote database shadows (replaces) the default catalog's database in `SHOW DATABASES`, `get_all_databases`, and `get_databases`.
- Direct routing: all requests targeting this database (`get_database`, `get_table`, `get_partitions`, `create_table`, Iceberg REST write gate, and locks) route directly to the designated remote catalog.
- Constraints: cannot be configured on `routing.default-catalog`, wildcards (`*`, `%`, `?`) are prohibited, and the same database name cannot be assigned to multiple remote catalogs.

### Soft remote catalog merging (`merge-with-default`)

Unlike the static database list in `unprefixed-databases`, configuring `catalog.<name>.merge-with-default=true` enables dynamic soft merging of all databases from a remote catalog with the default catalog:

```properties
catalog.remote.merge-with-default=true
```

- No manual lists: you do not need to enumerate database names manually — they are discovered dynamically.
- No shadowing: if a database exists in the default catalog (`routing.default-catalog`), it remains in the default catalog and is served without a prefix. The identically named remote database is not hidden and remains accessible via its explicit prefix (e.g. `remote__finance`).
- Unprefixed unique schemas: databases that exist only in the remote catalog (and not in the default catalog) are exposed to clients without a catalog prefix and route directly to the remote catalog (canonical access via the prefixed name `remote__schema` also continues to work). The routing table snapshot is replaced in full only on unfiltered wildcard listings (`get_all_databases` / `get_databases("*")` without user impersonation); narrowed patterns and user-scoped listings merge entries additively without clearing other default-catalog databases.
- Database creation (`create_database`): creating a new database without an explicit prefix when this feature is enabled always routes to the default catalog. To create a database in the remote catalog, an explicit prefix must be supplied (`create_database("remote__new_db")`).
- Constraints: cannot be set on `routing.default-catalog`, and cannot be combined with `unprefixed-databases` on the same catalog.
- Looking up an unknown name: an unprefixed name the proxy has not seen yet is checked with `get_database` on the default catalog first, then on the merged catalogs. Concurrent requests for one name share a single such check. A miss is remembered for `routing.merge-with-default.negative-cache-ttl-ms` (default `5000`; `0` disables it), but only when every backend answered "no such database" (`NoSuchObjectException`): a backend error or outage is not a miss, otherwise the name would be routed away from the catalog that really holds it for the whole TTL. The names come from clients, so the miss cache is capped by `routing.merge-with-default.negative-cache-max-entries` (default `10000`): expired entries are dropped first, and a cache full of live misses stops remembering new ones until old ones expire.
- One name in several merged catalogs: the merged catalogs are checked in the order declared in `catalogs=`, and the database goes to the first catalog that holds it. Catalogs used to be kept in `Map.copyOf`, whose iteration order the JDK salts on every JVM start, so such a name could go to a different catalog after a proxy restart.

## Latency-aware backend routing

The proxy can also apply optional latency-aware backend handling for slow or intermittently failing
metastores. This layer is disabled by default, so existing deployments keep the previous routing
behavior until you opt in.

When enabled, the proxy can:

- keep a per-catalog latency budget via `catalog.<name>.latency-budget-ms`
- track per-backend latency EWMA and derive adaptive backend socket timeouts from recent response times
- open a circuit after repeated transport or time-budget failures, then allow a half-open retry after
  `routing.circuit-breaker.open-state-ms`
- poll backend readiness in the background instead of only probing on demand through `/readyz`
- run safe read-only fanout RPCs in parallel across multiple catalogs
- optionally cache database-name fanout results (`SHOW DATABASES` / `get_all_databases` / `get_databases`) with `routing.database-list-cache.ttl-ms` (or `ttl-seconds`)
- optionally cache database metadata objects (`get_database`) with `routing.database-metadata-cache.ttl-ms` (or `ttl-seconds`) to accelerate HiveServer2 / Ranger authorization loops
- proactively refresh database caches in the background (`routing.database-cache.background-refresh.*`), keeping them hot while clients are active (e.g. within 1 hour with a 1-minute interval) without blocking callers on backend RPCs
- answer `refresh_privileges` with synthetic success via `routing.refresh-privileges.synthetic-success=true` (or `routing.refresh-privileges.mode=SYNTHETIC_SUCCESS`; valid modes: `BACKEND`, `PASSTHROUGH`, `SYNTHETIC_SUCCESS`) to eliminate tight loops and PrivilegeSynchronizer overhead
- cache metastore configuration values (`get_config_value`) in memory with `routing.config-value-cache.ttl-ms` (or `ttl-seconds`, default 1 hour) with single-flight deduplication and negative caching for unknown keys
- cache table metadata (`get_table`) via `routing.cache.table-metadata.*` and partition metadata (`get_partition*`, `get_part_specs*`) via `routing.cache.partition-metadata.*` with single-flight deduplication, LRU eviction, and automatic local & distributed ZooKeeper DDL invalidation (`routing.cache.distributed-invalidation.*`) on `alter_table*`, `drop_table*`, `truncate_table*`, `drop_database`
- serve stale table and partition metadata during remote backend outages via `routing.cache.serve-stale-on-error=true` for up to `routing.cache.stale-grace-period-ms` (default 5 minutes)
- guard inter-datacenter WAN connections from saturation via WAN Concurrency Governor (`catalog.<name>.max-concurrent-calls` and `concurrency-timeout-ms`)
- start the proxy despite temporary remote/secondary catalog unavailability via `catalog.<name>.startup-mode=LENIENT`
- avoid false-positive load-balancer evictions during remote DC outages via `catalog.<name>.required-for-readiness=false` and `management.readyz.require-all-catalogs=false`
- fail over read-only requests to a local shadow replica catalog during primary catalog outages via `catalog.<name>.fallback-catalog` and `fallback-on-outage=true` without risking split-brain for mutating operations
- coalesce concurrent identical backend requests (single-flight) to prevent session pool exhaustion during cache stampedes
- omit degraded backends from safe fanout reads when
  `routing.degraded-routing-policy=SAFE_FANOUT_READS`
- for failure scenarios and cross-DC architecture, see [FAILOVER.md](FAILOVER.md) (EN: [FAILOVER.en.md](FAILOVER.en.md))

This is intentionally narrow in scope: hedged reads and degraded omission apply only to safe
read-only fanout methods, currently `get_all_databases`, `get_databases`, and `get_table_meta`.
Single-backend writes and namespace-sensitive mutations still follow the deterministic routing model
described above and do not race multiple metastores.
The database-list cache and database-metadata cache are disabled by default (`ttl-ms=0`). When enabled,
repeated `SHOW DATABASES` or `get_database` calls avoid backend round trips until the TTL expires.
Both caches use single-flight request coalescing, return defensive copies of Thrift structures, and
feature sliding batch expiration (progressive database fetches during large HiveServer2 / Ranger scans
extend earlier cache entries so no entries expire midway through the scan, and the full set stays cached for TTL
after the entire scan completes). Both caches are automatically invalidated when DDL mutations
(`create_database`, `alter_database`, `drop_database`) execute through the proxy.

## Shared backend session pool

Non-impersonated calls to a catalog go through a borrow/return pool of backend Thrift sessions sized
by `catalog.<name>.shared-session-pool-size`. The default is `1`, which preserves the previous
single-session, serialized behavior — concurrent shared calls will queue on a single Thrift
transport. To benefit from parallelism, set this explicitly per catalog, e.g.:

```properties
catalog.catalog1.shared-session-pool-size=8
```

Trade-offs to consider when raising it:

- More idle Thrift sessions held open against the backend HMS (with proportional Kerberos cost when
  `KERBEROS` is enabled on the backend).
- `reconnectShared` drains the full pool, so larger pools take longer to swap on a runtime profile
  change or forced reconnect.

When impersonation is enabled on the catalog, real authenticated client traffic does not use this
pool — each caller is served from the per-user impersonation client cache governed by
`catalog.<name>.impersonation-max-clients` and `catalog.<name>.impersonation-client-idle-ttl-ms`.
Each cached user owns an internal pool of backend Thrift sessions sized by
`catalog.<name>.impersonation-pool-max-size` (default `4`). A session idle in that pool for longer than
`catalog.<name>.impersonation-session-idle-ttl-ms` (default `600000`, 10 minutes) is closed; a user who
makes no call for longer than `catalog.<name>.impersonation-client-idle-ttl-ms` (default `1800000`,
30 minutes) is evicted from the cache together with all of its sessions. Both TTLs are applied by the
background thread `hms-proxy-impersonation-sweep-<catalog>` (period: half the shorter TTL, no more often
than every 100 ms), so the connections of a user who never comes back are closed too. `0` disables the
respective TTL. Under Kerberos each impersonation session authenticates with a delegation token the
proxy obtains from the backend; when the session closes, the token is revoked (`cancel_delegation_token`
as the proxy principal, its renewer) on a background thread instead of piling up in the backend's token
store until it expires. Revocation outcomes are counted in
`hms_proxy_backend_delegation_token_cancels_total{outcome=cancelled|failed|dropped|skipped_runtime_closed}`.
Concurrent
calls from the same user (or the HiveServer2 driving them) borrow distinct sessions in parallel
instead of serializing on a single Thrift transport. Grafana surfaces this as
`hms_proxy_impersonation_pool_users`, `hms_proxy_impersonation_pool_sessions{state=active|idle}`,
`hms_proxy_impersonation_session_acquire_timeouts_total` (per-user borrow timeouts) and
`hms_proxy_impersonation_session_evictions_total{reason=idle|transport_failure|stale_idle|stale_probe|user_evicted|user_capacity}`.

A session whose connection the backend closed while it sat in the pool looks alive to the pool. Two
rules apply to both pools, shared and impersonation. After a transport failure (other than a read
timeout) the proxy closes every idle session of the pool, so the retry of a read runs on a new
connection. Before a call that cannot be replayed (a write, delegation token operations), a session
idle longer than `catalog.<name>.session-validate-after-idle-ms` (default `5000`) is checked with
`getStatus`; a session that fails the check is closed and the write goes out once on a new one. `0`
turns the check off. The cost is one extra round-trip per write after a pause longer than the
threshold. Details and metrics are in [FAILOVER.en.md](FAILOVER.en.md), section 2.1.

An example alert on failed writes that reached clients:

```yaml
# A call failed with a transport error and was not replayed: the client got the failure.
- alert: HmsProxyBackendCallNotReplayed
  expr: increase(hms_proxy_backend_calls_not_replayed_total[10m]) > 0
```
The shared pool then carries only:

- internal proxy-driven calls such as backend health probes and reconnect bookkeeping;
- requests authenticated as a service principal listed under `security.service-principals.*`, which
  by design bypass impersonation and reuse a shared backend session;
- metastore configuration queries (`get_config_value`) — HMS configuration properties are caller-independent, so to prevent session pool exhaustion and impersonation timeouts in per-user pools, `get_config_value` calls are routed through the default catalog's shared session pool without caller impersonation and cached in memory (`routing.config-value-cache.*`).

In a pure-impersonation deployment with no service-principal client traffic, raising
`shared-session-pool-size` therefore has no effect on application throughput. Tune it when at least
one catalog has `impersonation-enabled=false`, or when service-principal callers (for example
HiveServer2 itself) drive a meaningful share of requests against the catalog.

## Build

```bash
mvn -o test
mvn -o package
mvn -q -DforceStdout help:evaluate -Dexpression=project.version
```

Build version is computed from git via `jgitver`. Releases use CalVer `vYY.M.PATCH`
without a leading zero in the month (for example `v26.11.0`; historical releases used
`v1.0.0` … `v1.3.0`). Regular branch builds use the configured template
`<base-version>-<git-distance>-<short-sha>`, tag releases use the pushed `vYY.M.PATCH` tag,
and the rolling `nightly` release pins Maven to the latest reachable release tag so a nightly
built after `v26.11.0` produces `26.11.0-<short-sha>` jars.

GitHub Actions publishes builds automatically:
- branch and pull-request CI uploads jar artifacts
- every push to `main`, plus manual `workflow_dispatch`, updates the rolling `nightly` prerelease from the current `main` head
- pushed `v[0-9]*.[0-9]*.[0-9]*` (`vYY.M.PATCH`) tags publish regular releases with release notes generated by `git-cliff`

Manual releases are prepared through the `Release` workflow:
- start it with `workflow_dispatch`
- pass an optional `series` (`YY.M`, defaulting to the current UTC month, for example `26.11`)
- the workflow computes the next `PATCH` from existing `vYY.M.*` tags (`v26.11.0`, `v26.11.1`, and so on) and prints the commands to create a local signed `git tag -s` tag whose push triggers `Tag Release`

## Run

```bash
java -jar "target/hms-proxy-$(mvn -q -DforceStdout help:evaluate -Dexpression=project.version)-fat.jar" /etc/hms-proxy/hms-proxy.properties
```

`mvn package` produces both a regular jar and a runnable fat jar with classifier `fat`.
The fat jar file name changes with every new commit.

For Java 17+ with Hadoop 2.x Kerberos libraries, start with:

```bash
java \
  --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED \
  --add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED \
  -Djava.security.krb5.conf=/etc/krb5.conf \
  -jar "target/hms-proxy-$(mvn -q -DforceStdout help:evaluate -Dexpression=project.version)-fat.jar" /etc/hms-proxy/hms-proxy.properties
```

### Front-door socket lifetime and shutdown

libthrift accepts client sockets with an infinite read timeout, so a client that disappears
without FIN/RST — a network failure, a process killed behind NAT — leaves its worker thread
blocked in read forever. The worker pool is bounded by `server.max-worker-threads`, so the
listener slowly drains until it stops accepting new connections. Every listener therefore
applies a bounded socket lifetime:

| Key | Default | Meaning |
| --- | --- | --- |
| `server.client-socket-timeout-ms` | `600000` | Read timeout on an accepted connection; `0` restores the unbounded libthrift behavior |
| `server.tcp-keepalive` | `true` | SO_KEEPALIVE on accepted connections |
| `server.tcp-keepalive-idle-seconds` | `120` | Idle time before the first keepalive probe |
| `server.tcp-keepalive-interval-seconds` | `30` | Interval between keepalive probes |
| `server.tcp-keepalive-count` | `4` | Failed probes before the connection is dropped |
| `server.thrift.max-string-length-bytes` | `67108864` | Maximum serialized Thrift string/binary size (64 MiB; `0` disables) |
| `server.thrift.max-container-length` | `1000000` | Maximum elements per Thrift list/set/map (`0` disables) |
| `server.sasl-handshake-timeout-ms` | `10000` | Short `SO_TIMEOUT` during the pre-auth SASL handshake (`0` reuses `client-socket-timeout-ms`) |
| `server.sasl-max-frame-bytes` | `1048576` | Max bytes per pre-auth SASL frame (1 MiB, enforced before allocation; `0` keeps libthrift 100 MiB) |
| `server.shutdown-timeout-seconds` | `30` | Bound on the ordered teardown after SIGTERM |

`client-socket-timeout-ms` is a read timeout: it bounds how long a worker waits for the next
request on an established connection and does not abort long server-side calls such as
`drop_table` with purge, because no read is in flight while a request is being processed. The
default is the order of magnitude of Hive's own `hive.metastore.client.socket.timeout` (600s);
clients wrapped in `RetryingMetaStoreClient` (HiveServer2, Spark) reconnect transparently when an
idle connection is recycled.

The keepalive timers bound dead-peer detection at `idle + interval * count` seconds — 4 minutes
with the defaults, instead of the roughly two hours the OS-wide `tcp_keepalive_*` defaults give.
Tuning the timers needs per-socket keepalive options (Linux and macOS); on a platform without
them the proxy logs once per listener and falls back to the OS-wide timers, keeping plain
SO_KEEPALIVE.

On SIGTERM the shutdown hook stops the primary listener and then waits for the main thread to
close, in order, the additional frontend listeners, the management listener, the router backends
and the front-door security. The JVM halts as soon as the last shutdown hook returns, so this
wait is what keeps in-flight requests on the additional frontends from being cut off and backend
resources from being left open. It is bounded by `server.shutdown-timeout-seconds`; when the
teardown does not finish in time the proxy logs a warning and lets the JVM halt anyway.

A stopped Thrift listener shuts down the read side of every accepted client connection: a worker
waiting for the next request on an idle keep-alive connection (HiveServer2 holds one per session)
reads EOF and is released at once, while a request in flight still completes and replies. The
client sees the connection closed and reconnects to another instance. Under Kerberos Hive logs
`InterruptedException received for ExpiredTokenRemover thread` at ERROR on shutdown; it is the
expected interrupt of the token cleanup thread. The shipped `log4j.properties` drops that message,
and with a custom logging configuration it can be ignored.

## Configuration validation

The proxy validates its properties file at startup and refuses to start on a value it cannot
interpret. A misconfigured proxy that runs and quietly does the opposite of what the file says is
worse than one that does not start.

Unknown properties and typos: the proxy tracks all accessed properties and refuses to boot if unrecognized, deprecated, or misspelled keys are detected in the configuration file (e.g. `server.ports` instead of `server.port` or `catalog.main.access_mode`). Startup fails fast with typo suggestions based on Levenshtein distance (*"did you mean 'server.port'?"*). Strict validation can be softened to a `WARN` log via `config.strict-validation=false` (defaults to `true`). Dynamic open-ended Hadoop/Hive namespaces (`backend.conf.*`, `catalog.<name>.conf.*`, `security.front-door-conf.*`, `catalog.<name>.expose-table-patterns.*`, `rate-limit.source-cidr.*`) remain fully allowed.

Effective configuration logging: immediately after loading, the proxy emits a structured tree summary of all effective settings at `INFO` level (primary and additional listeners, security, thread pools, socket timeouts, per-catalog options, resilience parameters, rate limiting, and guards). Sensitive parameters (passwords, S3 secret keys, tokens, and credentials in `HiveConf` or `front-door-conf`) are automatically masked as `******`.

Booleans accept only `true` and `false`, in any case. `yes`, `on`, `1` and typos such as `ture`
are startup errors naming the key and the value. Previously they were read as `false`, which
silently disabled impersonation, the management listener, or hedged reads.

Enum values — every mode, profile and policy key — are case-insensitive, so
`access-mode=read_only` and `frontend-profile=apache_3_1_3` are accepted everywhere. An unknown
value reports the key and the accepted constants.

Durations in HiveConf keys such as `hive.metastore.client.socket.timeout` (and `metastore.client.socket.timeout`) follow Hive: an
integer with an optional unit suffix `ns`, `us`, `ms`, `s`/`sec`, `m`/`min`, `h`/`hour`, `d`/`day`
(long spellings such as `600sec`, `5min` work too). A bare number means seconds. A value Hive
itself would reject, such as `1.5s`, is logged as a `WARN` naming the value and the applied
default.

Contradictory combinations are startup errors rather than silent behavior swaps:

| Combination | Result |
| --- | --- |
| `catalog.<name>.write-db-whitelist` without `access-mode=READ_WRITE_DB_WHITELIST` | error: the whitelist would be ignored and writes would stay open to every database |
| `access-mode=READ_WRITE_DB_WHITELIST` with an empty whitelist | error: use `READ_ONLY` to forbid all writes |
| `synthetic-read-lock.store.mode=IN_MEMORY` with any `synthetic-read-lock.store.zookeeper.*` key | error: locks would silently stay in memory |
| Two listeners on the same `host:port` | error, including a wildcard bind host: `0.0.0.0:9083` conflicts with `127.0.0.1:9083` |

Listener conflict checks cover the primary listener, the management listener (including its
default `server.port + 1000`) and every `additional-frontends.<name>` entry. Host names are
compared as configured, without DNS resolution, so `localhost` versus `127.0.0.1` still surfaces
at bind time rather than at validation time.

## Observability

### Management listener

The proxy can expose an HTTP listener for health checks, readiness, and Prometheus
metrics. The listener is disabled by default and turns on automatically when `management.port`
is configured:

```properties
# Binds to 127.0.0.1 by default; set to a monitoring interface or 0.0.0.0 for external scrapes
management.bind-host=127.0.0.1
management.port=19083
```

You can also enable it explicitly:

```properties
management.enabled=true
# Optional; defaults to 127.0.0.1 (loopback-only)
management.bind-host=127.0.0.1
# Optional; defaults to server.port + 1000
management.port=19083
# Optional; comma-separated IP/CIDR allowlist for management endpoints (returns 403 otherwise)
management.allowed-client-ips=127.0.0.1/32,10.0.0.0/8
# Optional; handler threads for the management listener, defaults to 4
management.threads=4
# Optional; how long readiness probe results are reused, in ms; defaults to 2000, 0 disables caching
management.readiness-cache-ms=2000
# Optional; whether /readyz exposes Kerberos principals and backend lastError strings (default false)
management.readyz.include-details=false
```

Quick checks:

```bash
curl -s http://127.0.0.1:19083/healthz
curl -s http://127.0.0.1:19083/readyz
curl -s http://127.0.0.1:19083/metrics
```

The listener accepts only `GET` and `HEAD` (other methods receive `405 Method Not Allowed` with `Allow: GET, HEAD`) on a dedicated thread pool (`management.threads`) with a bounded queue (32 requests) and JDK HTTP server timeouts (`maxReqTime`/`maxRspTime`/`maxConnections`), so a slow `/readyz` never blocks `/healthz` or `/metrics`, and concurrent cold-start `/readyz` scrapes return `503 {"status":"NOT_READY","reason":"initializing"}` instead of piling up. Keep at least two threads.

**Security:** the management endpoints have no built-in authentication, so the listener binds to `127.0.0.1` by default and `/readyz` redacts Kerberos principals, detailed Kerberos errors, and backend `lastError` strings unless `management.readyz.include-details=true` is set. When scraping remotely, restrict access via `management.allowed-client-ips` and firewall/network policies, and do not publish the port alongside the client-facing Thrift port.

### Health and readiness endpoints

Available endpoints:

- `/healthz` returns process liveness and uptime
- `/readyz` checks backend connectivity, returns per-backend `connected` / `degraded` state,
  and includes Kerberos login status plus TGT freshness for front-door and outbound backend credentials
- `/metrics` exposes Prometheus text format metrics

### Dynamic configuration reload (Safe Reload)

The proxy supports live configuration reloading without restarting the process:
- Automatic polling: `config.reload.poll-interval-seconds` (defaults to `5` seconds) polls the configuration file's mtime and applies changes. Set to `0` to disable background polling.
- SIGHUP signal: send SIGHUP to the proxy process (`kill -HUP <pid>`).

Safe Reload: if the modified configuration file contains syntax errors, invalid properties, or conflicting namespace mappings, the failure is logged and the proxy continues running on its previous valid configuration. The broken file's modification time is remembered, so the background poller does not re-parse it every few seconds: the next attempt happens after the file changes again.

What applies without a restart. A reload rebuilds the catalog router (`CatalogRouter`), the exposure policies (`FederationLayer`) and the routing layer, and invalidates the metadata caches (`DatabaseListCache`, `DatabaseMetadataCache`, `TableMetadataCache`, `PartitionMetadataCache`). The components are rebuilt one after another, so a request arriving mid-reload may see some new and some old settings. Applied are:

- per catalog: `access-mode`, `write-db-whitelist`, `expose-mode`, `expose-db-patterns`, `expose-table-patterns.*`, `unprefixed-databases`, `merge-with-default`;
- in `federation.*`: everything except `federation.external-table-drop-purge.mode`.

Everything else - the set of catalogs, backend addresses, profiles and pools, impersonation, `security.*`, Ranger, rate limits, `routing.*`, listeners, REST, management - is wired once at startup. When such settings in the new file differ from the ones the process started with, the reload still applies the list above and logs a WARN naming the differing components (for example `catalog.hdp.hiveConf`, `latencyRouting`): they take effect only after a restart. Reverting such an edit clears the warning.

`/healthz` is intended for simple liveness checks and only answers whether the proxy process is up.

`/readyz` is intended for load balancers, orchestration probes, and operational diagnostics. The
response includes:

- overall readiness status
- `probeAgeMs`, the age of the probe results the response was built from
- backend connectivity summary
- per-backend `connected`, `degraded`, `lastSuccessEpochSecond`, `lastFailureEpochSecond`,
  `lastProbeEpochSecond`, `lastLatencyMs`, `latencyEwmaMs`, `baselineTimeoutMs`,
  `adaptiveTimeoutMs`, `latencyBudgetMs`, `circuitState`, `consecutiveFailures`,
  `circuitRetryAtEpochMs`, and `lastError`
- Kerberos status for the front door and outbound backend credentials, including `state`
  (`DISABLED`, `PENDING`, `ACTIVE`, `STALE`, `FAILED`), `loggedIn`, and `healthy`
- Kerberos TGT freshness via `tgtExpiresAtEpochSecond` and `secondsUntilExpiry` when available

Kerberos status is read from the logins the proxy already uses. The Kerberos probe never reinstalls
the process-wide security configuration and never performs a keytab login of its own, so it does not
race with live SASL handshakes and adds no KDC traffic. Note that the on-demand backend connectivity
probes above still open a backend session per scrape, which does perform a keytab login when the
backend uses SASL; enable `routing.backend-state-polling.enabled=true` to move that off the request
path.

Readiness fails only when the front-door login user is missing or has no Kerberos credentials at
all. An aged-out TGT is reported as `state=STALE` with `secondsUntilExpiry<=0` instead of failing
readiness, because Hadoop does not renew the TGT of a keytab login on its own while the SASL
acceptor keeps authenticating clients with the keytab service keys. Backend Kerberos is diagnostic
only: `PENDING` until the first backend session opens, `STALE` when the last recorded backend login
is unusable - every backend session performs its own keytab login, so real backend health comes from
the connectivity probes. Because the probe no longer logs in, a rotated or revoked keytab is not
detected by `/readyz` itself; it surfaces through failing client authentication or backend
connectivity.

If `routing.backend-state-polling.enabled=true`, readiness reflects the most recent background probe
results. Otherwise `/readyz` measures backend probe latency on demand and returns the same fields.

Backend and Kerberos probes are the expensive part of `/readyz`, so their results are reused for
`management.readiness-cache-ms` (2s by default) and refreshed by at most one request at a time:
concurrent callers are served the previous result rather than fanning out more network checks. The
per-backend state fields are always rendered from current in-memory runtime state, and `probeAgeMs`
tells you how stale the underlying probe data is. Set `management.readiness-cache-ms=0` to probe on
every request.

### Prometheus metrics

Current Prometheus metrics:

- `hms_proxy_up`
- `hms_proxy_start_time_seconds`
- `hms_proxy_backend_up{backend}`
- `hms_proxy_backend_last_success_timestamp_seconds{backend}`
- `hms_proxy_backend_last_probe_timestamp_seconds{backend}`
- `hms_proxy_backend_circuit_state{backend,state}`
- `hms_proxy_requests_total{method,catalog,backend,status}`
- `hms_proxy_request_duration_seconds{method,catalog,backend}`
- `hms_proxy_backend_failures_total{backend,exception}`
- `hms_proxy_backend_fallback_total{method,from_api,to_api}`
- `hms_proxy_catalog_fallback_total{primary_catalog,fallback_catalog,method}`
- `hms_proxy_routing_ambiguous_total`
- `hms_proxy_default_catalog_routed_total{method}`
- `hms_proxy_lock_request_split_total{catalog}`
- `hms_proxy_filtered_objects_total{method,catalog,object_type}`
- `hms_proxy_synthetic_read_lock_events_total{operation,catalog,store_mode,result}`
- `hms_proxy_synthetic_read_lock_store_failures_total{operation,store_mode,exception}`
- `hms_proxy_synthetic_read_lock_handoffs_total{operation,catalog,store_mode}`
- `hms_proxy_synthetic_read_locks_active{store_mode}`
- `hms_proxy_synthetic_read_lock_store_info{store_mode}`
- `hms_proxy_backend_session_acquire_timeouts_total{catalog,operation}`
- `hms_proxy_adaptive_timeout_reconnect_total{catalog}`
- `hms_proxy_adaptive_timeout_reconnect_skipped_total{catalog,reason}`
- `hms_proxy_iceberg_pointer_guard_events_total{catalog,outcome}`
- `hms_proxy_rest_requests_total{prefix,route,status}`
- `hms_proxy_rest_request_duration_seconds{prefix,route}`
- `hms_proxy_rest_listener_info{bind_host,port}`
- `hms_proxy_cache_requests_total{cache,catalog,result}`
- `hms_proxy_cache_entries{cache,catalog}`
- `hms_proxy_cache_invalidations_total{cache,catalog,reason}`
- `hms_proxy_cache_refreshes_total{cache,status}`
- `hms_proxy_cache_invalidation_events_published_total{type}`
- `hms_proxy_cache_invalidation_events_received_total{type}`
- `hms_proxy_cache_invalidation_errors_total{operation}`
- `hms_proxy_ranger_evaluations_total{catalog,resource_type,access_type,result}`
- `hms_proxy_ranger_evaluation_duration_seconds{catalog,resource_type}`
- `hms_proxy_ranger_filtered_objects_total{catalog,resource_type}`
- `hms_proxy_ranger_plugin_info{catalog,service_name,service_type,app_id}`
- `hms_proxy_jvm_memory_used_bytes{area}`
- `hms_proxy_jvm_memory_committed_bytes{area}`
- `hms_proxy_jvm_memory_max_bytes{area}`
- `hms_proxy_jvm_memory_pool_used_bytes{pool,area}`
- `hms_proxy_jvm_memory_pool_committed_bytes{pool,area}`
- `hms_proxy_jvm_memory_pool_max_bytes{pool,area}`
- `hms_proxy_jvm_buffer_pool_used_bytes{pool}`
- `hms_proxy_jvm_buffer_pool_total_capacity_bytes{pool}`
- `hms_proxy_jvm_buffer_pool_count{pool}`

Example Prometheus scrape config:

```yaml
scrape_configs:
  - job_name: hms-proxy
    static_configs:
      - targets:
          - hms-proxy-01.example.com:19083
```

Metric semantics:

- `status` in `hms_proxy_requests_total` is one of `ok`, `error`, `fallback`, or `throttled`
- `catalog=all, backend=fanout` means a request was broadcast to multiple backends
- `hms_proxy_backend_failures_total` counts backend-side invocation failures grouped by backend and exception type
- `hms_proxy_backend_fallback_total` counts compatibility fallbacks returned after backend failures
- `hms_proxy_routing_ambiguous_total` counts requests that safely failed because the proxy saw conflicting namespace hints and refused to guess
- `hms_proxy_default_catalog_routed_total` counts requests that were routed to the default catalog because no explicit catalog namespace was present
- `hms_proxy_lock_request_split_total` counts lock requests that named several catalogs and were routed to one of them, the other components dropped from the request that reached the backend
- `hms_proxy_rate_limited_total` counts requests rejected by overload protection with labels for the limiting dimension, configured scope, method family, and resolved catalog
- `hms_proxy_filtered_objects_total` counts databases or tables hidden by selective federation exposure rules before they are returned to the client
- `hms_proxy_synthetic_read_lock_events_total` tracks synthetic lock shim lifecycle transitions such as `acquire`, `check_lock`, `heartbeat`, `unlock`, `release_txn`, and `cleanup`
- `hms_proxy_synthetic_read_lock_store_failures_total` counts in-memory or ZooKeeper store failures grouped by operation and exception type
- `hms_proxy_synthetic_read_lock_handoffs_total` counts cases where one proxy instance continues serving a synthetic lock originally acquired through another instance
- `hms_proxy_synthetic_read_locks_active` exposes the number of currently visible synthetic locks for the configured store backend; it is adjusted in place on every acquire/release and re-synchronized with the store by the background expiry sweep (every 30s), so lock operations never pay for a store-wide listing
- `hms_proxy_synthetic_read_lock_store_info` is a constant-info gauge that marks whether this proxy runs with `in_memory` or `zookeeper` synthetic lock storage
- `hms_proxy_backend_session_acquire_timeouts_total` counts fail-fast events when the shared backend metastore session pool runs out of permits within the catalog's `latencyBudgetMs` (or 30s default); `operation=borrow` covers regular RPC dispatch, `operation=reconnect` covers admin reconnect attempts that could not quiesce the pool
- `hms_proxy_adaptive_timeout_reconnect_total` counts how often the adaptive socket timeout reconnected the shared backend client (and forced impersonation-cache eviction); use it to spot reconnect storms under volatile latency
- `hms_proxy_adaptive_timeout_reconnect_skipped_total` counts adaptive-timeout adjustments suppressed by the throttles (`reason=hysteresis` for sub-threshold deltas, `reason=cooldown` for events too close to a previous reconnect)
- `hms_proxy_iceberg_pointer_guard_events_total` counts the Iceberg pointer guard's decisions on `alter_table` / `alter_table_req`: `repaired` (the request would have erased the record's Iceberg state and was merged over it), `forward_commit` (an Iceberg commit built on the current pointer, passed through), `not_iceberg` (the record holds no pointer, remembered as such), `cache_suppressed` (answered from that memory, no backend read), `read_failed` (if the initial unlocked read failed the alter is passed through; if the locked re-read of a known Iceberg table fails, the alter is rejected with `MetaException` to avoid writing over a stale snapshot). Everything except `cache_suppressed` cost one `get_table`, so the added round trips and the cache hit rate are both readable from this one metric
- `hms_proxy_rest_requests_total` counts Iceberg REST HTTP requests by catalog prefix, route, and terminal HTTP status
- `hms_proxy_rest_request_duration_seconds` measures Iceberg REST request duration grouped by catalog prefix and route
- `hms_proxy_rest_listener_info` is a constant-info gauge that exposes the configured bind host and port of the Iceberg REST listener
- `hms_proxy_cache_requests_total` counts metadata cache lookups grouped by `cache` (`database_list`, `database_metadata`), `catalog`, and `result` (`hit`, `miss`)
- `hms_proxy_cache_entries` tracks the number of live entries stored in metadata caches grouped by `cache` and `catalog`
- `hms_proxy_cache_invalidations_total` counts metadata cache entry invalidations grouped by `cache`, `catalog`, and `reason` (`write`, `catalog`, `prune`, `all`)
- `hms_proxy_cache_refreshes_total` counts background proactive metadata cache refreshes and group disk cache flushes grouped by `cache` (`database_list`, `database_metadata`, `group_disk`) and `status` (`success`, `error`)
- `hms_proxy_cache_invalidation_events_published_total` and `hms_proxy_cache_invalidation_events_received_total` track published and received ZooKeeper distributed cache invalidation events grouped by `target` (`table`, `database`, `catalog`, `all`)
- `hms_proxy_cache_invalidation_errors_total` counts ZooKeeper distributed cache invalidation errors grouped by `action` (`publish`, `receive`, `purge`)
- `hms_proxy_ranger_evaluations_total` counts Apache Ranger policy evaluations grouped by `catalog`, `resource_type` (`database`, `table`), `access_type` (`select`, `read`, `use`, `show`), and `result` (`allowed`, `denied`)
- `hms_proxy_ranger_evaluation_duration_seconds` measures Apache Ranger policy evaluation duration in seconds grouped by `catalog` and `resource_type`
- `hms_proxy_ranger_filtered_objects_total` counts databases and tables hidden by Ranger authorization filters during listing RPCs grouped by `catalog` and `resource_type`
- `hms_proxy_ranger_plugin_info` is an info gauge exposing the active Ranger plugin configuration (`catalog`, `service_name`, `service_type`, `app_id`)
- `hms_proxy_jvm_memory_used_bytes`, `hms_proxy_jvm_memory_committed_bytes`, and `hms_proxy_jvm_memory_max_bytes` report JVM memory usage in bytes by memory `area` (`heap` or `nonheap`)
- `hms_proxy_jvm_memory_pool_used_bytes`, `hms_proxy_jvm_memory_pool_committed_bytes`, and `hms_proxy_jvm_memory_pool_max_bytes` track memory across individual JVM memory pools (`pool`, `area`)
- `hms_proxy_jvm_buffer_pool_used_bytes`, `hms_proxy_jvm_buffer_pool_total_capacity_bytes`, and `hms_proxy_jvm_buffer_pool_count` report NIO buffer pool usage by `pool` (`direct` or `mapped`)
- `hms_proxy_up` is always `1` while the process serves `/metrics`; a dead or hung process shows up as `up == 0` in Prometheus itself. `hms_proxy_start_time_seconds` is the process start time and reveals restarts
- `hms_proxy_backend_up` is `1` when the backend passes the same check as `/readyz`: connected, not `degraded` (the flag holds until the next successful call or probe), and its circuit is not `OPEN`. `hms_proxy_backend_last_success_timestamp_seconds` is the time of the last successful call or probe, `hms_proxy_backend_last_probe_timestamp_seconds` the time of the last background probe (`0` until one has run), and `hms_proxy_backend_circuit_state` the one-hot circuit breaker state (`closed`, `open`, `half_open`). All four are sampled at scrape time from the same runtime state that backs `/readyz`

#### Liveness metrics

Only the background poller `routing.backend-state-polling.enabled=true` reports backend liveness
independently of client traffic: every `interval-ms` the proxy opens a dedicated session to each
backend and calls `getStatus`. Without it `hms_proxy_backend_up` follows client requests only: a
backend starts out as connected, and the value does not change while there is no traffic. The
database cache background refresh (`routing.database-*-cache.background-refresh.*`) is not a
substitute: it only refreshes entries that clients have read recently.

A failure to connect to a backend (unknown host, refused connection) counts as a connectivity
failure: the backend gets `connected=false`, the circuit breaker counts it, and `/readyz` reports
`backendConnectivity: false`. A probe that has not returned within an interval is not started again
until it does: the metastore client does not stop its connect retries on cancellation, and a second
probe of the same backend would take another thread. Such a backend is marked unavailable (`previous
probe still running`), and the probes of the other backends do not wait in the queue. With
`routing.backend-state-polling.max-parallelism` below the number of catalogs the queue is still
possible: the probe pool is never larger than that value. A probe that returned before it is awaited
counts by its own result even when a hung probe of another backend used up the round's shared
deadline. Without background polling `/readyz` probes the backends itself under the same rules: both
paths use one `routing/BackendProbeRunner`.

Example alerts (with `interval-ms=10000`):

```yaml
- alert: HmsProxyDown
  expr: up{job="hms-proxy"} == 0
  for: 1m
- alert: HmsProxyBackendDown
  expr: hms_proxy_backend_up == 0
  for: 1m
# The background probe stopped running: a stuck poll cycle or polling turned off.
- alert: HmsProxyBackendProbeStale
  expr: time() - hms_proxy_backend_last_probe_timestamp_seconds > 60
  for: 1m
```

Despite the historical `synthetic_read_lock` metric names, the shim now also serves eligible
non-transactional `NO_TXN` DDL locks and non-transactional write locks on non-default catalogs.

The bundled Grafana dashboard at `monitoring/grafana/hms-proxy-dashboard.json` includes panels for
synthetic lock activity, handoffs, store failures, and active lock counts, plus a `store_mode`
templating variable for quickly switching between `in_memory` and `zookeeper` views.

### Structured audit log

The proxy emits one structured audit log record per request through the logger
`io.github.mmalykhin.hmsproxy.audit`. Each record is a single-line JSON object with fields such as
`requestId`, `method`, `operationClass`, `catalog`, `backend`, `status`, `durationMs`,
`remoteAddress`, `authenticatedUser`, `routed`, `fanout`, `fallback`, and
`defaultCatalogRouted`. When a request targets a specific object, `database` and `table` are
included; on errors, a compact `error` field (`<ExceptionClass>: <message>`, capped at 512
characters) is added; when Ranger evaluates the request (or is bypassed for the service principal),
`accessResult` (`allowed`, `denied`, or `bypass`) and `rangerPolicyId` (positive matching Ranger
policy ID, including explicit deny policies, or `null` on default deny / fail-closed error /
`bypass`) are included.

Client-controlled values (`authenticatedUser`, `remoteAddress`, `error`) are JSON-escaped, including
every control character below `0x20`, so a hostile principal or address cannot break the record for
log collectors. Non-ASCII characters are emitted verbatim as UTF-8.

Example:

```json
{"event":"hms_proxy_audit","requestId":42,"method":"get_table_req","operationClass":"metadata_read","catalog":"catalog1","backend":"catalog1","database":"hr_dm","table":"employees","status":"ok","accessResult":"allowed","rangerPolicyId":17,"durationMs":8,"routed":true,"fanout":false,"fallback":false,"defaultCatalogRouted":false,"remoteAddress":"10.20.30.40","authenticatedUser":"alice@EXAMPLE.COM"}
```

The bundled `log4j.properties` routes this logger to its own appender, `logs/hms-proxy-audit.log`
(rolling at 100MB with 10 backups), with no layout prefix so the file stays valid JSON lines, and
with additivity off so audit records do not mix into the general log. Point it somewhere else, or
ship it to your log pipeline, by overriding the `auditFile` appender in your own
`log4j.properties`. Silencing the logger below `INFO` also skips building the record, so nothing is
computed for output nobody reads.

### Grafana dashboard

A ready-to-import Grafana dashboard is included in
`monitoring/grafana/hms-proxy-dashboard.json` (compatible with Grafana 9.4+ / 11.x, with the top
**Liveness & Circuit Breakers** row expanded by default and the remaining detail rows collapsed).
It covers every `hms_proxy_*` metric: proxy and backend liveness (including circuit breaker state
and time since last backend success/probe), request rate, latency, backend failures, compatibility
fallbacks, session pool timeouts / validations / non-replayed calls, adaptive timeout, routing
(default-catalog, ambiguous routing, cross-DC/shadow catalog fallbacks, split multi-catalog locks),
rate limiting, metadata filtering, synthetic read locks, impersonation pool and delegation token
cancellations, Iceberg REST and Iceberg pointer guard, metadata cache (including background
refreshes and ZooKeeper distributed invalidation bus), Apache Ranger, and JVM Memory (per-`instance`
heap/non-heap usage, used/committed/max memory pools, and direct/mapped NIO buffer pools).

### Selective federation exposure

You can publish only part of a backend namespace while keeping routing and write policy unchanged.
This lets you migrate and roll out multi-tenant configuration in parts: clients do not see
metadata of objects outside the allowlist.

Per catalog:

```properties
# Backward-compatible default
catalog.catalog1.expose-mode=ALLOW_ALL

# Safer rollout mode: only matched objects are visible
catalog.catalog1.expose-mode=DENY_BY_DEFAULT
catalog.catalog1.expose-db-patterns=sales,finance_.*
catalog.catalog1.expose-table-patterns.sales=orders_.*,events
catalog.catalog1.expose-table-patterns.finance_.*=audit_.*
```

Rules:

- regexes are matched case-insensitively
- matching is done against backend names, not externalized proxy names
- matching uses the whole string; `sales` matches only `sales`, while `sales_.*` matches `sales_eu`
- `catalog.<name>.expose-db-patterns` is an allowlist for backend database names inside that catalog
- `catalog.<name>.expose-table-patterns.<dbRegex>` is an allowlist for table names inside databases whose backend db name matches `<dbRegex>`
- table rules narrow visibility for matching databases; unmatched tables are filtered out
- with `DENY_BY_DEFAULT`, databases without a matching db rule or table rule are hidden
- a matching table rule can expose a database even when no db-level rule is present, but only matching tables inside that database stay visible

The filter is applied on metadata read paths such as `get_all_databases`, `get_databases`,
`get_table*`, `get_tables*`, `get_table_meta`, and Hortonworks `get_tables_ext`.

Behavior by API shape:

- list-style RPCs such as `get_all_databases`, `get_all_tables`, `get_tables`, `get_table_meta`, and `get_tables_ext` silently drop hidden objects from the response
- direct lookups such as `get_database`, `get_table`, and `get_table_req` fail as "not found" when the target object is filtered out
- `hms_proxy_filtered_objects_total{method,catalog,object_type}` counts both hidden databases and hidden tables

Examples:

```properties
# 1. Publish only one database during migration
catalog.catalog1.expose-mode=DENY_BY_DEFAULT
catalog.catalog1.expose-db-patterns=sales

# 2. Publish one database, but only selected tables inside it
catalog.catalog1.expose-mode=DENY_BY_DEFAULT
catalog.catalog1.expose-table-patterns.sales=orders_.*,customers

# 3. Keep the catalog open by default, but narrow one sensitive database
catalog.catalog1.expose-mode=ALLOW_ALL
catalog.catalog1.expose-table-patterns.audit=.*_public
```

What those examples mean:

- example 1 exposes only backend db `sales`
- example 2 makes backend db `sales` visible and exposes only tables matching `orders_.*` plus `customers`
- example 3 leaves all databases visible, but in backend db `audit` returns only tables matching `.*_public`

For non-default catalogs, remember that filters still use backend db names such as `sales`, not
external names like `catalog2__sales`.

## Transactional DDL guard

You can ask the proxy to protect table creation or table alteration when the incoming table
metadata marks a managed table as transactional:

- `transactional=true`
- any non-empty `transactional_properties`

The rule applies to every `create_table*` and `alter_table*` RPC, including
`create_table_with_environment_context` (the call `HiveMetaStoreClient` actually sends for
`createTable`), `create_table_with_constraints`, and `alter_table_with_cascade`. The `*_req`
wrappers from Hive 4 and Hortonworks front doors are unwrapped into these RPCs before the guard
runs, so they are covered too. It is evaluated only for `MANAGED_TABLE`. External tables are left
unchanged.

Reject mode:

```properties
guard.transactional-ddl.mode=REJECT_TRANSACTIONAL
```

Rewrite mode:

```properties
guard.transactional-ddl.mode=REWRITE_TRANSACTIONAL_TO_EXTERNAL
```

In rewrite mode the proxy rewrites the incoming table to `EXTERNAL_TABLE`, adds
`external.table.purge=true`, and removes `transactional` plus `transactional_properties`.
If you also need physical file deletion on Apache `3.1.3` backends, combine this with
`federation.external-table-drop-purge.mode=BEST_EFFORT` and a per-catalog allowlist via
`catalog.<name>.conf.hms.proxy.external-table-drop-purge.allowed-prefixes`.

You can also scope it to specific client IPs or CIDR ranges:

```properties
guard.transactional-ddl.mode=REJECT_TRANSACTIONAL
guard.transactional-ddl.client-addresses=10.10.0.15,10.20.0.0/16,2001:db8::/64
```

If `guard.transactional-ddl.client-addresses` is set, the rule is evaluated only for matching
clients. If it is omitted, all clients are covered.

## Rate limiting / overload protection

The proxy can also reject bursts before they become backend overload. This protection is local to
each proxy instance and uses token-bucket limits with:

- a steady refill rate via `requests-per-second`
- an optional short burst allowance via `burst`
- independent buckets, so a request must pass every configured scope that applies to it

Supported scopes:

- per authenticated client principal: `rate-limit.principal.*`
- per exact source IP: `rate-limit.source.*`
- per source CIDR rule: `rate-limit.source-cidr.<name>.*`
- per HMS method family: `rate-limit.method-family.<family>.*`
- per logical catalog: `rate-limit.catalog.<catalog>.*`
- per high-risk RPC class: `rate-limit.rpc-class.<class>.*`

Supported method families:

- `metadata_read`
- `metadata_write`
- `service_global_read`
- `service_global_write`
- `acid_namespace_bound_write`
- `acid_id_bound_lifecycle`
- `admin_introspection`
- `compatibility_only_rpc`

Supported RPC classes:

- `write`
- `ddl`
- `txn`
- `lock`

Limit behavior:

- per-principal limits apply only when the front door exposes an authenticated user, for example Kerberos/SASL
- `rate-limit.source-cidr.<name>` is an aggregate bucket for the whole configured CIDR rule, not a separate bucket per IP
- if one source IP matches several CIDR rules, all matching rules are enforced
- per-catalog limits are enforced when the request actually resolves or touches a catalog/backend; fanout reads can therefore consume more than one catalog bucket
- one RPC can match several classes at once, for example a lock/txn write can count toward `write`, `txn`, and `lock`
- when a limit is exceeded the client receives a `MetaException` and the request is recorded with `status="throttled"`
- the number of tracked dynamic buckets (per `principal`, `source` IP, etc.) is bounded by `rate-limit.max-buckets` (default `50000`, `0` disables the cap): expired buckets are pruned first, followed by oldest-seen eviction
- under Kerberos, `flushCache()` actually invalidates caches only for same-realm service principals and `GSSAPI` admins listed in `security.token-store-admin-principals` (both full principals and same-realm short names are supported); calls from other clients (including `DIGEST-MD5` delegation tokens and regular users) are safely ignored as a no-op without throwing, because `flushCache()` in Hive Thrift IDL declares no exceptions (`NONE`/`SIMPLE` unchanged)

Example:

```properties
# Hard cap on tracked per-principal / per-IP token buckets (0 disables cap)
rate-limit.max-buckets=50000

# Per authenticated principal
rate-limit.principal.requests-per-second=60
rate-limit.principal.burst=120

# Per exact source IP
rate-limit.source.requests-per-second=30
rate-limit.source.burst=60

# Aggregate bucket for a whole subnet or pool
rate-limit.source-cidr.hs2-pool.cidrs=10.10.0.0/16,10.20.0.0/16
rate-limit.source-cidr.hs2-pool.requests-per-second=200
rate-limit.source-cidr.hs2-pool.burst=300

# Method-family shaping
rate-limit.method-family.metadata_read.requests-per-second=600
rate-limit.method-family.metadata_read.burst=1000

# Per catalog
rate-limit.catalog.catalog1.requests-per-second=300
rate-limit.catalog.catalog2.requests-per-second=120

# Extra protection for high-risk RPC classes
rate-limit.rpc-class.write.requests-per-second=80
rate-limit.rpc-class.ddl.requests-per-second=15
rate-limit.rpc-class.txn.requests-per-second=30
rate-limit.rpc-class.lock.requests-per-second=50
```

Recommended production starting point:

- use `principal` for runaway HS2 sessions or bad end users
- use `source` and `source-cidr` for tooling, scanners, or large client pools
- use `method-family.metadata_read` to cap scan-heavy metadata discovery
- use `catalog.<name>` to keep one hot catalog from starving the others
- keep stricter limits on `ddl`, `txn`, and `lock` than on plain metadata reads

## Frontend profile and runtime jars

You can also choose which HMS version the proxy advertises on the front door:

```properties
compatibility.frontend-profile=APACHE_3_1_3
```

or for Hortonworks clients:

```properties
compatibility.frontend-profile=HORTONWORKS_3_1_0_3_1_0_78
```

or for HDP `3.1.0.3.1.5.6150-1` clients:

```properties
compatibility.frontend-profile=HORTONWORKS_3_1_0_3_1_5_6150_1
```

That changes the value returned by `getVersion()` while keeping the same proxy routing logic.

### Multiple front-end listeners on different ports

The Thrift protocol has no version-negotiation handshake, so the proxy cannot tell which Hive
version a client speaks from the first request (much like HiveServer2's split between binary
and HTTP protocols). When two different client populations need different `getVersion()`
identities or different runtime jars, run multiple Thrift listeners on different ports:

```properties
server.port=9083
compatibility.frontend-profile=APACHE_3_1_3

additional-frontends=hdp
additional-frontends.hdp.port=9084
additional-frontends.hdp.frontend-profile=HORTONWORKS_3_1_0_3_1_5_6150_1
additional-frontends.hdp.standalone-metastore-jar=hive-metastore/hive-standalone-metastore-3.1.0.3.1.5.6150-1.jar
```

The primary listener stays on `server.port` with its own `compatibility.frontend-profile`.
Each `additional-frontends.<name>.*` block defines an independent listener:

| Key | Required | Default |
| --- | --- | --- |
| `additional-frontends.<name>.port` | yes | — |
| `additional-frontends.<name>.frontend-profile` | yes | — |
| `additional-frontends.<name>.standalone-metastore-jar` | yes for non-`APACHE_3_1_3` | — |
| `additional-frontends.<name>.bind-host` | no | `server.bind-host` |
| `additional-frontends.<name>.min-worker-threads` | no | `server.min-worker-threads` |
| `additional-frontends.<name>.max-worker-threads` | no | `server.max-worker-threads` |
| `additional-frontends.<name>.client-socket-timeout-ms` | no | `server.client-socket-timeout-ms` |
| `additional-frontends.<name>.tcp-keepalive` | no | `server.tcp-keepalive` |
| `additional-frontends.<name>.tcp-keepalive-idle-seconds` | no | `server.tcp-keepalive-idle-seconds` |
| `additional-frontends.<name>.tcp-keepalive-interval-seconds` | no | `server.tcp-keepalive-interval-seconds` |
| `additional-frontends.<name>.tcp-keepalive-count` | no | `server.tcp-keepalive-count` |
| `additional-frontends.<name>.thrift.max-string-length-bytes` | no | `server.thrift.max-string-length-bytes` |
| `additional-frontends.<name>.thrift.max-container-length` | no | `server.thrift.max-container-length` |
| `additional-frontends.<name>.sasl-handshake-timeout-ms` | no | `server.sasl-handshake-timeout-ms` |
| `additional-frontends.<name>.sasl-max-frame-bytes` | no | `server.sasl-max-frame-bytes` |

All listeners share the same `RoutingMetaStoreProxy`, federation, security (`FrontDoorSecurity`
including SASL/Kerberos), audit and Prometheus metrics. Only the wire-level Thrift API
differs per port.

Additional listeners run on daemon threads and are stopped before the router and the front-door
security are closed, so a failure while starting one listener cannot leave the JVM alive with a
port still held. See [Front-door socket lifetime and shutdown](#front-door-socket-lifetime-and-shutdown).

Every listener must own its `host:port`. Startup fails when an additional frontend collides with
the primary listener, with another additional frontend, or with the management listener — including
the management default `server.port + 1000` — and a wildcard bind host such as `0.0.0.0` counts as a
collision with any host on the same port.

For a real Hortonworks front door, point the proxy to an HDP `standalone-metastore` jar:

```properties
compatibility.frontend-profile=HORTONWORKS_3_1_0_3_1_0_78
compatibility.frontend-standalone-metastore-jar=/opt/hms-proxy/hive-metastore/hive-standalone-metastore-3.1.0.3.1.0.0-78.jar
```

For HDP `3.1.0.3.1.5.6150-1`, point the proxy to the matching jar:

```properties
compatibility.frontend-profile=HORTONWORKS_3_1_0_3_1_5_6150_1
compatibility.frontend-standalone-metastore-jar=/opt/hms-proxy/hive-metastore/hive-standalone-metastore-3.1.0.3.1.5.6150-1.jar
```

For isolated Hortonworks backend runtimes, you can also point the proxy to a backend jar explicitly:

```properties
compatibility.backend-standalone-metastore-jar=/opt/hms-proxy/hive-metastore/hive-standalone-metastore-3.1.0.3.1.0.0-78.jar
```

or:

```properties
compatibility.backend-standalone-metastore-jar=/opt/hms-proxy/hive-metastore/hive-standalone-metastore-3.1.0.3.1.5.6150-1.jar
```

For Hortonworks backend runtimes the proxy forces `hive.metastore.uri.selection=SEQUENTIAL`
inside the isolated metastore client. This avoids a known HDP 3.1.0.x client bug in the
random URI selection path when `HiveMetaStoreClient` resolves backend metastore URIs.

Backend runtime is configured explicitly per catalog. If `catalog.<name>.runtime-profile` is not
set, the proxy uses `APACHE_3_1_3` for that catalog:

```properties
catalog.hdp.runtime-profile=HORTONWORKS_3_1_0_3_1_0_78
catalog.hdp.backend-standalone-metastore-jar=/opt/hms-proxy/hive-metastore/hive-standalone-metastore-3.1.0.3.1.0.0-78.jar

catalog.apache.runtime-profile=APACHE_3_1_3
```

For HDP `3.1.0.3.1.5.6150-1`, configure the catalog the same way:

```properties
catalog.hdp.runtime-profile=HORTONWORKS_3_1_0_3_1_5_6150_1
catalog.hdp.backend-standalone-metastore-jar=/opt/hms-proxy/hive-metastore/hive-standalone-metastore-3.1.0.3.1.5.6150-1.jar
```

With that jar present, the proxy can open the selected Hortonworks backend runtime in an isolated
classloader. Runtime choice is not autodetected from the backend server version; it follows the
configured `catalog.<name>.runtime-profile`.

For the front door, the proxy instantiates the Hortonworks thrift `Processor` in an isolated
classloader and bridges overlapping RPCs to the internal Apache `3.1.3` handler automatically.
Selected HDP-only methods are also adapted to Apache equivalents:

- `get_database_req` -> `get_database` for HDP `3.1.0.3.1.5.6150-1`
- `create_table_req` -> `create_table` / `create_table_with_environment_context` / `create_table_with_constraints`
- `truncate_table_req` -> `truncate_table`
- `alter_table_req` -> `alter_table` / `alter_table_with_environment_context`
- `alter_partitions_req` -> `alter_partitions` / `alter_partitions_with_environment_context`
- `rename_partition_req` -> `rename_partition`
- `get_partitions_by_names_req` -> `get_partitions_by_names`
- `update_table_column_statistics_req` -> `set_aggr_stats_for`
- `update_partition_column_statistics_req` -> `set_aggr_stats_for`
- `add_write_notification_log` -> direct Hortonworks passthrough only to a Hortonworks backend
- `get_tables_ext` -> direct Hortonworks passthrough only to a Hortonworks `3.1.0.3.1.5.6150-1` backend
- `get_all_materialized_view_objects_for_rewriting` -> direct Hortonworks passthrough only to a Hortonworks `3.1.0.3.1.5.6150-1` backend via `routing.default-catalog`

Some HDP-only methods still do not have a safe Apache mapping, so they remain unsupported and fail
explicitly rather than returning a misleading success response.

View/materialized-view notes:
- view SQL rewrite is enabled by default (`federation.view-text-rewrite.mode=REWRITE`)
- rewrite is parser-less: a lexical scanner tracks table positions
  (`FROM`, `JOIN`, `INTO`, `TABLE`, `UPDATE`) and rewrites the database qualifier of a reference
  standing in one of them, or qualifies an unqualified table with the external database; it does not parse the full Hive SQL grammar
- CTEs in `WITH ... AS (...)`, string literals, `--` and `/* */` comments, numbers and backquoted identifiers are skipped, so
  their content is never rewritten; column qualifiers and table aliases (`t.col` in
  `select t.col from sales.orders t`) are left alone even when they collide with a database name
- `catalog.db.table` references keep their catalog qualifier: outbound rewrite collapses
  `<backend catalog>.<db>.<table>` into the external database name, and any other catalog prefix is
  left untouched instead of being silently retargeted
- inbound rewrite internalizes only references of the view's own catalog; a cross-catalog reference
  like `catalog2__dim.table_x` is stored in the backend in its external form and returned to the
  client unchanged, so such a view reads through the proxy but not for a client that reads the
  backend directly
- whatever cannot be resolved unambiguously stays untouched and is logged at `DEBUG` by
  `ViewDefinitionCompatibility`; an unrewritten reference surfaces as an explicit backend error
  rather than as a silently corrupted view definition
- by default both `viewExpandedText` and client-facing `viewOriginalText` are rewritten
  (`federation.view-text-rewrite.preserve-original-text=false`), as well as Spark view parameters
  (`view.default.database`), so query engines like Spark properly resolve references with the proxy prefix;
  set it to `true` if you want to preserve the raw stored original SQL
- dialect-specific text (variable substitution such as `${hiveconf:db}`, macros, engine-specific
  hints) is out of scope and still needs validation in your environment

## ACID / txn / lock policy

- request-based ACID methods carrying a routable namespace in their payload, such as
  `get_valid_write_ids`, `allocate_table_write_ids`, `compact`, `compact2`,
  `add_dynamic_partitions`, `fire_listener_event`, `repl_tbl_writeid_state`,
  route by payload
- id-only lifecycle methods, such as `open_txns`, `commit_txn`, `abort_txn`,
  `abort_txns`, `check_lock`, `unlock`, `heartbeat`, `heartbeat_txn_range`,
  are pinned to `routing.default-catalog`
- this is an intentional design choice: the proxy does not attempt to act as a distributed ACID coordinator across
  multiple backend metastores

## Logging

The bundled `log4j.properties` is the default configuration, and the proxy bootstraps it at runtime
if no appenders are configured, so a plain `java -jar ...` launch still gets logs. Defaults:

- root logger at `INFO`, writing to stderr and to `logs/hms-proxy.log` (rolling at 50MB, 10 backups)
- the proxy package `io.github.mmalykhin.hmsproxy` at `INFO`
- the audit logger `io.github.mmalykhin.hmsproxy.audit` at `INFO` into its own
  `logs/hms-proxy-audit.log`

Override any of it with your own `log4j.properties` on the classpath.

The binding is `slf4j-reload4j`. reload4j is a drop-in fork of the EOL log4j 1.2.17 with the known
CVEs removed, so the configuration format stays log4j 1.x and existing `log4j.properties` files keep
working unchanged. The pieces reload4j dropped — `org.apache.log4j.jmx.*`, the `lf5` viewer and
`NTEventLogAppender` — are the only things a hand-written configuration can no longer reference.

### Debug tracing

Per-request debug tracing is off by default: it renders every request argument and every backend
response through `DebugLogUtil`, which costs real CPU and allocation on each RPC. Turn it on
deliberately, per environment or per incident:

```properties
log4j.logger.io.github.mmalykhin.hmsproxy=DEBUG
```

With it enabled, each client call gets a `requestId`, and the logs include:

- incoming HMS request method and arguments
- selected backend catalog
- proxied thrift method and rewritten arguments
- backend response or backend error
- final client response or client-visible error

Rendered values are bounded (10 elements per collection, 3 levels deep, ~4000 characters per
record), but the volume is still substantial on a busy proxy. Turn it back to `INFO` when done.

Note that `INFO` on the proxy package already keeps the `trace stage=client-request` /
`backend-request` write-path trace lines, so most operational debugging does not need `DEBUG`.

## HiveServer2

Point HiveServer2 `hive.metastore.uris` to this proxy instead of a single backend HMS.
For multi-catalog deployments, prefer Hive versions and clients that preserve catalog fields.
If your clients are older, use `catalog<separator>db.table` naming consistently, with
`<separator>` taken from `routing.catalog-db-separator`.

For Beeline/HS2 SQL workloads, a non-dot separator is usually used instead of `.`.
Recommended example:

```properties
routing.catalog-db-separator=__
```

This only changes the external legacy spelling from the canonical routing model above.

### Working with GUI clients (DBeaver, Hue, DataGrip)

When using HiveServer2 JDBC drivers, graphical tools query schemas and tables via `DatabaseMetaData.getTables(catalog, schemaPattern, tableNamePattern, ...)`.

Internally, HiveServer2's `MetadataOperation.convertSchemaPattern` translates SQL LIKE schema patterns into regular expressions by replacing unescaped underscores `_` with dots `.`. Consequently, when using the canonical `__` separator, a schema name like `remote__default` is queried as pattern `remote..default` (and catalogs containing underscores, such as `remote_hdp__sales`, become `remote.hdp..sales`).

The proxy handles this as follows:
- `CatalogRouter` matches schema pattern prefixes both in their literal form (`catalog__`) and in HiveServer2's converted form (`catalog.replace('_', '.') + '..'`).
- Metadata requests (`get_table_meta`, `get_databases`) with patterns like `catalog..*` or `catalog..db` are routed to the target backend catalog with the stripped backend pattern (e.g. `db` or `*`).
- Returned objects (`TableMeta`, database names) are dynamically externalized using the configured separator (`catalog__db`), so DBeaver and Hue navigator trees show the tables and schemas of remote catalogs.

If HiveServer2 metadata writes behave differently through the proxy than directly against the
backend HMS, try enabling:

```properties
federation.preserve-backend-catalog-name=true
```

This only changes the returned `catName`/`catalogName`, typically to backend values such as
`hive`. Backend selection still follows the canonical routing model above.

If your workloads depend on Hive views or materialized views across multiple catalogs, view SQL
rewrite is enabled by default:

```properties
federation.view-text-rewrite.mode=REWRITE
federation.view-text-rewrite.preserve-original-text=false
```

That rewrites view SQL between external and internal names (covering both the view's own database and references to sibling databases in the same catalog while leaving cross-catalog references external), including `viewOriginalText` and Spark properties
`view.default.database` / the trailing namespace element of `view.catalogAndNamespace.part.*` (keeping `spark_catalog` intact). If you need to disable view rewrite, set `federation.view-text-rewrite.mode=DISABLED`,
or set `federation.view-text-rewrite.preserve-original-text=true` to keep raw `viewOriginalText`. Neither switch
changes backend selection for the RPC itself.

If you need the proxy to physically delete external-table data on Apache `3.1.3` backends after
`DROP TABLE`, enable:

```properties
federation.external-table-drop-purge.mode=BEST_EFFORT
catalog.catalog2.conf.hms.proxy.external-table-drop-purge.allowed-prefixes=hdfs://ns-catalog2/tmp/,hdfs://ns-catalog2/data/external/
```

This hook currently applies only to `drop_table` and `drop_table_with_environment_context` when
`deleteData=true` (drops without `PURGE` / with `deleteData=false` leave data untouched), only for
backend runtime `APACHE_3_1_3`, only when the table is already `EXTERNAL_TABLE` with
`external.table.purge=true`, and only when the qualified and symlink-resolved (`resolvePath`)
`LOCATION` is a strict descendant (never the allowlist root itself) under a configured prefix
without `..` traversal and with a compatible URI scheme/authority. When backend impersonation is
enabled, deletion executes under the caller's identity (`createProxyUser` in Kerberos mode) rather
than the service principal alone. The proxy deletes data only after the backend metastore drop
succeeds; purge failures are logged and do not roll back the metadata delete. Keep the allowlist
narrow because matching locations are deleted recursively through Hadoop `FileSystem`.

The recursive delete runs on a small background worker pool (threads named
`hms-proxy-drop-purge-*`), so `drop_table` returns as soon as the metadata delete succeeds and does
not hold a Thrift worker for the whole delete. A successful `DROP TABLE` therefore does not
mean that the data is already gone — watch the proxy log for the purge outcome. Pending purges
are awaited during proxy shutdown; purges still queued after that are logged and skipped.

### External table and partition location rewriting and normalization

When clients operate across multiple Hadoop clusters (e.g., when upstream engines are configured with `hdfs://frontend-ns` or specify unqualified paths such as `/data/...`), the proxy can automatically normalize storage locations of external tables and partitions targeting the underlying catalog's HDFS:

```properties
# Automatically qualify paths missing a scheme/authority (e.g. /data/ext -> hdfs://backend-ns/data/ext)
federation.external-table-location-rewrite.mode=QUALIFY_UNQUALIFIED

# Or replace the frontend source cluster authority with the target backend cluster authority
# federation.external-table-location-rewrite.mode=REWRITE_IF_SOURCE_DEFAULT_FS
# federation.external-table-location-rewrite.source-default-fs=hdfs://frontend-ns
```

Modes for `federation.external-table-location-rewrite.mode`:
- `DISABLED` (default): storage location URIs (`sd.location`) are passed to the backend without modification.
- `QUALIFY_UNQUALIFIED`: unqualified paths (missing scheme and authority) are automatically qualified with the target catalog's default filesystem (`fs.defaultFS` from `catalog.<name>.conf.fs.defaultFS`).
- `REWRITE_IF_SOURCE_DEFAULT_FS`: if the incoming URI matches `federation.external-table-location-rewrite.source-default-fs` (defaults to default-catalog `fs.defaultFS`), its authority is replaced with the target catalog's `fs.defaultFS`.

Location rewriting applies to `Table` and `Partition` objects across all mutating RPCs (`create_table*`, `alter_table*`, `add_partition*`, `alter_partition*`, `alter_partitions*`, `rename_partition*`) and is refreshed automatically on hot-reload.

Then a non-default catalog is used through the external database name:

```sql
USE catalog2__sales;
SHOW TABLES IN catalog2__sales;
SELECT * FROM `catalog2__sales`.orders LIMIT 10;
```

If you keep the default separator `.`, older Hive SQL clients can treat `catalog.db.table`
ambiguously, so `__` is usually the safer choice.

## Iceberg REST catalog frontend

The proxy can also run a parallel HTTP listener that speaks the Iceberg REST
Catalog spec, backed by the same routing/federation pipeline as the Thrift HMS
front door. Status: experimental; the full write surface `RESTCatalogAdapter`
exposes - table writes (create, commit, drop, rename, register), view writes
(create, commit, drop, rename) and namespace DDL (create, update properties,
drop), plus multi-table transaction commit - is supported, but only when the
target namespace resolves to `routing.default-catalog`. Iceberg clients
(PyIceberg, Spark `iceberg-rest`, Trino `iceberg-rest`) can discover and load
Iceberg tables stored in HMS via the standard `metadata_location` table
parameter.

Table writes and the default-catalog-only gate landed first; view writes and
multi-table transaction commit were already reachable at that point too - the
REST dispatch path for them shares the same generic `RoutingHiveCatalog`/
`RoutingMetaStoreClient` plumbing table writes use, and `WriteRouteGate`
already classified all thirteen routes as writes - they were not yet
advertised in `GET /v1/config` or covered by smoke. Namespace DDL is
new: `RoutingMetaStoreClient` did not implement `createDatabase`,
`alterDatabase` or `dropDatabase` until now, so `POST /v1/{prefix}/namespaces`
and friends answered `UnsupportedOperationException` regardless of catalog.

Why writes are default-catalog only: only the default catalog's tables
are backed by a real HMS lock (see [ZooKeeper storage for synthetic read
locks](#zookeeper-storage-for-synthetic-read-locks)); every other
catalog is served by the synthetic lock shim, which grants an `EXCLUSIVE`
lock unconditionally with no conflict checking. A commit routed there would
believe it owns the table while silently racing - and possibly losing to - a
concurrent writer, corrupting `metadata.json` without ever reporting a
conflict. `WriteRouteGate` enforces this on the resolved catalog, not on
the request's own URL prefix: the default catalog's own prefix also exposes
every other catalog's databases as federated `<catalog><separator><db>`
names (see [Supported endpoints](#supported-endpoints) below), so a create
under `/v1/{default-prefix}/namespaces/apache__default/tables` is refused
exactly like a direct create under `/v1/apache/namespaces/default/tables` -
both resolve to the `apache` catalog and get the same `403`
(`ForbiddenException`) with a message naming the resolved catalog. This
applies uniformly to every one of the thirteen write routes below - table,
view and namespace DDL, and transaction commit alike. `GET /v1/config` and
`GET /v1/{prefix}/config` advertise this asymmetry directly: the default
catalog's `endpoints` list carries all thirteen write routes below, every
other catalog's carries only the nine read routes, so a spec-compliant client
discovers the restriction instead of learning about it from a failed request.

Enable it via:

```properties
rest-catalog.enabled=true
rest-catalog.port=9183
# Mandatory (fail-closed) when security.mode=KERBEROS: SPNEGO.
rest-catalog.kerberos.principal=HTTP/_HOST@EXAMPLE.COM
rest-catalog.kerberos.keytab=/etc/security/keytabs/spnego.service.keytab
# Optional: bound what a purge may delete (see the purge section below).
rest-catalog.purge.mode=ALLOWLIST
rest-catalog.purge.allowed-prefixes=hdfs://ns-default/warehouse/tablespace/
# Optional: additional URI prefixes allowed for Iceberg FileIO beyond each catalog's fs.defaultFS
# (required when Iceberg tables reside on S3 or secondary HDFS namespaces).
rest-catalog.file-io.allowed-prefixes=s3a://iceberg-bucket/warehouse
# Optional: max metadata/manifest file size readable via FileIO (default 64 MiB; 0 disables).
rest-catalog.max-metadata-file-bytes=67108864
```

`rest-catalog.purge.allowed-prefixes` is required by `ALLOWLIST` and rejected
with the other two modes; both contradictions fail the proxy at startup rather
than being ignored. When `security.mode=KERBEROS` and `rest-catalog` is enabled,
`rest-catalog.kerberos.principal` and `rest-catalog.kerberos.keytab` are mandatory
(fail-closed), and listener bind conflicts are checked against `server`, `management`,
and `additional-frontends`. When `security.mode=KERBEROS` and outbound Kerberos credentials
are configured, Iceberg `GuardedFileIO` operations execute under `UserGroupInformation.doAs`
using the shared cached TGT with automatic keytab relogin (`OutboundKerberosUgiCache`).

A request body is parsed into memory whole, one per worker thread, so its size (including drained
bodies on `GET`/`HEAD`/`DELETE`) is capped by `rest-catalog.max-request-body-bytes` (default
`16777216`, 16 MiB). A larger body is refused with `413` before any JSON parsing: from its
`Content-Length` header, or, for a chunked upload, as soon as more than the limit has been read.
The listener uses a bounded queue (`max(64, maxWorkerThreads * 4)`) and JDK HTTP server timeouts
instead of `CallerRunsPolicy` so saturation never blocks the NIO `Dispatcher`.

### Keeping an Iceberg table readable by Hive

Iceberg writes one of two storage descriptors on every commit. With the Hive
engine enabled it writes `storage_handler` and the concrete
`HiveIcebergInputFormat`/`OutputFormat`/`SerDe`; with it disabled it writes the
abstract `FileInputFormat`/`FileOutputFormat`/`LazySimpleSerDe` and removes
`storage_handler`. Which one it picks comes from the table's own
`engine.hive.enabled` property and, when the table sets none, from
`iceberg.engine.hive.enabled` in the committing engine's configuration.

A table created by Hive 4's `STORED BY ICEBERG` sets no such property, so a
single commit could leave it unreadable by Hive 3.1 clients, which fail with
`Cannot create an instance of InputFormat class
org.apache.hadoop.mapred.FileInputFormat`. Two settings prevent that, one per
write path, and both default to on:

| Key | Path it covers |
| --- | --- |
| `rest-catalog.hive-engine-descriptor` | The proxy's own REST commits: they write the Hive-engine descriptor. A table that sets `engine.hive.enabled` itself always wins over this, and an explicit `catalog.<name>.conf.iceberg.engine.hive.enabled` is respected rather than overwritten. |
| `routing.iceberg-pointer-guard.hive-engine-descriptor` | Commits arriving over Thrift from an engine the proxy cannot configure - a Hive 3.1 `INSERT`, for instance. The pointer guard keeps the descriptor the metastore record already holds instead of letting the request blank it. |

The guard only ever *keeps* a descriptor, never imposes one: a record without
`storage_handler` is a table with no Hive descriptor to lose, and its alters
pass through untouched. A table degraded before these settings existed repairs
itself on its next commit.

Requests to this listener are covered by the Prometheus metrics described in
[Prometheus metrics](#prometheus-metrics): `hms_proxy_rest_requests_total`,
`hms_proxy_rest_request_duration_seconds`, and `hms_proxy_rest_listener_info`.

### Supported endpoints

| Endpoint                                              | Status                          |
| ----------------------------------------------------- | ------------------------------- |
| `GET /v1/config`                                      | supported                       |
| `GET /v1/{prefix}/config`                             | supported                       |
| `GET /v1/{prefix}/namespaces`                         | supported                       |
| `GET /v1/{prefix}/namespaces/{ns}`                    | supported                       |
| `GET /v1/{prefix}/namespaces/{ns}/tables`             | supported (Iceberg tables only) |
| `GET /v1/{prefix}/namespaces/{ns}/tables/{tbl}`       | supported (Iceberg tables only) |
| `GET /v1/{prefix}/namespaces/{ns}/views`              | supported (real listing, empty unless Iceberg views exist) |
| `GET /v1/{prefix}/namespaces/{ns}/views/{view}`       | supported (Iceberg views only)  |
| `HEAD /v1/{prefix}/namespaces/{ns}`                    | supported (204 if exists, 404 if not) |
| `HEAD /v1/{prefix}/namespaces/{ns}/tables/{tbl}`      | supported (204 if exists, 404 if not) |
| `HEAD /v1/{prefix}/namespaces/{ns}/views/{view}`      | supported (204 if exists, 404 if not) |
| `POST /v1/{prefix}/namespaces/{ns}/tables`             | supported for the default catalog only (create); `403` elsewhere |
| `POST /v1/{prefix}/namespaces/{ns}/tables/{tbl}`       | supported for the default catalog only (commit/update); `403` elsewhere |
| `DELETE /v1/{prefix}/namespaces/{ns}/tables/{tbl}`    | supported for the default catalog only (drop, including `?purgeRequested=true`); `403` elsewhere |
| `POST /v1/{prefix}/tables/rename`                      | supported for the default catalog only (rename); `403` elsewhere |
| `POST /v1/{prefix}/namespaces/{ns}/register`           | supported for the default catalog only (register); `403` elsewhere |
| `POST /v1/{prefix}/namespaces/{ns}/views`               | supported for the default catalog only (create); `403` elsewhere |
| `POST /v1/{prefix}/namespaces/{ns}/views/{view}`       | supported for the default catalog only (commit/update); `403` elsewhere |
| `DELETE /v1/{prefix}/namespaces/{ns}/views/{view}`     | supported for the default catalog only (drop); `403` elsewhere |
| `POST /v1/{prefix}/views/rename`                        | supported for the default catalog only (rename); `403` elsewhere |
| `POST /v1/{prefix}/namespaces`                          | supported for the default catalog only (create); `403` elsewhere |
| `POST /v1/{prefix}/namespaces/{ns}/properties`          | supported for the default catalog only (update properties); `403` elsewhere |
| `DELETE /v1/{prefix}/namespaces/{ns}`                   | supported for the default catalog only (drop); `403` elsewhere |
| `POST /v1/{prefix}/transactions/commit`                 | supported for the default catalog only (multi-table commit); `403` elsewhere |

`{prefix}` is any catalog listed in `catalogs=`: every configured catalog is
exposed as its own REST prefix, `/v1/<catalog>/...`. `GET /v1/config` supports
warehouse discovery: pass `?warehouse=<catalog>` and the response's
`overrides.prefix` names that catalog, so a client can bind itself to the
right prefix without hardcoding it (see the client examples below). Without
`warehouse`, `/v1/config` advertises `routing.default-catalog`, matching
phase-1 behavior; an unknown `warehouse` value returns HTTP 400
(`BadRequestException`). The response's `endpoints` field lists the nine
read routes above for every catalog (list/load namespace + namespace-exists,
list/load table + table-exists, list/load view + view-exists); the default
catalog's `endpoints` additionally carry all thirteen write routes above
(table, view and namespace DDL, transaction commit), so a modern client can
discover the write/read asymmetry between catalogs instead of learning about
it from a failed request. `GET /v1/{prefix}/config`
answers the same way from the proxy's own handler — `overrides.prefix` names
the catalog from the path segment instead of the `warehouse` query param —
and an unknown prefix there is still a 404.

A refused write answers `403` (`ForbiddenException`) with a message naming
the resolved catalog, for example: `Writes are only supported in the
default catalog 'hdp'; namespace 'apache__default' belongs to catalog
'apache', which is served by the synthetic lock shim and provides no writer
isolation.` This is enforced on the namespace the request resolves to,
not on the URL prefix it arrived under - see [Why writes are default-catalog
only](#iceberg-rest-catalog-frontend) above.

`DELETE .../tables/{tbl}?purgeRequested=true` is served as a real purge, the
way Iceberg's own REST catalog serves it: the proxy drops the table in the
metastore and then deletes the table's data and metadata files itself, walking
the table's manifests to find them. That deletion runs inside the proxy's JVM
under the proxy's own credentials and finishes before the `204` is sent. The
write gate keeps it inside the default catalog: a purge whose namespace resolves
elsewhere is refused with the same `403` as any other write, before any file is
touched.

What a purge and any catalog FileIO operation (`loadTable`, `registerTable`, `UPDATE_TABLE` with
`write.metadata.delete-after-commit.enabled`, `dropTable`, `dropView`, `commitTransaction`) may read,
write, or delete inside that catalog is enforced uniformly by `GuardedFileIO` and
`rest-catalog.purge.mode`:

- Before touching `FileSystem.get(...)`, paths are checked lexically for unsafe syntax (`..`,
  `%2e`, `\0`, `user@host`) and for `(scheme, authority)` compatibility with the catalog's
  `fs.defaultFS` or `rest-catalog.file-io.allowed-prefixes` (for the default catalog, reads also
  accept the configured `fs.defaultFS` of peer catalogs, excluding `file:` when the default catalog
  itself is not on `file:`, while writes and deletes remain restricted to its own FS) — preventing SSRF and local file reads
  (`file:///etc/passwd`) on HDFS-backed catalogs. Configure `rest-catalog.file-io.allowed-prefixes`
  when Iceberg tables live on S3 or secondary HDFS namespaces.
- Under `REFUSE` / `ALLOWLIST`, `rest-catalog.purge.mode` governs not only
  `DELETE .../tables/{tbl}?purgeRequested=true`, but also `DROP VIEW` metadata deletion and
  `UPDATE_TABLE` (`write.metadata.delete-after-commit.enabled`), rejecting symlink escapes and
  allowlist-root deletion; same-request rollback cleanup of newly written metadata after a failed
  commit (such as `409 Conflict`) stays permitted.

| Mode | Behaviour |
| --- | --- |
| `ALLOW` (default) | Deletes whatever the table's metadata and manifests point at within allowed schemes/filesystems (with direct-symlink checks). Unchanged from earlier versions. |
| `ALLOWLIST` | Purges and runtime deletions are allowed strictly as descendants under `rest-catalog.purge.allowed-prefixes`. |
| `REFUSE` | Answers `403` to every purge, `DROP VIEW` with metadata files, and blocks `delete-after-commit`; a table `DELETE` without `purgeRequested` still drops the table and leaves its files. |

A purge the policy does not permit is refused before the table is dropped,
so a refusal leaves both the table and its files intact and the client can retry
without `purgeRequested`.

`ALLOWLIST` enforces the boundary twice. Before the drop, the table's location
and its `metadata.json` are matched against the prefixes; either outside them
answers `403`. During the deletion, every path Iceberg asks to delete — data
files, delete files, manifests, manifest lists, metadata files — is matched
again, and a path outside the prefixes is skipped and logged at WARN instead of
deleted. The second check is the one that matters for untrusted clients: in the
REST protocol the client writes the manifests, so a commit can point a snapshot
at files in another tree, and those paths only become known while walking the
manifests — after the pre-flight check has already passed.

Error responses carry the mapped HTTP status, `type` and a sanitized `message`, never a
server stack trace or raw local-file parse errors (`500` redacts details as `"Internal server error"`).
Internal adapter test routes (`/v1/oauth/tokens`) are rejected with `404`, routing parses
`getRawPath()` (malformed percent-encoding and non-numeric `pageSize` return `400` rather than `500`),
and a failure on the second or subsequent table after a partial commit in
`POST /v1/{prefix}/transactions/commit` returns `500` (`CommitStateUnknownException`) instead of a
misleading `409`. A missing, null, or unparseable request body answers 400 (`BadRequestException`). A `HEAD` response never writes a body, per RFC
9110 — including on an error status — so an exists-check against a missing
namespace, table or view returns a plain 404 with no body, not a 404 with a
JSON payload. The request dispatcher catches `Throwable`, not only
`Exception`: any `Error` that escapes handling (for example a dependency-
version `NoSuchMethodError` surfacing deep inside a write) is mapped to the
usual error response instead of unwinding past the handler and leaving the
client's connection to hang forever with no response at all.

The default catalog's prefix keeps the phase-1 federated view: its own
databases plus every other catalog's databases under their
`<catalog><separator><db>` names (see [HiveServer2](#hiveserver2) above).
Every other prefix is a clean view: only that catalog's own databases, under
their internal names — the federated `<catalog><separator><db>` names never
leak into a non-default prefix. An unknown prefix still returns 404
(`NoSuchCatalogException`).

### SPNEGO setup

SPNEGO is an HTTP RFC requirement: the principal must be `HTTP/<host>@REALM`.
This is a separate principal from `security.server-principal` (which is
usually `hms/<host>@REALM` for the Thrift listener). Both can live in the same
keytab file or in two separate keytabs. The REST listener calls
`UserGroupInformation.loginUserFromKeytabAndReturnUGI` to acquire its own UGI
without overwriting the Thrift one, so they coexist in the same JVM.

### Client examples

PyIceberg:

```python
from pyiceberg.catalog.rest import RestCatalog
catalog = RestCatalog("my-catalog", **{
    "uri": "http://hms-proxy:9183",
})
```

Spark:

```properties
spark.sql.catalog.my_catalog=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.my_catalog.catalog-impl=org.apache.iceberg.rest.RESTCatalog
spark.sql.catalog.my_catalog.uri=http://hms-proxy:9183
```

To target a non-default catalog, pass `warehouse=<catalog>`; the client sends
it to `GET /v1/config` during discovery and binds itself to that catalog's
prefix for every following request:

```python
catalog = RestCatalog("sales-catalog", **{
    "uri": "http://hms-proxy:9183",
    "warehouse": "sales",
})
```

```properties
spark.sql.catalog.sales_catalog.warehouse=sales
```

### Caveats

- Iceberg REST is Iceberg-spec only by design. Non-Iceberg Hive tables
  (parquet/orc/text without `metadata_location`) are filtered out by HiveCatalog
  and stay invisible through REST. Continue to use the Thrift listener for
  native Hive tables.
- `RoutingHiveCatalog` uses reflection on Iceberg's private `HiveCatalog.clients`
  field, pinned to Iceberg `1.9.2`. Bumping the Iceberg version requires
  running `RoutingHiveCatalogTest` to confirm the inject still works.
- A table write opens an HDFS output stream (`metadata.json`) from inside the
  proxy's own JVM - the first code path in the proxy to do so; reads use a
  different, unaffected class path. This requires `hadoop-hdfs` and
  `hadoop-common` to be the same version in the dependency tree. Maven's
  mediation never compared them (they are different artifact IDs), so
  `orc-core` (pulled in transitively by `hive-standalone-metastore`) was
  dragging a stale `hadoop-hdfs:2.2.0` alongside `hadoop-common:2.6.0`
  elsewhere in the tree, and every write failed with `NoSuchMethodError:
  FSOutputSummer.<init>` deep inside `DFSOutputStream`. `pom.xml` now
  excludes that transitive `hadoop-hdfs` and depends on `hadoop-hdfs:2.6.0`
  directly, to match `hadoop-common`. Keep the two aligned if you ever
  override either version.
- A purge reads the table's manifests through Avro. `iceberg-core:1.9.2` is
  compiled against `avro:1.12.0`, while `hadoop-mapreduce-client-core:2.6.5`
  drags `avro:1.7.4` in at the same depth of the tree - Maven picked 1.7.4 by
  declaration order and every purge died with `NoClassDefFoundError:
  org/apache/avro/LogicalTypes`. `pom.xml` pins `avro:1.12.0`; nothing else on
  this classpath calls the Avro API. Avro's snappy, xz and zstd codecs are
  optional dependencies and deliberately stay out of the fat jar: a manifest is
  always written with deflate, which Avro handles with the JDK's own Deflater.
  `write.avro.compression-codec` does not change that - it drives data files and
  delete files, which this proxy never reads, and Iceberg's `ManifestWriter`
  never applies table properties to the manifest appender. A test pins that
  (`dropTableWithPurgeReadsManifestsOfATableAskingForSnappy`), so if a future
  Iceberg starts honouring the property for manifests it fails there rather
  than in production.

## Security

### Without Kerberos

The default mode. No keytab or principals required:

```properties
server.port=9083
security.mode=NONE

catalogs=warehouse
catalog.warehouse.conf.hive.metastore.uris=thrift://hms-backend:9083
routing.default-catalog=warehouse
```

### With Kerberos

Security is configured in two independent parts: the front door (clients → proxy) and the
backend connections (proxy → HMS).

Front door — proxy listens with SASL:

```properties
security.mode=KERBEROS
security.server-principal=hive/_HOST@REALM.COM
security.keytab=/etc/security/keytabs/hms-proxy.keytab

# Optional: principal used when connecting to backends.
# Defaults to server-principal if not set.
security.client-principal=hive/_HOST@REALM.COM

# Optional: dedicated keytab used when connecting to backend metastores.
# Defaults to security.keytab if not set.
security.client-keytab=/etc/security/keytabs/hms-proxy-client.keytab
```

`security.server-principal` and `security.keytab` are required when `security.mode=KERBEROS`.
The keytab must exist and be readable — the proxy will fail to start otherwise.
`_HOST` is replaced with the proxy machine's canonical hostname before Kerberos login. If your DNS
canonical name differs from the keytab/KDC principal name, use the explicit FQDN instead.

When Kerberos is enabled on the front door, delegation-token methods
(`get_delegation_token`, `renew_delegation_token`, `cancel_delegation_token`)
are served locally by the proxy's own token manager instead of being forwarded
to backend metastores. Following native Hive Metastore semantics, token issuance
(`get_delegation_token`) and renewal (`renew_delegation_token`) require Kerberos `GSSAPI`
authentication (re-issuing or renewing via an existing `DIGEST-MD5` delegation token is refused).
When using the in-memory `MemoryTokenStore`, active token count is capped by
`security.front-door-max-memory-tokens` (default `10000`, `0` disables the limit).

The eight administrative token-store RPCs (`add_token`, `remove_token`, `get_token`,
`get_all_token_identifiers`, `add_master_key`, `update_master_key`, `remove_master_key`,
`get_master_keys`) are disabled for all callers by default. Specific Kerberos principals can be
authorized (requiring `GSSAPI` authentication) via `security.token-store-admin-principals`
(comma-separated; full principals such as `user@REALM` or `service/host@REALM` are recommended).

That also means proxy-user authorization for service principals such as HiveServer2 must be
configured on the proxy front door itself, not only on backend HMS instances. If HiveServer2
connects as `hive/_HOST@REALM.COM` and requests `get_delegation_token("alice", ...)`, the proxy
must see matching `hadoop.proxyuser.hive.*` rules through `core-site.xml` or
`security.front-door-conf.*` overrides.

The proxy reads delegation-token store settings from the usual Hive configuration
resources visible to the proxy process through `HiveConf`, typically `hive-site.xml`.
You can also set them directly in `hms-proxy.properties` via
`security.front-door-conf.<hive-conf-key>=...`, which is often simpler when the
launcher script does not put `hive-site.xml` on the proxy classpath.
If no persistent token store is configured, Hive falls back to
`org.apache.hadoop.hive.metastore.security.MemoryTokenStore`, and then a proxy
restart invalidates existing HiveServer2 delegation tokens.

### Front-door proxy-user rules for delegation-token issuance

`hadoop.proxyuser.<service>.*` is not related to ZooKeeper transport. It is only needed when a
service principal such as HiveServer2 asks the proxy to issue an end-user delegation token via
`get_delegation_token("alice", ...)`.

Example:

```properties
# Allow HiveServer2's Kerberos principal to request end-user delegation tokens from the proxy.
security.front-door-conf.hadoop.proxyuser.hive.hosts=hs2-1.example.com,hs2-2.example.com
security.front-door-conf.hadoop.proxyuser.hive.groups=*
```

### ZooKeeper token storage

Example with `ZooKeeperTokenStore` configured directly in the proxy config:

```properties
security.front-door-conf.hive.cluster.delegation.token.store.class=org.apache.hadoop.hive.metastore.security.ZooKeeperTokenStore
security.front-door-conf.hive.cluster.delegation.token.store.zookeeper.connectString=zk1:2181,zk2:2181,zk3:2181
security.front-door-conf.hive.cluster.delegation.token.store.zookeeper.znode=/hms-proxy-delegation-tokens
# Optional: ACL applied to newly created ZooKeeper nodes for the token store.
# security.front-door-conf.hive.cluster.delegation.token.store.zookeeper.acl=sasl:hive:cdrwa
# Optional: token max lifetime in milliseconds.
# security.front-door-conf.hive.cluster.delegation.token.max-lifetime=604800000
```

When `ZooKeeperTokenStore` is enabled and `security.mode=KERBEROS`, the proxy now also
auto-populates `hive.metastore.kerberos.principal` and `hive.metastore.kerberos.keytab.file`
for the front-door `HiveConf` from `security.server-principal` and `security.keytab`. That lets
Hive's built-in `ZooKeeperTokenStore` client authenticate to ZooKeeper over SASL/Kerberos
without requiring a separate JAAS file in the common case. If you need different credentials for
ZooKeeper, set those `hive.metastore.kerberos.*` keys explicitly through `security.front-door-conf.*`.

In other words, the default ZooKeeper client credentials are:

- principal: `security.server-principal`
- keytab: `security.keytab`

These are the front-door service credentials. They are not taken from
`security.client-principal` or `security.client-keytab`, which are used for outbound backend HMS
connections instead.

At startup the proxy also pre-configures Hive's `HiveZooKeeperClient` JAAS entry for the
front-door token store from those same credentials before starting the local delegation-token
manager. In the usual setup that means you do not need a separate `-Djava.security.auth.login.config`
file for ZooKeeper SASL.

If ZooKeeper must use different credentials from the proxy front door, override them explicitly:

```properties
security.front-door-conf.hive.metastore.kerberos.principal=hive-zk/_HOST@REALM.COM
security.front-door-conf.hive.metastore.kerberos.keytab.file=/etc/security/keytabs/hms-proxy-zk.keytab
```

On startup the proxy logs which `HiveConf` resources it found and which front-door
overrides were applied. If you see `Found configuration file null` from Hive or the
proxy warns that it is using `MemoryTokenStore`, the process did not see a persistent
delegation-token store config. If `get_delegation_token` fails with
`User: hive/... is not allowed to impersonate alice`, the proxy is missing front-door
`hadoop.proxyuser.<service>.hosts/groups` rules for that Kerberos caller.

### ZooKeeper storage for synthetic read locks

The proxy also has a narrow synthetic lock shim for non-default catalogs. It covers
non-ACID `SHARED_READ` `SELECT` locks, eligible non-transactional `NO_TXN` DDL locks
such as `CREATE TABLE` and partition rename/drop flows that Hive still runs through the
txn/lock APIs, and non-transactional write locks (`INSERT`, `UPDATE`, `DELETE`) — the locks
Hive takes for an `INSERT` into a non-ACID table of a non-default catalog. The proxy serves
those locks locally when backend txn ids do not line up across catalogs. This does not turn
the proxy into a distributed ACID coordinator.

Write locks are not restricted by lock type: with Hive's default
`hive.txn.strict.locking.mode=true` an `INSERT` into a non-ACID table takes an `EXCLUSIVE`
lock, `SHARED_WRITE` only when strict locking is off, and `INSERT OVERWRITE` is always
`EXCLUSIVE`. A component that declares `isTransactional=true` (as well as any non-synthetic
`lock` targeting a non-default catalog) is never synthesized and is **not forwarded to the
non-default backend**: follow-up `check_lock`/`heartbeat`/`unlock` calls route to the default
catalog by `lockId`, so forwarding a real lock to another metastore would strand it or let an
unrelated transaction in the default catalog be unlocked on numeric ID collision; instead, the
proxy immediately rejects the request with a `MetaException`. ACID tables cannot exist in a non-default
catalog anyway — the proxy rejects `create_table` with `transactional=true` outside the default
catalog and refuses `allocate_table_write_ids` / `get_valid_write_ids` for non-default catalogs.

**Warning:** the shim grants locks without checking whether they conflict. It answers `ACQUIRED`
immediately and never inspects other live locks, so concurrent `INSERT`, `INSERT OVERWRITE` and
DDL statements against the same table of a non-default catalog are not serialized against each
other, and neither are clients that reach that metastore without passing through the proxy. A
non-default catalog therefore gives no ACID or writer-isolation guarantees; if a workload needs
mutual exclusion, keep it in `routing.default-catalog` or serialize the writers yourself. Catalog
access modes are enforced across every component of the request: `SELECT` + `SHARED_READ` locks
remain allowed on a `READ_ONLY` catalog, whereas write, `EXCLUSIVE`/`SHARED_WRITE`, or DDL locks
for a `READ_ONLY` catalog or a database outside `catalog.<name>.write-db-whitelist` are rejected
with a `MetaException`.

Eligibility is decided over every `LockComponent` of the request, not only the first one. A
`lock` call is acquired, routed, and acknowledged as a single unit and yields one lock id, so it
cannot be forwarded to more than one backend. A query that reads across catalogs - or merely
across two databases of one catalog - nevertheless arrives as exactly that: one request whose
components resolve to different namespaces. The proxy splits it. Components of one catalog are
routed to that catalog's metastore, each rewritten to its own backend database, and components of
the other catalogs are dropped from the request that reaches the backend.

The default catalog is chosen as the routing target whenever it is present, because it owns the
TxnHandler and its locks are the real ones. Dropping the rest costs nothing that was ever held:
a non-default catalog is served by the shim described above, which records a lock and reports it
as acquired without ever testing for a conflict. What a dropped component loses is an entry in
that ledger, not a guarantee. Access-mode enforcement does not travel with the routing decision -
a write into a `READ_ONLY` catalog is still refused whether or not its component survived the
split. Each split is logged and counted by `hms_proxy_lock_request_split_total`.

Hive's `INSERT ... VALUES` placeholder (`_dummy_database`/`_dummy_table`, the
`SemanticAnalyzer.DUMMY_DATABASE` constant) is the one exception: it exists in no metastore and
belongs to no catalog, so its components neither select a catalog, nor count as a second
namespace, nor get rewritten into a real backend database. A request made only of placeholder
components goes to the default catalog that owns the TxnHandler.
Hive's `_dummy_database._dummy_table` pseudo source is the one exception: `INSERT ... VALUES`
and FROM-less queries lock it next to the real target table, so such a request always names two
databases. That pseudo table exists in no metastore and there is nothing to lock on it, so the
proxy skips it when it decides both the namespace and the shim eligibility of a lock request. A
request that names only the pseudo source still follows the default-catalog pin.

`synthetic-read-lock.store.mode` must be set explicitly — there is no default. Use `IN_MEMORY`
for single-instance deployments (non-default catalog synthetic locks are lost on proxy restart or
load-balancer failover, and the proxy logs a `WARN` on startup to surface that), or `ZOOKEEPER`
for HA / load-balanced deployments so `check_lock`, `unlock`, `heartbeat`, `commit_txn`, and
`abort_txn` can continue through a different proxy instance after the first one dies.

`mode=IN_MEMORY` together with any configured `synthetic-read-lock.store.zookeeper.*` property is a
startup error: the ZooKeeper settings would be ignored and locks would silently stay in memory. The
opposite direction is preserved — ZooKeeper properties without an explicit `mode` select
`ZOOKEEPER`.

Example:

```properties
synthetic-read-lock.store.mode=ZOOKEEPER
# synthetic-read-lock.max-active-locks=50000
synthetic-read-lock.store.zookeeper.connect-string=zk1:2181,zk2:2181,zk3:2181
synthetic-read-lock.store.zookeeper.znode=/hms-proxy-synthetic-read-locks
# synthetic-read-lock.store.zookeeper.connection-timeout-ms=15000
# synthetic-read-lock.store.zookeeper.session-timeout-ms=60000
# synthetic-read-lock.store.zookeeper.base-sleep-ms=1000
# synthetic-read-lock.store.zookeeper.max-retries=3
```

`synthetic-read-lock.max-active-locks` (default `50000`, `0` disables the cap) limits the number of concurrently active synthetic locks to protect proxy memory and the ZooKeeper znode tree. Failures when releasing synthetic locks in the `finally` cleanup after a committed `commit_txn`/`abort_txn` are logged at `WARN` and never overwrite the backend transaction outcome.

When `security.mode=KERBEROS`, the synthetic read-lock store uses the same
`security.server-principal` and `security.keytab` credentials for ZooKeeper SASL/Kerberos
as the front door by default, similar to the delegation-token store setup above.

The store keeps two subtrees under the configured znode:

```
/hms-proxy-synthetic-read-locks/locks/lock-<sequence>   serialized lock state, keyed by lock id
/hms-proxy-synthetic-read-locks/txns/<txnId>/<lockId>   empty pointer node, keyed by transaction
```

`check_lock`, `unlock`, and `heartbeat` only carry a lock id, so lock state has to stay keyed by
lock id; the `txns` subtree is the secondary index that lets `commit_txn` and `abort_txn` release a
transaction's locks with a single `getChildren` instead of scanning every live lock. A commit for a
transaction that never took a synthetic lock costs one `getChildren` that returns `NoNode`.

Expired locks are collected by a background sweep every 30s (never on a client request thread), and
that sweep also removes index entries whose lock node is gone and empty per-transaction parents.
Locks are always written before their index entry, so a half-finished create can never hide a lock
from `commit_txn`.

Rolling upgrade: locks written by a proxy older than this layout have no index entry, so a newer
instance will not release them on `commit_txn`/`abort_txn` — they expire through the sweep within
`metastore.txn.timeout` instead. Synthetic locks do not block anything on the backend, so the only
cost is a znode that lives slightly longer. No manual migration or downtime is required, and mixed
old/new instances can run against the same znode.

The lock timeout is derived from `metastore.txn.timeout` of the default catalog and accepts Hive's
canonical suffixed form (`600s`, `10m`); a bare number is still read as seconds. An unparsable value
falls back to 300s and is logged as a `WARN` at startup.

### Kerberos impersonation

If you want backend HMS calls to execute as the authenticated front-door Kerberos user instead of
the proxy service principal, enable:

```properties
security.impersonation-enabled=true
```

When enabled, the proxy derives the caller identity from the inbound Kerberos/SASL session and
keeps a separate cached backend HMS client per user and per catalog, issuing `set_ugi()` once when
that cached client is opened. This avoids leaking one user's identity into another user's requests
while also avoiding a full backend reconnect on every RPC.

You can also override this per backend:

```properties
# Global default for catalogs that do not specify their own setting.
security.impersonation-enabled=false

catalog.catalog1.impersonation-enabled=true
catalog.catalog2.impersonation-enabled=false
```

This lets you enable caller impersonation only for selected backends while leaving the others on
the proxy service principal. The global key acts purely as that default: at runtime impersonation
is driven by the per-catalog flag, which inherits the global value when it is not set explicitly.

When caller impersonation is active in Kerberos mode, the proxy establishes outbound connections
to the backend HMS using its client Kerberos principal (`security.client-principal` with keytab) and
manages per-user backend session pools (`ImpersonationClient`). On secure backends with Kerberos/SASL
enabled, the Hive Metastore uses `TUGIAssumingProcessor` (which ignores `set_ugi()`); in this mode,
the proxy automatically requests a backend delegation token (`get_delegation_token`) on behalf of the
caller and establishes impersonated sessions using SASL DIGEST-MD5. The metastore executes operations
under `createProxyUser(caller, loginUser).doAs(...)`, so HDFS file operations (such as `wh.mkdirs`
during table creation) run under the end user instead of `hive:hadoop`. On unsecure backends or in fallback
mode, `set_ugi(user, groups)` is sent upon session initialization (`TUGIBasedProcessor`).

Matching native Hive Metastore behavior:

- Under `security.mode=KERBEROS`, `set_ugi(user, groups)` **does not switch** the connection UGI
  and **does not accept** client-supplied groups (the effective caller always comes from SASL
  `GSSAPI` or delegation-token `DIGEST-MD5`, and groups are resolved server-side). Service
  principal bypass is verified against both the short name and the Kerberos realm.
- Under `security.mode=NONE` (`SIMPLE`), `set_ugi(user, groups)` retains `TUGIBasedProcessor`
  semantics and binds the declared identity to the client transport.

If internal HiveServer2 traffic works as user `hive`, but your personal Kerberos user fails even
with admin SQL privileges, that usually means backend impersonation is working as designed:

- service traffic from `hive` is allowed to continue on the proxy service principal
- real end users are sent to the backend through `set_ugi()` and therefore need backend Hadoop
  proxy-user permission for `security.client-principal`
- SQL admin rights in Hive do not replace Hadoop proxy-user authorization

In that case either allow proxy-user impersonation on the backend HMS for the proxy outbound
principal, or disable impersonation for that specific backend with
`catalog.<name>.impersonation-enabled=false`.

Backend connections — you can set shared defaults for all backend thrift clients via
`backend.conf.*`, then override per catalog via `catalog.<name>.conf.*`:

```properties
backend.conf.hive.metastore.client.socket.timeout=45s
backend.conf.hive.metastore.execute.setugi=true
backend.conf.hive.metastore.uris=thrift://shared-hms.internal:9083
```

Per-catalog values win over shared backend defaults:

```properties
catalog.catalog1.conf.hive.metastore.uris=thrift://hms-a.internal:9083
catalog.catalog1.conf.hive.metastore.sasl.enabled=true
catalog.catalog1.conf.hive.metastore.kerberos.principal=hive/_HOST@REALM.COM
```

Per catalog you can also restrict write traffic:

```properties
catalog.catalog1.access-mode=READ_ONLY
catalog.catalog2.access-mode=READ_WRITE_DB_WHITELIST
catalog.catalog2.write-db-whitelist=sales,analytics
```

Per catalog you can also define a latency budget for the latency-aware routing layer:

```properties
catalog.catalog1.latency-budget-ms=1500
catalog.catalog2.latency-budget-ms=5000
```

And you can independently restrict which metadata is visible from each backend:

```properties
catalog.catalog1.expose-mode=DENY_BY_DEFAULT
catalog.catalog1.expose-db-patterns=sales
catalog.catalog1.expose-table-patterns.sales=orders_.*,events
```

Supported modes:

- `READ_WRITE`: default behavior
- `READ_ONLY`: only read RPCs are allowed for that catalog
- `READ_WRITE_DB_WHITELIST`: writes are allowed only when the resolved backend database is listed in
  `catalog.<name>.write-db-whitelist` (matched case-insensitively)

`access-mode` and `write-db-whitelist` must be configured together. A whitelist under any other
access mode, or `READ_WRITE_DB_WHITELIST` without a whitelist, is a startup error rather than a
catalog that silently allows every write.

Exposure modes:

- `ALLOW_ALL`: default metadata exposure behavior for `catalog.<name>.expose-mode`
- `DENY_BY_DEFAULT`: metadata is hidden unless matched by `catalog.<name>.expose-db-patterns` or
  `catalog.<name>.expose-table-patterns.<dbRegex>`

This means you can add arbitrary HiveConf keys used by `HiveMetaStoreClient` startup, not only
the metastore URI and Kerberos settings.

Latency-aware routing — optional backend-state polling, adaptive timeouts, circuit breaking,
safe hedged fanout reads, and degraded omission are configured with `routing.*` properties:

```properties
routing.backend-state-polling.enabled=true
routing.backend-state-polling.interval-ms=10000
routing.backend-state-polling.probe-timeout-ms=5000
routing.backend-state-polling.max-parallelism=8
routing.adaptive-timeout.enabled=true
routing.adaptive-timeout.initial-ms=5000
routing.adaptive-timeout.min-ms=1000
routing.adaptive-timeout.max-ms=60000
routing.adaptive-timeout.multiplier=4.0
routing.adaptive-timeout.alpha=0.2
routing.adaptive-timeout.reconnect-cooldown-ms=30000
routing.circuit-breaker.enabled=true
routing.circuit-breaker.failure-threshold=3
routing.circuit-breaker.open-state-ms=30000
# Per-catalog override (inherits routing.circuit-breaker.enabled when omitted):
# catalog.hdp.circuit-breaker.enabled=false
routing.hedged-read.enabled=true
routing.hedged-read.max-parallelism=8
routing.database-list-cache.ttl-ms=5000
routing.database-list-cache.max-entries=1000
routing.database-list-cache.shared-across-users=true
routing.database-metadata-cache.ttl-ms=5000
routing.database-metadata-cache.max-entries=1000
routing.database-metadata-cache.shared-across-users=true
routing.database-cache.background-refresh.enabled=true
routing.database-cache.background-refresh.interval-ms=60000
routing.database-cache.background-refresh.activity-window-ms=3600000
routing.refresh-privileges.synthetic-success=true
routing.config-value-cache.ttl-ms=3600000
routing.config-value-cache.max-entries=1000
routing.cache.table-metadata.ttl-ms=60000
routing.cache.table-metadata.max-entries=10000
routing.cache.partition-metadata.ttl-ms=60000
routing.cache.partition-metadata.max-entries=10000
routing.cache.serve-stale-on-error=true
routing.cache.stale-grace-period-ms=300000
# Distributed ZooKeeper cache invalidation across proxy replicas:
routing.cache.distributed-invalidation.mode=ZOOKEEPER
routing.cache.distributed-invalidation.connect-string=zookeeper.internal:2181
routing.cache.distributed-invalidation.session-timeout-ms=60000
routing.cache.distributed-invalidation.connection-timeout-ms=15000
routing.cache.distributed-invalidation.base-path=/hms-proxy-cache-invalidation
routing.cache.distributed-invalidation.event-retention-ms=300000
routing.cache.distributed-invalidation.purge-interval-ms=60000
routing.degraded-routing-policy=SAFE_FANOUT_READS
```

The adaptive timeout starts from `routing.adaptive-timeout.initial-ms`, then follows backend
latency EWMA within the configured min/max bounds. Each timeout change reconnects the shared
backend client and evicts cached impersonation clients (Kerberos re-login), so the proxy
applies hysteresis (`max(2s, 25 % of the current value)`) and a cooldown
(`routing.adaptive-timeout.reconnect-cooldown-ms`, default 30 s) before reconnecting again. The
counters `hms_proxy_adaptive_timeout_reconnect_total` and
`hms_proxy_adaptive_timeout_reconnect_skipped_total{reason="hysteresis"|"cooldown"}` expose how
often reconnects fire vs. are suppressed. A reconnect that cannot quiesce the shared pool in time
rolls the client socket timeout back to the value the live sessions use and still starts the
cooldown, so an overloaded backend is not re-quiesced on every following request. Transport
failures and latency-budget breaches
count toward the circuit breaker. Once a backend crosses `routing.circuit-breaker.failure-threshold`,
the proxy fails fast for that backend until the open window expires, then lets one half-open retry
decide whether to close or reopen the circuit. When `routing.hedged-read.enabled=false` (the default), safe fanout executes sequentially on the caller thread without a worker pool; when `true`, it uses a bounded worker queue with abort-on-overflow back-pressure governed by `routing.degraded-routing-policy`.

### Table and partition metadata caching and distributed DDL invalidation (ZooKeeper)

To reduce cross-cluster (WAN) round trips to the backend, `hms-proxy` supports in-memory caching of table and partition metadata:

| Parameter | Default | What it does |
| --- | --- | --- |
| `routing.cache.table-metadata.ttl-ms` (or `ttl-seconds`) | `0` — disabled | Caches `Table` objects for `get_table` |
| `routing.cache.table-metadata.max-entries` | `10000` | Maximum entries in the LRU table cache |
| `routing.cache.partition-metadata.ttl-ms` (or `ttl-seconds`) | `0` — disabled | Caches partition metadata and partition name lists (`get_partition*`, `get_part_specs*`) |
| `routing.cache.partition-metadata.max-entries` | `10000` | Maximum entries in the LRU partition cache |
| `routing.cache.serve-stale-on-error` | `false` | When `true`, serves stale cached entries during transient backend outages or network timeouts for up to `routing.cache.stale-grace-period-ms` |
| `routing.cache.stale-grace-period-ms` | 5 minutes | Grace period for `serve-stale-on-error` |

Concurrent lookups for the same table or partition query are coalesced into a single backend RPC (SingleFlight).

#### Multi-replica DDL invalidation via ZooKeeper

When running multiple `hms-proxy` replicas behind a load balancer in an HA topology, in-memory caches on each node are isolated. When a mutating DDL operation (`ALTER TABLE`, `DROP TABLE`, `TRUNCATE TABLE`, `DROP DATABASE`) is processed by one replica, other replicas might serve stale metadata until their TTL expires.

`hms-proxy` propagates DDL invalidation across replicas via ZooKeeper:

```properties
routing.cache.distributed-invalidation.mode=ZOOKEEPER
routing.cache.distributed-invalidation.connect-string=zookeeper.internal:2181
routing.cache.distributed-invalidation.session-timeout-ms=60000
routing.cache.distributed-invalidation.connection-timeout-ms=15000
routing.cache.distributed-invalidation.base-path=/hms-proxy-cache-invalidation
routing.cache.distributed-invalidation.event-retention-ms=300000
routing.cache.distributed-invalidation.purge-interval-ms=60000
# routing.cache.distributed-invalidation.instance-id=proxy-node-1
```

- Publish/subscribe: The replica executing a DDL mutation invalidates its local cache and publishes a compact binary invalidation event to `/hms-proxy-cache-invalidation`. All other replicas watching the znode via Apache Curator `PathChildrenCache` receive the notification and invalidate cached entries for the affected table, partition, or database.
- Echo suppression: Events include the publishing node's `instance-id`, so the originating replica ignores its own echoed events.
- Behavior on split-brain / ZooKeeper outage: If the ZooKeeper connection enters `LOST`, `SUSPENDED`, or `RECONNECTED`, the proxy defensively flushes all local metadata caches to avoid serving divergent metadata.
- Event retention sweep: A background cleaner periodically purges event znodes older than `event-retention-ms` (default 5 minutes).
- Shared ZooKeeper connection string fallback: If a subsystem-specific `connect-string` is omitted (`routing.cache.distributed-invalidation.zookeeper.connect-string`, `synthetic-read-lock.store.zookeeper.connect-string`, or `security.front-door-conf.hive.cluster.delegation.token.store.zookeeper.connectString`), it automatically falls back to the cluster-wide `zookeeper.connect-string` or any configured ZooKeeper subsystem connect string.
- Prometheus metrics:
  - `hms_proxy_cache_invalidation_events_published_total{type="table|database|catalog|all"}`
  - `hms_proxy_cache_invalidation_events_received_total{type="table|database|catalog|all"}`
  - `hms_proxy_cache_invalidation_errors_total{operation="publish|publish_queue_full|receive|cleanup|connection_lost|connection_suspended"}`

### Apache Ranger authorization and global shared metadata cache

When multiple users query the metastore (for example via HiveServer2, Trino, or Spark), caching metadata separately per user leads to redundant metastore RPCs, increased latency, and high cache memory footprint.

`hms-proxy` includes an embedded Apache Ranger authorization plugin (`ranger-plugins-common` 2.5.0) that can evaluate policies locally inside the proxy. The metadata cache can therefore be shared across all users:

- `routing.database-list-cache.shared-across-users=true`
- `routing.database-metadata-cache.shared-across-users=true`

With `shared-across-users=true`, cache keys omit user/group identities, allowing `SHOW DATABASES`, `SHOW TABLES`, and `get_database`/`get_table*` calls across all users to hit a single cache populated once from backend metastores. Before returning metadata to the caller, the proxy's embedded Ranger authorizer filters databases, tables, and views according to each caller's Ranger permissions. If authorization is not configured (`NoOpMetadataAuthorizer`), all metadata is returned without an authorization check.

```properties
# Enable embedded Ranger policy evaluation
ranger.enabled=true
ranger.policy.rest.url=http://ranger-admin.internal:6080
ranger.service-name=hms_proxy_hive
ranger.service-type=hive
ranger.app-id=hms-proxy
# Optional local policy cache and polling interval
# ranger.policy.cache.dir=/var/cache/hms-proxy/ranger
# ranger.policy.poll-interval-ms=30000
# ranger.policy.connection-timeout-ms=5000
# ranger.policy.read-timeout-ms=10000
# ranger.ssl.truststore.file=/etc/security/truststore.jks
# ranger.ssl.truststore.password=changeit
# ranger.config-dir=/etc/ranger/hms-proxy
# ranger.audit.enabled=false
# Whether to poll roles from Ranger Admin (disable for Ranger 1.x / HDP 3.1.0 where /service/roles/download/ endpoint does not exist):
# ranger.roles.enabled=true
# Whether to mask unauthorized tables/databases as "not found" (default: false - throw explicit MetaException: Access denied):
# ranger.mask-unauthorized-as-not-found=false

# Global shared metadata caches:
routing.database-list-cache.ttl-ms=10000
routing.database-list-cache.shared-across-users=true
routing.database-metadata-cache.ttl-ms=10000
routing.database-metadata-cache.shared-across-users=true
# Proactive background refresh for active database cache entries:
routing.database-cache.background-refresh.enabled=true
routing.database-cache.background-refresh.interval-ms=60000
routing.database-cache.background-refresh.activity-window-ms=3600000

# Per-catalog Ranger overrides (e.g. separate Ranger service or Admin per catalog):
catalog.catalog1.ranger.enabled=true
catalog.catalog1.ranger.service-name=c1_hive_service
# catalog.catalog1.ranger.mask-unauthorized-as-not-found=false
catalog.catalog2.ranger.enabled=true
catalog.catalog2.ranger.service-name=c2_hive_service
```

#### How schemas and tables are evaluated in Ranger

1. Namespace translation and resource matching:
   The proxy translates federated namespaces to backend-native names before evaluating Ranger policies:
   - For a request to `apache__marketing.campaigns` (catalog `apache`, backend database `marketing`), the Ranger resource is evaluated as:
     - `database` = `marketing`
     - `table` = `campaigns`
   - For a request to `sales.orders` in the default catalog, the Ranger resource is evaluated as:
     - `database` = `sales`
     - `table` = `orders`
   Policies in Apache Ranger Admin should always be defined against native backend database names without proxy catalog prefixes.

2. Global and per-catalog Ranger configuration:
   - Global Ranger (`ranger.*`): All catalogs share a single Ranger service instance (e.g., `hive`). A policy defined on `database=sales` applies to database `sales` across any catalog governed by that global service.
   - Per-catalog Ranger (`catalog.<name>.ranger.*`): Each catalog initializes an independent `RangerBasePlugin` pointing to its own Ranger service (e.g., `onprem_hive`, `cloud_hive`) or distinct Ranger Admin URL. Policies are strictly isolated per catalog: database `sales` in catalog `catalog1` and database `sales` in catalog `catalog2` are evaluated against their respective, independent Ranger policy sets.

3. Filtering lifecycle:
   - `SHOW DATABASES` (`get_all_databases`, `get_databases`): Lists of databases are retrieved from the shared cache and passed through `filterDatabases(catalogName, databases, caller)`. Ranger evaluates `select`, `read`, or `use` access. Authorized databases are formatted with client-visible catalog prefixes and returned.
   - `SHOW TABLES` (`get_all_tables`, `get_tables`, `get_tables_ext`, `get_tables_req`): Table lists are fetched from the shared cache and filtered per caller via `filterTables(catalogName, backendDbName, tables, caller)`. If a database is inaccessible to the caller in Ranger or hidden by federation exposure rules, table listing methods return an empty list rather than an error: Thrift IDL does not declare `NoSuchObjectException` for table listing RPCs, so the error would reach the client as `TApplicationException: Internal error processing get_all_tables`. Native Hive Metastore behaves the same way.
   - `get_database`, `get_table`, `get_table_req`: Access is checked via `isDatabaseAllowed` / `isTableAllowed`. Unauthorized access behavior is governed by `ranger.mask-unauthorized-as-not-found`: by default (`false`), an explicit `MetaException` prefixed with `Access denied: ...` is thrown; when set to `true`, `NoSuchObjectException` is thrown to mask unauthorized objects as non-existent.

4. Active Directory / LDAP group resolution and policy matching:
   - Server-side group resolution: For Kerberos authentication (`remoteUser`) and `set_ugi(user, [])` calls with empty groups, the proxy automatically resolves user group memberships directly through Hadoop `Groups.getUserToGroupsMappingService().getGroups(userName)` (with single-flight deduplication per user so `IOException` outages are preserved and directory errors do not poison the cache with empty lists). Group mapping configurations (`hadoop.security.group.mapping`, e.g. `org.apache.hadoop.security.LdapGroupsMapping`) and cache TTLs (`hadoop.security.groups.cache.secs`) are passed via `security.front-door-conf.*`.
   - Case and Distinguished Name (DN) normalization: The Apache Ranger policy engine is case-sensitive and typically expects group names in lowercase (`sales`, `domain users`), whereas Active Directory and LDAP directories often return mixed-case names (`Sales`, `Domain Users`) or full Distinguished Names (`CN=Sales,OU=Groups,DC=example,DC=com`). The embedded Ranger plugin in `hms-proxy` automatically extracts CN group names and adds lowercase variations to the authorization request, so Ranger rules do not need to be duplicated for different cases.
   - On-disk group cache (`security.group-disk-cache.*`): to avoid waiting on synchronous round-trips to Active Directory / LDAP domain controllers at startup and to survive directory outages, the proxy supports a persistent on-disk user group cache in JSON format (`security.group-disk-cache.enabled=true`, `path`, `entry-ttl-seconds`, `stale-ttl-seconds`, `persist-interval-seconds`, `persist-on-shutdown`). On cold boot, the cache is preloaded from disk, periodically flushed atomically in the background and on graceful shutdown, and serves cached groups in a serve-stale fallback mode if AD/LDAP is temporarily unreachable:

     ```properties
     security.group-disk-cache.enabled=true
     security.group-disk-cache.path=/var/cache/hms-proxy/user-groups.json
     security.group-disk-cache.entry-ttl-seconds=300
     security.group-disk-cache.stale-ttl-seconds=86400
     security.group-disk-cache.persist-interval-seconds=60
     security.group-disk-cache.persist-on-shutdown=true
     security.group-disk-cache.max-entries=50000
     ```

     `entry-ttl-seconds` (default `300`, 5 minutes) controls how long cached groups are considered fresh without re-querying AD/LDAP; `stale-ttl-seconds` (default `86400`, 24 hours) bounds how long entries past `entry-ttl-seconds` are retained on disk and in memory for serve-stale fallback during directory outages (entries between `entry-ttl-seconds` and `stale-ttl-seconds` are loaded at startup as stale fallback and refreshed on the first request). To force an immediate group cache refresh without restarting, call `POST /admin/groups/invalidate?user=<name>` (or `POST /admin/groups/invalidate` for all users) on the management HTTP port (protected by `management.allowed-client-ips`), which clears `GroupDiskCache` (and persists the removal) and refreshes Hadoop `Groups`. An empty group list returned by the directory service without throwing an exception (for example, during a partial AD/LDAP failure) is not persisted into the disk cache and does not overwrite previously cached groups — non-empty stale groups are served instead, and if none exist the next request queries the directory again. The user count is what bounds the cache: `max-entries` (default `50000`). A full cache evicts the user whose groups were refreshed longest ago, and startup loads the newest entries from disk. Under `SIMPLE` authentication a client names itself through `set_ugi`, so without the cap the cache (and its file) would grow with any stream of made-up names.

5. `ConcurrentModificationException` protection and fail-closed enforcement in Apache Ranger:
   - Background policy refreshing in Ranger SDK 2.5.0 (`PolicyRefresher` thread) can contend with client worker threads evaluating access permissions. In `hms-proxy`, access checks are protected via `evaluateAccessWithRetry`: on `ConcurrentModificationException`, it performs a short backoff (5 ms and 10 ms) and up to 2 retries (3 total attempts). If contention persists, any other Ranger SDK exception occurs, the caller's `ImpersonationContext` is missing, or the authorizer is already closed, evaluation enforces strict **fail-closed** (`denied`) semantics and logs an error. Direct Ranger denials on database/table access checks are also logged at `WARN` level with the RPC method, catalog, object, resolved user, group count and preview, `authMechanism`, and `remoteAddress`. Bypass is limited strictly to service principals matching the configured Kerberos realm.
   - Ranger and `ExposurePolicy` checks are consistently enforced across alternative read RPCs as well: statistics (`get_table_statistics_req`, `get_partitions_statistics_req`, `get_aggr_stats_for`), constraints (`get_primary_keys`, `get_foreign_keys` validating both referenced tables, `get_unique_constraints`, `get_not_null_constraints`, `get_default_constraints`, `get_check_constraints`, `get_all_table_constraints`), write-id and ACID/MV reads (`get_valid_write_ids`, `get_max_allocated_table_write_id`, `get_materialization_invalidation_info`, `getAllMaterializedViewObjectsForRewriting`), as well as `get_partitions_by_expr`, `get_partition_values`, and `isPartitionMarkedForEvent`.

6. Compatibility with older Ranger 1.x / HDP 3.1.0 deployments (`ranger.roles.enabled`):
   - Older Ranger releases lack the `/service/roles/download/` REST endpoint, generating persistent HTTP 404 error logs. Setting `ranger.roles.enabled=false` (or per-catalog `catalog.<name>.ranger.roles.enabled=false`) disables roles polling via `NoOpRolesRangerAdminClient`.

7. Masking of unauthorized objects (`ranger.mask-unauthorized-as-not-found`):
   - By default (`ranger.mask-unauthorized-as-not-found=false`), unauthorized database or table access in Ranger causes the proxy to throw a `MetaException` with an explicit `Access denied: Table '<db>.<table>' is not accessible in proxy catalog '<catalog>'` (or `Database '<db>' is not accessible...`). HiveServer2 and Beeline show callers this access denial instead of `Table not found` / `Database not found` compiler errors for tables that exist.
   - When set to `true` (or per-catalog `catalog.<name>.ranger.mask-unauthorized-as-not-found=true`), the proxy throws `NoSuchObjectException`, adhering to a zero-information-disclosure security model by hiding the existence of unauthorized metadata objects.

8. Engine system placeholders and Spark SQL file data sources (`global_temp`, path-based tables, and Hive `_dummy_database`):
   - The Apache Spark SQL in-memory system database `global_temp` and the Hive `_dummy_database` placeholder do not belong to any physical metastore backend.
   - Spark SQL file data sources (path-based tables): When executing direct queries against file storage paths (e.g. `SELECT ... FROM csv.hdfs://...`, `SELECT ... FROM csv."hdfs://..."`, or `parquet.`/path/to/data``), Spark SQL and table format catalogs (such as Apache Iceberg `HiveTableOperations`) probe the metastore for database or table existence via `get_database("csv")`, `get_table(format, path)`, `get_table_req`, or `get_table_objects_by_name` before falling back to direct file reading. The proxy recognizes storage paths and URI schemes (`hdfs://`, `s3a://`, `file://`, slashes `/`), outer quotes (`"`, `'`, ``` ` ```), format dot-prefixes (`csv."hdfs://..."`), as well as standard file formats (`csv`, `parquet`, `orc`, `json`, `avro`, `text`, `binaryfile`, `delta`, `iceberg`) and immediately returns `NoSuchObjectException` (or empty lists for batch lookups) without sending backend RPCs or querying Ranger authorizers. Without this, under `mask-unauthorized-as-not-found=false` the client would get a false-positive `MetaException: Access denied`, and Spark/Iceberg would fail with `RuntimeException: Failed to get table info from metastore` instead of falling back to file-based Data Sources.
   - The proxy intercepts requests targeting them early in the routing pipeline before evaluating Ranger permissions: `get_database`, `get_table`, `get_table_req`, and `get_table_objects_by_name` RPCs immediately return `NoSuchObjectException` / empty lists without hitting backend metastores or querying authorization policies. Without this, under `mask-unauthorized-as-not-found=false` the client would get a false-positive `MetaException: Access denied`, including during Spark SQL application startup on YARN (`ApplicationMaster`) and in Hive `INSERT ... VALUES`.


Iceberg pointer guard — a HiveServer2 `INSERT` into an Iceberg table opens with an
`alter_table_with_environment_context` carrying the `Table` the query snapshotted at compile time,
and a metastore applies those parameters wholesale, so every Iceberg key the record holds and the
request omits is erased - `metadata_location` first of all. The proxy is the only place the Hive
and Iceberg write paths meet, so it merges such an alter over the record the metastore currently
holds instead of forwarding it as sent; an honest Iceberg commit, recognised by a
`previous_metadata_location` equal to the current pointer, is passed through untouched. On Hive 4
backends the repaired alter also carries `expected_parameter_key`/`expected_parameter_value`, which
makes the metastore apply it only while the pointer is still the one that was read.

```properties
routing.iceberg-pointer-guard.enabled=true
routing.iceberg-pointer-guard.table-cache-ttl-ms=30000
routing.iceberg-pointer-guard.table-cache-max-entries=10000
routing.iceberg-pointer-guard.lock-enabled=true
routing.iceberg-pointer-guard.lock-acquire-timeout-ms=10000
```

Reading the record and writing the alter are two calls, so a repair holds the table lock Iceberg
itself takes (EXCLUSIVE, table level - the request shape of
`org.apache.iceberg.hive.MetastoreLock`) across the unmetered re-read, the merge and the backend's
`alter_table` / `alter_table_req` (including isolated child-classloader requests on HDP and Hive 4). If the locked re-read fails, the alter is rejected with `MetaException` (and the lock is released) rather than proceeding against a potentially stale snapshot. The lock is requested only when a repair is needed: an honest Iceberg commit
sends its `alter_table` from inside that very lock, so asking for it before deciding would wait on
the caller of the call being served. A lock that is not granted within `lock-acquire-timeout-ms`
never refuses the write - the alter goes through repaired but unprotected, counted as
`repair_lock_timeout` - because failing an ordinary Hive write whenever the metastore's lock table
hiccups is worse than the race being closed. `0` means one attempt and no waiting. Non-default
catalogs are never locked: their writers are served by the synthetic lock shim, which grants locks
without checking conflicts, so nothing contends for the object the lock would hold.

Whether a table is an Iceberg table is decided from the metastore's record, not from the request -
the shape HiveServer2 sends carries no Iceberg key at all - which costs one `get_table` per
`alter_table`. `table-cache-ttl-ms` bounds that: a name the metastore answered is not an Iceberg
table is remembered for that long, so ordinary Hive tables (where the `alter_table` volume is) pay
one read and then nothing. Iceberg tables are never cached, because their current pointer has to be
read fresh; `0` disables the cache entirely. A table that becomes an Iceberg table outside the
proxy is unprotected for at most one TTL - a `create_table` or an `alter_table` that carries a
pointer drops the remembered answer immediately. `hms_proxy_iceberg_pointer_guard_events_total`
exposes both the repairs and the reads the cache saved.

When `hive.metastore.sasl.enabled=true` (or `metastore.thrift.sasl.enabled=true` for Hive 3/4) is set for any catalog, the proxy opens outbound HMS
connections using `security.client-principal` and `security.client-keytab`. If those are omitted,
it falls back to `security.server-principal` and `security.keytab`.

Front and backend security are independent: you can run the front door without Kerberos and
## Mixed configuration example: Hortonworks front + hdp backend + apache backend + Kerberos

```properties
server.name=hms-proxy
server.bind-host=0.0.0.0
server.port=9083

routing.default-catalog=hdp
routing.catalog-db-separator=__

compatibility.frontend-profile=HORTONWORKS_3_1_0_3_1_5_6150_1
compatibility.frontend-standalone-metastore-jar=/opt/hms-proxy/hive-metastore/hive-standalone-metastore-3.1.0.3.1.5.6150-1.jar
compatibility.backend-standalone-metastore-jar=/opt/hms-proxy/hive-metastore/hive-standalone-metastore-3.1.0.3.1.5.6150-1.jar

security.mode=KERBEROS
security.server-principal=hive/_HOST@EXAMPLE.COM
security.keytab=/etc/security/keytabs/hms-proxy.keytab
security.client-principal=hive/_HOST@EXAMPLE.COM
security.client-keytab=/etc/security/keytabs/hms-proxy-client.keytab
security.impersonation-enabled=true

catalogs=hdp,apache
routing.backend-state-polling.enabled=true
routing.adaptive-timeout.enabled=true
routing.circuit-breaker.enabled=true
routing.hedged-read.enabled=true
routing.degraded-routing-policy=SAFE_FANOUT_READS

catalog.hdp.runtime-profile=HORTONWORKS_3_1_0_3_1_5_6150_1
catalog.hdp.backend-standalone-metastore-jar=/opt/hms-proxy/hive-metastore/hive-standalone-metastore-3.1.0.3.1.5.6150-1.jar
catalog.hdp.impersonation-enabled=true
catalog.hdp.conf.hive.metastore.uris=thrift://hdp-hms.example.com:9083
catalog.hdp.conf.hive.metastore.sasl.enabled=true
catalog.hdp.conf.hive.metastore.kerberos.principal=hive/_HOST@EXAMPLE.COM
catalog.hdp.latency-budget-ms=1500

catalog.apache.runtime-profile=APACHE_3_1_3
catalog.apache.impersonation-enabled=true
catalog.apache.conf.hive.metastore.uris=thrift://apache-hms.example.com:9083
catalog.apache.conf.hive.metastore.sasl.enabled=true
catalog.apache.conf.hive.metastore.kerberos.principal=hive/_HOST@EXAMPLE.COM
catalog.apache.latency-budget-ms=5000
```

## Manual HMS smoke client

For the scenarios in [SMOKE.en.md](SMOKE.en.md), the repo now includes a runnable direct HMS API smoke
client:

- `io.github.mmalykhin.hmsproxy.tools.HmsMetastoreSmokeCli txn`
- `io.github.mmalykhin.hmsproxy.tools.HmsMetastoreSmokeCli lock`
- `io.github.mmalykhin.hmsproxy.tools.HmsMetastoreSmokeCli notification`

When a `txn` or `lock` run fails after `open_txns`, the client issues a best-effort `abort_txn`
before propagating the error, `--close-txn none` included: a failed smoke run must not leave a
transaction holding back the `ValidTxnList` watermark until the heartbeat timeout expires.

The current smoke coverage is summarized in the [SMOKE.en.md](SMOKE.en.md) test matrix by:

- client version
- front-door profile
- backend profile
- auth mode
- method families
- expected result

Build the jar first:

```bash
mvn -DskipTests package
```

For Java 17+ with Kerberos and Hadoop 2.x libraries, use the same JVM flags as the proxy:

```bash
java \
  --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED \
  --add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED \
  -cp target/hms-proxy-$(mvn -q -DforceStdout help:evaluate -Dexpression=project.version)-fat.jar \
  io.github.mmalykhin.hmsproxy.tools.HmsMetastoreSmokeCli txn \
  --uri thrift://proxy-host:9083 \
  --auth kerberos \
  --server-principal hive/proxy-host.example.com@REALM.COM \
  --client-principal alice@REALM.COM \
  --keytab /etc/security/keytabs/alice.keytab \
  --krb5-conf /etc/krb5.conf \
  --db hdp__default \
  --table smoke_txn_tbl
```

That mode performs:

- `open_txns`
- `allocate_table_write_ids`
- `lock`
- `check_lock`
- `get_valid_write_ids`
- `commit_txn`

The `lock` mode is for direct lock lifecycle smoke, especially the synthetic shim on
non-default catalogs. It opens one txn, acquires the requested lock, runs `check_lock`,
optionally sends `heartbeat`, optionally calls `unlock`, and then aborts or commits the txn.

Example `CREATE TABLE`-style DB lock on a non-default catalog:

```bash
java \
  --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED \
  --add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED \
  -cp target/hms-proxy-$(mvn -q -DforceStdout help:evaluate -Dexpression=project.version)-fat.jar \
  io.github.mmalykhin.hmsproxy.tools.HmsMetastoreSmokeCli lock \
  --uri thrift://proxy-host:9083 \
  --db apache__default \
  --lock-type SHARED_READ \
  --lock-level DB \
  --operation-type NO_TXN \
  --transactional false
```

Example partition rename/drop style lock on a non-default catalog:

```bash
java \
  --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED \
  --add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED \
  -cp target/hms-proxy-$(mvn -q -DforceStdout help:evaluate -Dexpression=project.version)-fat.jar \
  io.github.mmalykhin.hmsproxy.tools.HmsMetastoreSmokeCli lock \
  --uri thrift://proxy-host:9083 \
  --db apache__default \
  --table smoke_managed_tbl \
  --partition p=2026-04-01 \
  --lock-type EXCLUSIVE \
  --lock-level PARTITION \
  --operation-type NO_TXN \
  --transactional false
```

The `notification` mode is for Hortonworks-only `add_write_notification_log`, so it also needs
the HDP standalone metastore jar:

```bash
java \
  --add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED \
  --add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED \
  -cp target/hms-proxy-$(mvn -q -DforceStdout help:evaluate -Dexpression=project.version)-fat.jar \
  io.github.mmalykhin.hmsproxy.tools.HmsMetastoreSmokeCli notification \
  --uri thrift://proxy-host:9083 \
  --auth kerberos \
  --server-principal hive/proxy-host.example.com@REALM.COM \
  --client-principal alice@REALM.COM \
  --keytab /etc/security/keytabs/alice.keytab \
  --krb5-conf /etc/krb5.conf \
  --db hdp__default \
  --table smoke_txn_tbl \
  --txn-id 1001 \
  --write-id 2001 \
  --files-added hdfs:///warehouse/tablespace/managed/hive/smoke_txn_tbl/delta_1001_1001_0000/bucket_00000 \
  --hdp-standalone-metastore-jar /opt/hms-proxy/hive-metastore/hive-standalone-metastore-3.1.0.3.1.0.0-78.jar
```

Useful notes:

- `--server-principal` must be the proxy front-door principal, not the backend HMS principal
- `--client-principal` and `--keytab` are the Kerberos credentials used by this smoke client
- extra HiveConf overrides can be passed via repeated `--conf key=value`
- `lock` is the quickest way to reproduce non-default catalog `NO_TXN` shim cases such as
  `CREATE TABLE` and partition rename/drop without going through Beeline
- `notification` should succeed for a Hortonworks-routed catalog and fail with
  `requires a Hortonworks backend runtime` for an Apache-routed catalog

### Automated real-installation smoke

For repeated checks on a real proxy installation, use separate runners for `simple` and `kerberos`
front doors:

- [`scripts/run-real-installation-smoke-simple.sh`](scripts/run-real-installation-smoke-simple.sh)
- [`scripts/run-real-installation-smoke-kerberos.sh`](scripts/run-real-installation-smoke-kerberos.sh)

They wrap the same smoke client and run a fail-fast scenario of:

- optional Beeline / HiveServer2 SQL smoke from [SMOKE.en.md](SMOKE.en.md)
- direct txn/ACID smoke
- non-default catalog DB lock smoke
- optional partition lock smoke
- optional Hortonworks notification smoke

Start from the matching example config:

```bash
cp scripts/hms-real-installation-smoke.simple.env.example scripts/hms-real-installation-smoke.simple.env
cp scripts/hms-real-installation-smoke.kerberos.env.example scripts/hms-real-installation-smoke.kerberos.env
```

Then edit the relevant `HMS_SMOKE_*` values and run:

```bash
scripts/run-real-installation-smoke-simple.sh --scenario all
scripts/run-real-installation-smoke-kerberos.sh --scenario all
```

Or run a narrower slice:

```bash
scripts/run-real-installation-smoke-simple.sh --scenario sql
scripts/run-real-installation-smoke-simple.sh --scenario locks
scripts/run-real-installation-smoke-kerberos.sh --scenario notification
```

Notes:

- by default the runner picks the newest `target/hms-proxy-*-fat.jar`
- you can override the jar path with `HMS_SMOKE_FAT_JAR`
- if `HMS_SMOKE_BEELINE_JDBC_URL` is configured, `all` also runs the Beeline / HiveServer2 SQL smoke from `SMOKE.en.md`
- SQL smoke uses `HMS_SMOKE_HDP_READ_TABLE` / `HMS_SMOKE_APACHE_READ_TABLE`, validates view rewrite and permanent UDFs by default, and can optionally run transactional SQL and materialized-view checks
- set `HMS_SMOKE_SQL_RUN_VIEW_REWRITE=false` if the proxy is intentionally started without `federation.view-text-rewrite.mode=REWRITE`; set `HMS_SMOKE_SQL_RUN_UDF=false` or override `HMS_SMOKE_SQL_UDF_CLASS` together with `HMS_SMOKE_SQL_UDF_EXPECTED_RESULT` when the HS2 classpath differs
- if `HMS_SMOKE_TXN_SECONDARY_DB` and `HMS_SMOKE_TXN_SECONDARY_TABLE` are set, the runner executes a second direct txn smoke target
- if `HMS_SMOKE_NOTIFICATION_*` is not configured, the notification step is skipped in `all`
- if `HMS_SMOKE_NOTIFICATION_NEGATIVE_DB` and `HMS_SMOKE_NOTIFICATION_NEGATIVE_TABLE` are set, the runner also executes the negative Apache-backend notification check from `SMOKE.en.md`
- the simple runner auto-loads `scripts/hms-real-installation-smoke.simple.env` when it exists
- the Kerberos runner auto-loads `scripts/hms-real-installation-smoke.kerberos.env` when it exists
