# Changelog

All notable changes to this project will be documented in this file.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project uses [CalVer](https://calver.org/) `vYY.M.PATCH` without a leading zero in the month (starting with the `v26.11.0` series; historical releases `v1.0.0` … `v1.3.0` adhered to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)).

For a Russian version, see [CHANGELOG.md](CHANGELOG.md).

## [Unreleased]

### Added / Improved

- **Ranger authorization decision, policy ID, target object, and error details in structured audit and denial logs (`AuthorizationDecision`, `RangerMetadataAuthorizer`, `RequestObservation`, `RoutingSupport`, `RoutingMetaStoreProxy`)**:
  - Enriched `hms_proxy_audit` JSON records (`hms-proxy-audit.log`) with `accessResult` (`allowed` / `denied` / `bypass`), `rangerPolicyId` (matching Ranger policy ID, including explicit deny policies, or `null` on default deny / fail-closed error / bypass), `database`, `table`, and `error` (compact `<ExceptionClass>: <message>` on failure), making authorization outcomes distinguishable from backend/client errors without joining two log files.
  - Added `requestId` and `policyId` (`none` on default deny) to the Ranger denial `WARN` log (`RoutingSupport.logRangerAccessDenied` in `hms-proxy.log`).

### Fixed

- **Fixed stale AD/LDAP group memberships lingering in the on-disk group cache (`GroupDiskCache`, `GroupDiskCacheConfig`, `UserGroupResolver`, `ManagementHttpServer`)**:
  - Lowered the default `security.group-disk-cache.entry-ttl-seconds` from `86400` (24 hours) to `300` (5 minutes, matching `hadoop.security.groups.cache.secs`) so newly granted access groups are picked up within minutes instead of waiting up to 24 hours.
  - Added `security.group-disk-cache.stale-ttl-seconds` (default `86400`, 24 hours) to separate freshness TTL (`entry-ttl-seconds`) from serve-stale fallback retention on disk and in memory across outages and restarts; logs a startup `WARN` when `entry-ttl-seconds` is `0` or `> 3600`.
  - Added management endpoint `POST /admin/groups/invalidate` (optional `?user=<name>`, protected by `management.allowed-client-ips`) that clears `GroupDiskCache` (persisting the removal immediately) and refreshes Hadoop `Groups` end-to-end.
- **Safe no-op for `flushCache()` from non-admins and `DIGEST-MD5` clients under Kerberos (`CompatibilityHandler`, `PrincipalUtil`, `FrontDoorSecurity`)**:
  - `CompatibilityHandler.handleFlushCache` no longer throws `MetaException` for regular users and delegation-token clients (`authMechanism=DIGEST-MD5`) when `security.mode=KERBEROS` (in Hive Thrift IDL `void flushCache()` declares no exceptions, so throwing caused `TApplicationException: Internal error processing flushCache` on clients): unauthorized calls are now safely ignored as a no-op without invalidating proxy caches or calling the backend.
  - Extracted `PrincipalUtil.matchesConfiguredPrincipal` so `CompatibilityHandler` and `FrontDoorSecurity` share the same `security.token-store-admin-principals` matching logic (supporting both full principals and same-realm short names).
- **Hardened ZooKeeper delegation-token store and ZooKeeper clients against network/SASL wedges (`ResilientZooKeeperTokenStore`, `FrontDoorSecurity`, `ZooKeeperSyntheticReadLockStore`, `ZooKeeperCacheInvalidator`)**:
  - `FrontDoorSecurity` now substitutes Hive's `ZooKeeperTokenStore` with `ResilientZooKeeperTokenStore`: on `NoAuth` / `AuthFailed` / `SessionExpired` / `IllegalStateException`, it closes and recreates the `CuratorFramework` client (with a 5 s cooldown) and refreshes Kerberos JAAS/TGT instead of remaining wedged in `STARTED` until restart.
  - Added a short fail-fast window (5 s) on ZooKeeper connectivity loss (`SUSPENDED`/`LOST`/`ConnectionLoss`), cleared immediately on `CONNECTED`/`RECONNECTED`, so `TokenStoreDelegationTokenSecretManager` no longer pins `TThreadPoolServer` worker threads for minutes inside Curator retry loops.
  - Added `WARN` logging of the root cause in `FrontDoorSecurity.delegationTokenMetaException`; `ZooKeeperSyntheticReadLockStore` and `ZooKeeperCacheInvalidator` also refresh JAAS / reset their client on `NoAuth`/`AuthFailed`.
- **Prevented empty directory responses from poisoning `GroupDiskCache` (`UserGroupResolver`)**: when AD/LDAP group mapping returns an empty group list without throwing an exception, `UserGroupResolver` no longer overwrites previously cached groups with `[]` for the full `entry-ttl-seconds` window; instead it serves non-empty stale cached groups (or returns `[]` without persisting to disk so subsequent requests retry the directory lookup). Pre-existing empty entries in `GroupDiskCache` are also bypassed and repaired.
- **Improved Ranger `ConcurrentModificationException` retry backoff and denial diagnostics (`RangerMetadataAuthorizer`, `RoutingSupport`)**:
  - Replaced bare `Thread.yield()` in `RangerMetadataAuthorizer.evaluateAccessWithRetry` with a short backoff (`5 ms` / `10 ms`) so background `PolicyRefresher` swaps can finish cleanly.
  - Added `WARN` logging on direct Ranger denials in `RoutingSupport.validateExposedDatabaseAccess` / `validateExposedTableAccess` including RPC method, catalog, database/table, resolved user, group count and preview (up to 20 groups), `authMechanism`, and `remoteAddress`.

## [v26.12.0] - 2026-12-01

### Added / Improved

- **Upgraded Hadoop client dependencies from 2.6 to 3.1.3 (`pom.xml`)**:
  - Converged all runtime `org.apache.hadoop:hadoop-*` artifacts (`hadoop-common`, `hadoop-auth`, `hadoop-annotations`, `hadoop-hdfs-client`, `hadoop-mapreduce-client-core`, and transitive `hadoop-yarn-*`) to **`3.1.3`**, matching `hive-standalone-metastore:3.1.3` and Apache 3.1 / HDP 3.1 clusters; replaced server-side `hadoop-hdfs:2.6.0` with `hadoop-hdfs-client:3.1.3`.
  - Eliminated legacy Hadoop 2.6 bugs on Java 17 (including `HADOOP-10786`) and legacy transitive dependencies (`mortbay.jetty:6.1.26`, `commons-httpclient:3.1`); pinned `guava:27.0-jre`, `jackson-annotations:2.18.3`, `commons-configuration2:2.8.0`, and `zookeeper:3.4.8` (avoiding ZOOKEEPER-3188 in `3.4.13` on JDK 17) in `<dependencyManagement>` while preserving `avro:1.12.0`, `reload4j`, and excluding `xerces`/`log4j`.
- **Per-catalog circuit breaker override (`catalog.<name>.circuit-breaker.enabled`)**: added an optional per-catalog toggle (inherits the global `routing.circuit-breaker.enabled` when omitted), allowing operators to protect remote WAN catalogs while keeping the local default catalog exempt from `circuit_open` rejections.
- **Full metric coverage and refreshed Grafana dashboard layout (`monitoring/grafana/hms-proxy-dashboard.json`)**:
  - Added panels for all remaining `PrometheusMetrics` series: `hms_proxy_up`, `hms_proxy_backend_last_success_timestamp_seconds`, `hms_proxy_backend_circuit_state`, `hms_proxy_catalog_fallback_total`, `hms_proxy_lock_request_split_total`, `hms_proxy_backend_delegation_token_cancels_total`, `hms_proxy_iceberg_pointer_guard_events_total`, `hms_proxy_cache_invalidation_events_published_total`, `hms_proxy_cache_invalidation_events_received_total`, `hms_proxy_cache_invalidation_errors_total`, `hms_proxy_jvm_memory_pool_committed_bytes`, `hms_proxy_jvm_memory_pool_max_bytes`, and `hms_proxy_jvm_buffer_pool_count` (100% coverage of `hms_proxy_*` metrics).
  - Updated `Heap Memory Usage` and `Non-Heap Memory Usage` to aggregate `sum by (instance)`, kept the top **Liveness & Circuit Breakers** row expanded with all remaining detail rows collapsed by default, and targeted `schemaVersion: 38` for Grafana 9.4+ / 11.x compatibility.

### Fixed

- **Forced Kerberos TGT renewal when `checkTGTAndReloginFromKeytab()` is a no-op (HADOOP-10786 workaround on Java 17)**: added `security/KerberosTicketRefresh` to inspect the local `KerberosTicket` (TGT) inside the login `Subject` against the 80% refresh threshold and expiry. In `OutboundKerberosUgiCache`, `IsolatedMetastoreClient`, and `KeytabUgiProvider`, if `UserGroupInformation.checkTGTAndReloginFromKeytab()` silently leaves the TGT expiring or expired (in Hadoop 2.6.0 `isKeytab` stays `false` on modern JDKs because `Krb5LoginModule` stores `KeyTab` rather than `KerberosKey`), the cached UGI is evicted and replaced with a fresh keytab login. Previously, once the 10-hour TGT expired, all new outbound Kerberos connections and health probes failed with `Failed to find any Kerberos tgt` until the proxy was restarted.
- **Single-attempt retries for backend health probes (`CatalogBackend.probeConnectivity`)**: the probe `HiveConf` copy used by background state polling and `/readyz` now forces `connect.retries=1`, `failure.retries=0`, and `client.connect.retry.delay=1s` (for both `hive.metastore.*` and `metastore.*` key prefixes). Previously, high catalog-level retry counts (for example, `24 × 5s = 120s`) were inherited by probes, pinning the probe thread across multiple poll intervals and triggering repeated `TimeoutException("previous probe still running")` failures that tripped the circuit breaker.
- **Startup failure logging in `HmsProxyApplication.main`**: unhandled `Exception` and `Error` failures during configuration loading and proxy startup (as well as modular-JDK Kerberos hints) are now logged via `LOG.error(...)` to the main log before rethrowing, instead of only being written to `stderr`.

## [v26.11.1] - 2026-11-29

### Added / Improved

- **Metadata caching for `*_req` table/partition reads and `CatalogRouter` sync on background refresh (`routing`)**:
  - Connected `GetTableReqHandler` to `TableMetadataCache` for non-ACID requests without `validWriteIdList` on non-Hive-4 backends (supporting `serve-stale-on-error` and DDL invalidation).
  - Connected `GetPartitionReqHandler`, `GetPartitionsReqHandler`, `GetPartitionsByNamesReqHandler`, and `GetPartitionsByFilterReqHandler` to `PartitionMetadataCache` using deterministic query signatures (`RoutingSupport.encodeQuerySignature`, extracted from `RoutingHandler`), including `validWriteIdList`, `get_col_stats`, `processorCapabilities`, `withAuth`, and `userName`/`groupNames`.
  - Extended `PartitionMetadataCache.deepCopy` via `ThriftReflectionCache.deepCopy` to support defensive copying of Thrift objects from isolated classloaders (Hortonworks / Hive 4).
  - Updated `GetAllDatabasesHandler` so background `DatabaseCacheRefresher` ticks (`effectiveImpersonation == null`) automatically refresh `CatalogRouter` routing tables for the default catalog and `merge-with-default` catalogs (filtering hidden databases via `filterExposedDatabases`).
  - Added `get_table_meta` fallback in `GetTablesExtHandler` (with access filtering and `ExtendedTableInfo` construction in the request classloader) for non-Hortonworks backends (such as `APACHE_3_1_3`), and switched `GetMaxAllocatedTableWriteIdHandler` from write to read namespace resolution to support `READ_ONLY` catalogs.
  - Excluded `ThriftFailureClassifier.isUnsupportedMethod` from backend failure metrics and admission gate failure accounting in `BackendCallDispatcher.performBackendCall`.
  - Added a cluster-wide `zookeeper.connect-string` setting (`ConfigParsing.resolveZooKeeperConnectString`) that populates `SyntheticReadLockStoreConfigParser`, `LatencyRoutingConfigParser` (distributed cache invalidation), and `SecurityConfigParser` (`hive.cluster.delegation.token.store.zookeeper.connectString` in `frontDoorConf`) when subsystem-specific keys are omitted.

### Fixed

- **Merge-with-default catalog priority and isolation in `CatalogRouter` and `GetAllDatabasesHandler`**:
  - Replaced the flat `dynamicMergedDatabases` map with per-catalog database sets (`mergedCatalogDatabases`), resolving unprefixed databases strictly in declared `catalogs=` priority order. Previously, `get_all_databases` / `get_databases` (`SHOW DATABASES`) overwrote shared database names from higher-priority merged catalogs with the last catalog in the list.
  - Hardened `GetAllDatabasesHandler.updateMergedRoutingTable` against degraded fanout: when the default catalog or a higher-priority merged catalog is missing from `fanoutResults`, lower-priority merged catalogs are not updated, and databases hidden by `expose-db-patterns` / `expose-mode` are filtered out before updating the router.
  - Updated `CatalogRouter.probeDatabaseCatalog` so a transient `UNKNOWN` response from the default catalog or a higher-priority merged catalog prevents caching a lower-priority catalog into the persistent routing table.

### Changed (Architectural Refactoring — Wave 4)

- **Package dependency cycle removal & architectural enforcement**:
  - Moved `ImpersonationContext` from `backend` to `security` to break the `security ↔ backend` package cycle.
  - Moved `KerberosHealthProbe` from `observability` to `security` to break the `observability ↔ security` package cycle.
  - Removed `frontend.FrontendProcessorFactory` dependency from `MetastoreThriftServer`: the constructor now accepts a `TProcessor` injected at assembly time (`HmsProxyApplication`, `AdditionalFrontendThriftServers`), breaking the `security ↔ frontend` package cycle.
  - Added `PackageDependencyAcyclicityTest` to enforce zero strongly connected components across core packages (`util`, `thriftbridge`, `config`, `observability`, `security`, `compatibility`, `backend`, `frontend`) and forbid `security → backend`, `security → frontend`, and `observability → security` edges.
- **Backend session pool unification (`backend`)**:
  - Extracted shared session borrow/validation/retry/accounting logic for `BackendRuntime` and `CatalogBackend.ImpersonationClient` into package-private `SessionPoolExecutor`.
  - Fixed an impersonation concurrency permit and `impersonationActiveSessions` counter leak in `CatalogBackend.ImpersonationClient` when `probe()` throws an `Error` on a borrowed session (covered by `ImpersonationClientPoolTest.borrowValidatedPropagatesErrorAndReleasesImpersonationPermit`).
- **Request-object (`*_req`) routing handler unification (`routing`)**:
  - Extracted common `catName`/`dbName`/`tblName` extraction, namespace translation, database access checks, and unsupported-method fallback handling into `RequestObjectRouting`, migrating all 14 `*_req` handlers (`GetPartitionReqHandler`, `GetPartitionsReqHandler`, `GetPartitionsByFilterReqHandler`, `GetPartitionsByNamesReqHandler`, `GetTableReqHandler`, `GetTablesReqHandler`, `TableStatisticsReqHandler`, `GetMaxAllocatedTableWriteIdHandler`, `AddPartitionsReqHandler`, `AlterPartitionsReqHandler`, `TruncateTableReqHandler`, `DeleteColumnStatisticsReqHandler`, `AddWriteNotificationLogHandler`, `CreateTableReqHandler`).
  - Added `catName` translation support to `GetPartitionsByNamesReqHandler` and `ThriftReflectionCache.deepCopy` protection in `GetMaxAllocatedTableWriteIdHandler`.

### Fixed & Changed (Mutation Policy, Routing, View SQL, Backend Pools, and Iceberg REST — Wave 3B)

- **Fail-closed RPC classification and name canonicalization (`config/operation`)**:
  - `HmsMethodNameHeuristics.deriveMutation` is now fail-closed: unknown methods default to mutating (`true`) instead of read-only.
  - Added `HmsMethodNames.canonicalize` (`camelCase` → `snake_case`) lookup in `HmsOperationPolicy` (`describe`, `replayableAfterLostReply`), explicitly annotated introspection/FB303 RPCs (`getName`, `getVersion`, `aliveSince`, `getStatus`, `get_catalogs`, `get_catalog`, `get_config_value`, `partition_name_*`), `isPartitionMarkedForEvent`, Hive 4 read `fetch_partition_names_req`, role/privilege queries, and reads (`validate_resource_plan`, `find_columns_with_stats`, `find_package`, `translate_table_dryrun`) as `.nonMutating()`, and marked `flushCache` as `.mutating()`.
- **Routing safety, ReDoS prevention, and `catName`/`*_req` handling (`routing`, `federation`)**:
  - Replaced recursive prefix stripping in `NamespaceTranslator` and `CatalogRouter` with iterative bounds (`32`), and replaced `java.util.regex.Pattern` in `CatalogRouter` with a linear-time ReDoS-safe Hive pattern matcher (`*`, `|`).
  - `FederationLayer.findNamespaceInArgs` validates catalog consistency across all extracted names from `NamespaceTranslator.extractDbNames`.
  - Made `catalog.<name>.write-db-whitelist` matching case-insensitive via `CatalogConfig.isWriteDbWhitelisted` (`CatalogAccessModeGuard`, `RefreshPrivilegesHandler`).
  - Updated `*_req` and batch handlers (`AddWriteNotificationLogBatchHandler`, `AddWriteNotificationLogHandler`, `DeleteColumnStatisticsReqHandler`, `TruncateTableReqHandler`, `AddPartitionsReqHandler`, `AlterPartitionsReqHandler`, `RenamePartitionHandler`, `SetAggrStatsForHandler`, `CreateTableReqHandler`, `AlterTableHandler`) to route via `resolveRequestNamespace(catName, dbName)` (`catName`/`cat_name`/`catalog`) without mutating caller requests; `add_write_notification_log_in_batch` validates every `requestList` entry (while preserving Hive 4's required `catalog` field) and `create_table_req` validates `fk.pktable_db`/`fk.catName` prior to table internalization.
  - Removed the overly broad `message.contains("/")` check in `SparkPlaceholderNamespace` that masked real partition `NoSuchObjectException`s containing `/`, keeping `://` and file-path patterns.
- **View SQL and CTE scanning (`federation`)**:
  - `ViewDefinitionCompatibility` bounds `numParts <= 16` when reading Spark view properties and backtick-quotes external DB names with non-identifier characters.
  - `SqlReferenceScanner.findCteNames` now uses an iterative scan supporting `WITH RECURSIVE`, `AS MATERIALIZED`, `AS NOT MATERIALIZED`, and nested `WITH` clauses.
- **Backend pools, outbound Kerberos UGI cache, and isolated runtime (`backend`, `thriftbridge`, `frontend`, `security`)**:
  - Added shared `OutboundKerberosUgiCache` with `checkTGTAndReloginFromKeytab()` and keytab re-login fallback (`BackendInvocationSession`, `restcatalog`); added `ClassValue`-backed child-loader UGI caching in `IsolatedMetastoreClient`.
  - In `BackendRuntime` and `CatalogBackend`, a read timeout on `probe()` discards only the probed session without draining the remaining idle pool, `Error` on `probe()` is rethrown after discarding the session/permit, and `BackendRuntime.close()` transitions through a `draining` state so new external borrows/sessions fail immediately while queued `cancel_delegation_token` tasks finish via the pool.
  - Excluded `"connect timed out"` / `"connection timed out"` from `ThriftFailureClassifier.isReadTimeout`; separated `List` vs `Map` element conversion in `IsolatedInvocationBridge`; changed `ThriftMethodCache.MethodKey` to key on parameter type names (`String[]`) rather than `Class<?>[]`; implemented child-first `getResource`/`getResources` in `MetastoreApiClassLoader`; wired 8 missing RPC delegations in `HortonworksFrontendBridge`; cached `ExtensionMethods` in `RoutingMetaStoreProxy`; propagated per-listener `FrontendProfile` through `ClientRequestContext` (including `Snapshot` for fanout) and ensured `clearThreadLocalMetaConf()` runs in `finally`.
- **Iceberg REST (`restcatalog`)**:
  - `RestCatalogServer` serves HTTP `HEAD` responses with `Content-Length` and no response body; `IcebergHttpHandler` calls `clearThreadLocalMetaConf()` in `finally`.
  - Added `PrivilegedRunner` across `GuardedFileIO`, `RoutingHiveCatalog`, `IcebergRestService`, and `IcebergRestServices` to execute FileIO calls via `UserGroupInformation.doAs` (backed by `OutboundKerberosUgiCache`) when `security.mode=KERBEROS`.

### Fixed & Changed (Stability, Security, Lifecycle, and Metrics — Wave 3A)

- **`RangerMetadataAuthorizer` and `GroupDiskCache` hardening**:
  - `RangerMetadataAuthorizer` now loads XML files from `ranger.config-dir` **before** applying properties from `hms-proxy.properties`, and only falls back to `"http://localhost:6080"` when neither XML nor properties specify a policy REST URL.
  - Wired `ranger.audit.enabled`: when `true`, configures `RangerDefaultAuditHandler` and emits a single audit record for the final decision of the fallback chain (`select` → `read` → `use`/`show`) instead of spamming intermediate `DENY` events.
  - Updated DN group `CN=` extraction to RFC 4514 (`extractFirstCn`, supporting escaped commas `\,` and multi-valued RDNs `+`), added rollback cleanup when N-th catalog plugin init fails, and made `close()` idempotent under a `ReentrantReadWriteLock`.
  - `GroupDiskCache` replaces `dirty` with monotonic `mutationGeneration`/`persistedGeneration` counters (preventing lost dirty marks during concurrent `put()`), sets POSIX permissions `0700`/`0600` on newly created cache directories and files, deletes orphaned `.tmp` files in `finally`, and skips disk cache files exceeding `64 MiB` or mismatched `payload.version()`.
- **DNS-free IP/CIDR matching and startup/reload lifecycle**:
  - Replaced `InetAddress.getByName` in `ClientAddressMatcher` with a strict numeric IPv4/IPv6 literal parser (zero DNS lookups) supporting IPv4-mapped IPv6 CIDRs such as `::ffff:10.0.0.0/104` without affecting regular IPv6 CIDRs like `::/64`.
  - `ConfigReloadManager` rolls back applied listeners and keeps the previous `ProxyConfig` if any listener throws, reacts to decreased `mtime` (`!fileTime.equals(...)`) and newly appearing config files, and restores the previous `SIGHUP` handler on `close()`.
  - `HmsProxyApplication` and `RoutingPipelineFactory` enforce nested LIFO shutdown ordering (closing `managementServer` and `configReloadManager` before `handler` and `router`) and roll back already-created resources on partial pipeline assembly failure.
- **Configuration validation, log redaction, and Prometheus metrics**:
  - `PropertyReader` and `AdaptiveTimeoutConfig` reject `NaN`/`Infinity`; `LatencyRoutingConfigParser` enforces `min-ms <= initial-ms <= max-ms` for adaptive timeouts and validates `routing.refresh-privileges.mode` (`BACKEND`, `PASSTHROUGH`, `SYNTHETIC_SUCCESS`).
  - `ProxyConfigLogger` additionally masks keys containing `passwd`, `pwd`, `passphrase`, `access.key`/`access_key`/`accesskey` and inline URI credentials (`scheme://user:pass@host`); `DebugLogUtil` redacts (`<redacted>`) arguments and results of delegation-token and master-key RPCs in `DEBUG` logs.
  - Registered the 3 `hms_proxy_cache_invalidation_*` metrics in `PrometheusMetrics.exposedMetrics` and sampled `sample.count()` once per histogram series (`Math.max(cumulativeCount, count)`) to preserve `bucket{le="+Inf"} == _count`.
- **ZooKeeper invalidation bus, rate limiting, and `CompatibilityHandler`**:
  - `ZooKeeperCacheInvalidator` normalizes root `znode="/"` to `"/events"`, flushes local caches on `ConnectionState.RECONNECTED`, propagates invalidations to `CatalogRouter` and `IcebergTablePointerGuard`, cleans up resources if constructor init fails, and publishes events asynchronously via a bounded (`1024`) single-thread executor.
  - Added `rate-limit.max-buckets` (default `50000`, `0` disables) capping `RequestRateLimiter.TokenBucketGroup` via expired-entry pruning followed by oldest-seen eviction.
  - `CompatibilityHandler` no longer caches synthetic fallback DB UUIDs permanently when the backend fails during `get_metastore_db_uuid`, and restricts `flushCache()` under `security.mode=KERBEROS` to same-realm service principals and `GSSAPI` admins in `security.token-store-admin-principals`.

### Changed (Thrift/SASL DoS Guards, Management HTTP, Iceberg REST Hardening, and Dependency Cleanup)

- **Thrift/SASL DoS limits and `SIMPLE`-mode `remoteAddress` (`H2`)**:
  - Added `server.thrift.max-string-length-bytes` (default `64 MiB`, `0` disables), `server.thrift.max-container-length` (default `1,000,000`, `0` disables), `server.sasl-handshake-timeout-ms` (default `10,000` ms, `0` reuses `client-socket-timeout-ms`), and `server.sasl-max-frame-bytes` (default `1 MiB`, `0` keeps libthrift `100 MiB`) in `ClientSocketConfig` / `ServerConfigParser` (inherited and overridable per `additional-frontends.*`).
  - `MetastoreThriftServer` enforces string/container caps in `TBinaryProtocol.Factory`; `FrontDoorServerSocket.TrackedSocket` applies a short pre-auth timeout and validates 5-byte SASL negotiation headers before `TSaslTransport.receiveSaslMessage()` allocates frame buffers, restoring normal timeouts right after handshake completion.
  - `FrontDoorSecurity.wrapWithClientRequestContext` now extracts `remoteAddress` from the underlying `TSocket` in `SIMPLE` mode.
- **Hardened `ManagementHttpServer`, `SingleFlightCache`, and JDK `HttpServer`**:
  - Changed the default `management.bind-host` from `server.bind-host` to `127.0.0.1`; added `management.allowed-client-ips` (IP/CIDR allowlist returning `403 Forbidden`) and `management.readyz.include-details` (default `false`, redacting Kerberos principals, detailed Kerberos errors, and backend `lastError` strings in `/readyz`).
  - Restricted `/healthz`, `/readyz`, and `/metrics` to `GET` and `HEAD` (`405 Method Not Allowed` with `Allow: GET, HEAD` otherwise); replaced the unbounded executor queue with `ArrayBlockingQueue(32)` + rejection on saturation; added non-blocking `SingleFlightCache.tryGet` so cold-start `/readyz` scrapes fail fast with `503 initializing` instead of blocking management workers; updated `backendKerberosStatus()` to recognize `metastore.thrift.sasl.enabled`.
  - Added `HttpServerTimeouts.installDefaultsIfUnset()` setting `sun.net.httpserver.maxReqTime=30`, `maxRspTime=300`, `jdk.httpserver.maxConnections=256`, `sun.net.httpserver.maxIdleConnections=64`, and `nodelay=true` prior to creating HTTP servers (when unset via `-D`).
- **Iceberg REST Catalog hardening (`C4` part 3, `C5`, `H2`, API resilience)**:
  - **Fail-closed SPNEGO (`C5`) and bind conflict validation**: startup fails if `rest-catalog.enabled=true` and `security.mode=KERBEROS` without `rest-catalog.kerberos.principal`/`keytab`; bind conflicts are checked against `server`, `management`, and `additional-frontends`. `SpnegoAuthenticator` invokes `checkTGTAndReloginFromKeytab()` before `doAs`.
  - **HTTP DoS protection (`H2`)**: removed `CallerRunsPolicy` in `RestCatalogServer` in favor of a bounded `ArrayBlockingQueue(max(64, maxWorkerThreads * 4))` rejecting with `RejectedExecutionException` instead of blocking the NIO `Dispatcher`; bounded `GET`/`HEAD`/`DELETE` request-body draining in `IcebergHttpHandler` via `BoundedInputStream` (`413 Payload Too Large`).
  - **Unified `GuardedFileIO` in `RoutingHiveCatalog` (`C4` part 3)**: injects `GuardedFileIO` into `HiveCatalog.fileIO` via reflection with pre-FS lexical URI/scheme/authority checks in `RestFileIoPathGuard` against `fs.defaultFS`, read-only default-catalog federation to peer `fs.defaultFS` URIs (excluding `file:` unless default uses `file:`), and `rest-catalog.file-io.allowed-prefixes`, metadata read size limit `rest-catalog.max-metadata-file-bytes` (default `64 MiB`), symlink escape verification (`resolvePath` / `toRealPath`), `rest-catalog.purge.mode` enforcement on `deleteFile` (covering `UPDATE_TABLE` `write.metadata.delete-after-commit.enabled` and `dropView` while allowing same-request rollback cleanup on `409`), and replaced `CopyOnWriteArrayList` in `PrefixGuardedFileIO` with `AtomicInteger` + a bounded 64-entry list enforcing `matchesStrictDescendant`.
  - **Routing, error sanitization, and transaction semantics**: switched `IcebergHttpHandler` to `getRawPath()` with strict percent decoding (`400` on invalid `%` or encoded `/` in prefix), case-insensitive `/v1/config`, `404` blocking of internal `RESTCatalogAdapter` routes (`/v1/oauth/tokens`), `400` on empty/`null` JSON bodies, `RESTRequest.validate()`, and non-numeric `pageSize`, and sanitized `JsonProcessingException` / `500` error messages. `WriteRouteGate` refuses `COMMIT_TRANSACTION` (including empty commits) on non-default services; `RESTCatalogAdapter.commitTransaction` wraps failures after at least one committed table into `500 CommitStateUnknownException` instead of `409 Conflict`.
- **Transitive dependency cleanup (`pom.xml`)**:
  - Excluded unused `org.elasticsearch:*`, `org.elasticsearch.plugin:*` (eliminating conflicting `jackson-dataformat-*:2.10.4`), `org.apache.lucene:*`, `kafka-clients`, and `com.amazonaws:*` from `ranger-plugins-common`; `derby`, `org.datanucleus:*`, and `sqlline` from `hive-standalone-metastore`; and unused `jasper-runtime`, `org.apache.ant:*`, `org.eclipse.jetty:*`, and `org.mortbay.jetty:*` from `hadoop-hdfs` and `hive-common`.

### Changed (Releases and Versioning)

- **Switch to CalVer (`vYY.M.PATCH`) while keeping `jgitver`**:
  - `.mvn/jgitver.config.xml`: replaced the hardcoded `1.0.` series in `versionPattern` with `${v}` (`${v}-${meta.COMMIT_DISTANCE}-${meta.GIT_SHA1_8}`) and set `<autoIncrementPatch>false</autoIncrementPatch>` so branch build versions track the latest base tag (`v1.3.0`, then `vYY.M.PATCH`).
  - `.github/workflows/release.yml`, `tag-release.yml`, `_release-build.yml`, and `.github/scripts/gen-release-notes.sh`: the `Release` workflow accepts an optional `series` input (`YY.M`, defaulting to the current UTC month) with no leading zero in the month; `Tag Release`, `nightly`, and `gen-release-notes.sh` match release tags strictly as `vX.Y.Z` (`v1.x.y` + CalVer `vYY.M.PATCH`), keeping a continuous compare history from `v1.3.0`.
  - Synchronized `README.md`, `README.en.md`, `CHANGELOG.md`, `CHANGELOG.en.md`, and `AGENTS.md` for CalVer.

### Fixed (Backend, Thrift Bridge, and Front-Door Compatibility)

- **Thrift value conversion stability and `ClassLoader` isolation (`H10`)**:
  - `ThriftValueConverter`: removed `ThreadLocal<TDeserializer>`, bounded `ThreadLocal<TSerializer>` buffer retention (`MAX_RETAINED_SERIALIZER_BYTES = 64 KiB` so oversized structs drop enlarged `ByteArrayOutputStream` buffers), added `isThriftStructClass`, and updated `convertForeignThriftInfrastructureException` to walk the superclass hierarchy (`TApplicationException`, `TTransportException` including `TEOFException`/`TSaslNegotiationException`, `TProtocolException`, `TException`) while guarding against self-referential `cause` cycles.
  - `IsolatedInvocationBridge.invokeByName`: exceptions are now always converted into the parent `ClassLoader` (`IsolatedInvocationBridge.class.getClassLoader()`) so `ThriftFailureClassifier` and compatibility layers classify errors reliably even when request arguments come from a child `ClassLoader`.
- **Backend session lifecycle, impersonation group revalidation, and `MetastoreApiClassLoader` leak fixes (`H10`)**:
  - `CatalogBackend`: evicts cached `ImpersonationClient` entries when a caller's group membership changes (`groups_changed`, ignoring order-only changes); switched `ensureClientSocketTimeout` and `probeConnectivity` to copy-on-write snapshots of `volatile HiveConf` (eliminating `ConcurrentModificationException`); added support for Hive 3/4 keys `metastore.client.socket.timeout` and `metastore.thrift.sasl.enabled` alongside `hive.metastore.*`.
  - `BackendInvocationSession.runAfterClose`: chains multiple callbacks safely using a `CLOSED` sentinel (preserving both delegation token cancellation and external session slot tracking).
  - `BackendRuntime`: closed `release()` / `borrow()` / `reconnectShared()` vs `close()` races and tracked `openImpersonationSession` / `openEphemeralSession` via `activeExternalSessions` before quiescing `isolatedClassLoader`.
  - `IsolatedMetastoreClient`: runs `UserGroupInformation.setConfiguration` once per isolated `ClassLoader` via `ClassValue<AtomicBoolean>`, preventing races against concurrent SASL handshakes.
  - `MetastoreApiClassLoader`: keeps `org.apache.hadoop.util.ShutdownHookManager` (and inner `$*` classes) parent-first so per-catalog classloaders are not retained indefinitely by JVM shutdown hooks and their executor.
- **Front-door bridge fixes and Hive 4 remote catalog qualification (`H10`, `C7`)**:
  - `HortonworksFrontendBridge` and `Hive4FrontendBridge`: `convertResult(null, returnType)` returns an empty struct only for `TBase` return types and preserves `null` for non-struct types (`String`, `List`, `Map`, `Boolean`, etc.); `typedList` converts constraint elements (`SQLPrimaryKey`, etc.) via `ThriftValueConverter.convertTBase` when `extension == null`.
  - `Hive4FrontendBridge` (`C7`): added unified `readCatalogName` (`getCatName` / `getCatalogName` / `getCat_name`) and `qualifyDbName` across all `handle*Req` handlers (including `drop_table_req`, `drop_partition_req`, `append_partition_req`, `get_partition_names_req` with and without `expr`, `get_fields_req`, `delete_column_statistics_req`, etc.), preserving remote catalogs without double-prefixing.

### Fixed (Metadata Caches, Iceberg/DDL Guards, Legacy Fallbacks, View Rewrite, and Fanout)

- **Metadata cache consistency, background refresh, and invalidation (`H8`)**:
  - `DatabaseListCache` and `DatabaseMetadataCache` (`DatabaseCacheRefresher`): background refresh now passes the effective impersonation context (`null` when `shared-across-users=true`, the original caller otherwise) via `RefreshableLoader`, computes TTL timestamps after load completion, isolates caller-visible copies (`List.copyOf`/`new ArrayList<>` and `new Database(...)`), prevents stale resurrection across concurrent invalidation via two-phase `generation` checks, restores the interrupt flag on `InterruptedException`, and skips recording background ticks against client metrics/rate-limiters (`GetAllDatabasesHandler`, `GetDatabasesHandler`, `RoutingHandler.get_database`). Sliding TTL (`extendExpiration` / `extendCatalogExpiration`) and opt-in `background-refresh` are preserved.
  - `TableMetadataCache`, `PartitionMetadataCache`, `ConfigValueCache`: added two-phase `generation` anti-resurrection guards (removing `inFlight.clear()` from `clear()`), interrupt-flag restoration for interrupted waiters, and deep copy isolation (`PartitionMetadataCache.deepCopy` now clones `TBase` structs such as `ColumnStatistics` and nested element lists).
  - Table invalidation and partition query signatures (`RoutingHandler`, `RoutingSupport`, special-case handlers): replaced `Arrays.deepToString` with an injective length-delimited / type-tagged `encodeQuerySignature`, stopped false table invalidation on read RPCs (`get_partitions_by_expr`, `get_partition_values`), added missing table invalidations across `AddPartitionsReqHandler`, `AlterPartitionsReqHandler`, `RenamePartitionHandler`, `ExchangePartitionHandler`, `CreateTableReqHandler`, `DeleteColumnStatisticsReqHandler`, `SetAggrStatsForHandler`, and `RoutingHandler` (`delete_table_column_statistics`, `operation.mutating()` + `RoutingSupport.extractTableNames` for collections and `ColumnStatistics.statsDesc`), and fixed `AlterTableHandler` cross-DB rename detection when the table name stays unchanged.
- **Hardened `IcebergTablePointerGuard`, `IcebergCommitLock`, and `TransactionalTableMutationGuard` (`H5`, `H6`)**:
  - Added `TableObjectView` to inspect and mutate both parent-CL and child-CL `Table` structs uniformly (directly or inside `CreateTableRequest`/`AlterTableRequest` envelopes).
  - `IcebergTablePointerGuard`: migrated to `TableObjectView`, made negative-cache `TableKey` case-insensitive, reads `routedRequest.getTable()` after `setTableOnRequest` in `AlterTableHandler`, performs locked re-reads via `invokeDirectUnmetered`, fails closed with `MetaException` + `read_failed` (releasing the lock in `finally`) if a locked re-read returns `null`, runs `keepHiveEngineDescriptor` only in `forward_commit` and after locked re-read in `repairUnderLock`, logs the pre-merge incoming `metadata_location`, and supports child-CL `EnvironmentContext` and `AlterTableRequest` (instantiating `EnvironmentContext` in the request's class loader when absent for Hive 4 CAS).
  - `IcebergCommitLock`: runs `release(...)` before restoring `Thread.currentThread().interrupt()`.
  - `TransactionalTableMutationGuard`: migrated to `TableObjectView` (covering child-CL `create_table_req`/`alter_table_req`) and treats `null`/blank `tableType` as managed unless `EXTERNAL=TRUE` is set.
- **`UNKNOWN_METHOD` classification and view rewrite / hot-reload / parallel fanout resilience (`H9`, `H13`)**:
  - `ThriftFailureClassifier.isUnsupportedMethod`: walks the `getCause()` chain up to `MAX_CAUSE_DEPTH` without changing `unwrap()`, ensuring legacy `*_req` fallbacks trigger when `TApplicationException(UNKNOWN_METHOD)` is wrapped inside `MetaException`.
  - `ViewDefinitionCompatibility`: added symmetric `EXTERNALIZE` rewriting for sibling databases in the same catalog (`externalizeDbName`, avoiding double-prefixing external/cross-catalog names) and scoped `view.catalogAndNamespace.part.*` rewriting to the trailing namespace element `part.(numParts - 1)` so catalog parts such as `spark_catalog` remain intact.
  - `ExternalTableLocationRewriter`: moved lifecycle ownership into `RoutingSupport` and recreated in `reconfigure` so hot-reloaded location rewrite settings take effect across all generic and special-case handlers.
  - `BackendRoutingController` and `FanoutExecutor`: `fanoutExecutor` is created and used strictly when `routing.hedged-read.enabled=true` (running safe fanout sequentially otherwise); replaced `CallerRunsPolicy` + `backends.size()` queue with a bounded queue `max(64, poolSize * 16)` + `AbortPolicy` handling `RejectedExecutionException` via `degradedRoutingPolicy`, extended `try/finally` cancellation over the entire submit+harvest lifecycle, and propagated `RequestContext.REQUEST_ID` and `ClientRequestContext.Snapshot` into fanout workers.

### Fixed (Group Resolution, Merged-DB Routing, Locks, and Circuit Breaker)

- **User group resolution and `GroupDiskCache` stability (`H3`)**:
  - `UserGroupResolver` now calls `Groups.getUserToGroupsMappingService().getGroups(userName)` directly with per-user single-flight deduplication instead of `UGI.createRemoteUser(...).getGroupNames()` (which swallowed `IOException`, poisoned the cache with empty lists, and made serve-stale fallback unreachable).
  - `GroupDiskCache.put(...)` now refreshes `updatedAtEpochMs` when an existing entry has expired past `entry-ttl-seconds` even if its group list is unchanged, preventing permanent cache misses after the first TTL window.
- **Safe `merge-with-default` routing updates (`H7`)**:
  - `CatalogRouter` replaces the default-catalog database snapshot atomically without a `clear()` + `addAll()` race window, and `GetDatabasesHandler` / `GetAllDatabasesHandler` use additive `mergeDatabases(...)` for narrowed patterns and user-scoped impersonated listings so unseen default-catalog databases are not evicted from routing.
- **Lock routing safety and `SyntheticReadLockStore` hardening (`C6`, `H12`)**:
  - `LockRoutingHandler` rejects non-synthetic `lock` requests targeting non-default catalogs with a `MetaException`, preventing stranded remote locks and accidental cross-catalog `unlock` on colliding numeric lock IDs; `CatalogAccessModeGuard` now validates every lock component (`SELECT` + `SHARED_READ` stays allowed on `READ_ONLY`, while multi-DB `READ_WRITE_DB_WHITELIST` bypasses and `NO_TXN` `EXCLUSIVE`/`SHARED_WRITE` DDL locks on `READ_ONLY` are rejected).
  - `LockHandler` isolates `releaseTxn` failures inside `finally` (`LOG.warn`) so a synthetic-store outage never masks an already committed `commit_txn`/`abort_txn`.
  - Fixed the `create` vs `removeTxnRef` race in `InMemorySyntheticReadLockStore`, added unsigned 32-bit `PERSISTENT_SEQUENTIAL` overflow decoding in `ZooKeeperSyntheticReadLockStore`, and added `synthetic-read-lock.max-active-locks` (default `50000`, `0` disables the cap).
- **Circuit Breaker state machine fixes (`H11`)**:
  - `ProxyRuntimeState.admitBackendCall` enforces single-probe admission (`halfOpenInFlight = true`) across repeated `HALF_OPEN` attempts; non-probe concurrent failures no longer clear another probe's `halfOpenInFlight` flag or mark `OPEN`/`HALF_OPEN` backends as `connected = true`; string `"timed out"` fallback in `isTimeoutFailure` is restricted to `TTransportException` and `IOException` so domain `MetaException` errors do not trip the backend circuit breaker.

### Changed (Security Hardening)

- **Aligned `set_ugi` and service-principal verification with native Hive Metastore semantics**:
  - Under `security.mode=KERBEROS`, `set_ugi(user, groups)` no longer overrides connection UGI or trusts client-supplied groups (`SetUgiHandler`, `FrontDoorSecurity`, `ImpersonationResolver`): the effective identity always comes from SASL (`GSSAPI` or `DIGEST-MD5`), and groups are resolved strictly server-side. `NONE`/`SIMPLE` mode preserves `TUGIBasedProcessor` behavior.
  - Removed the `UserGroupInformation.getCurrentUser()` fallback under Kerberos when no SASL identity is present; added Kerberos realm checking in `RoutingMetaStoreProxy.isServicePrincipal` (blocking cross-realm principals such as `hive/evil@OTHER.REALM` from bypassing impersonation and Ranger); updated `PrincipalUtil.shortUserName` to return `null` on empty short names; separated `authenticatedUser` and `effectiveUser` in the JSON audit log.
- **Locked down `LocalDelegationTokenStore` admin RPCs and bounded `MemoryTokenStore`**:
  - All eight administrative token-store RPCs (`add_token`, `remove_token`, `get_token`, `get_all_token_identifiers`, `add_master_key`, `update_master_key`, `remove_master_key`, `get_master_keys`) are now denied by default and restricted to Kerberos `GSSAPI` callers matching `security.token-store-admin-principals`.
  - `get_delegation_token` and `renew_delegation_token` now require `GSSAPI` authentication (re-issuing/renewing over `DIGEST-MD5` is refused), `FrontDoorSecurity.close()` closes `localTokenStore`, and `MemoryTokenStore` active entries are capped by `security.front-door-max-memory-tokens` (default `10000`, `0` disables the limit).
- **Strict fail-closed `RangerMetadataAuthorizer` and closed alternative read-RPC bypasses**:
  - Switched `RangerMetadataAuthorizer` to **fail-closed**: `ConcurrentModificationException` is retried up to 2 times (3 total attempts) before denying access; any other SDK exception, missing `ImpersonationContext`, or post-`close()` call denies access; `pluginsByCatalog` is now immutable with a `volatile boolean closed` guard. Impersonation resolution failures in `RoutingSupport` and `GetTableMetaHandler` no longer degrade silently to `null`; Ranger bypass is scoped strictly to same-realm service principals.
  - Enforced Ranger and `ExposurePolicy` authorization across `TableStatisticsReqHandler` (`get_table_statistics_req`, `get_partitions_statistics_req`), `TableConstraintsHandler` (including both sides of `get_foreign_keys` and `get_all_table_constraints`), `GetMaxAllocatedTableWriteIdHandler` (preserving `MetaException` per Hive IDL), `GetAllMaterializedViewObjectsForRewritingHandler`, `PartitionOps` (`isPartitionMarkedForEvent`), and `RoutingHandler.validateReadExposure` (`get_valid_write_ids`, `get_partitions_by_expr`, `get_partition_values`, `get_aggr_stats_for`, `get_materialization_invalidation_info` including `CreationMetadata.tablesUsed`).
- **Hardened Thrift external-table drop purge (`FileSystemExternalTableDropPurger`, `DropTableHandler`, `PathPrefixAllowlist`)**:
  - Purge now runs only when `deleteData=true` (`args[2]`), executes under caller impersonation (`createProxyUser` when enabled, closing only temporary proxy UGI filesystems via `FileSystem.closeAllForUGI`), validates URI scheme/authority lexically before calling `FileSystem.get(...)`, qualifies allowlist prefixes, and blocks allowlist roots, `..`/`%2e` traversal segments, and symlink escapes (`resolvePath` / `toRealPath`).
- **Smoke stand (`smoke-stand/proxy/Dockerfile`)**: added UNIX users `charlie` (`sales` group) and `david` (`finance` group) so kerberized Ranger group policy smoke tests exercise genuine server-side group resolution.

## [v26.11.0] - 2026-11-22

### Added

- **Grafana panels and an example alert for the session check metrics**: the Backend Operations row of the dashboard gains the panels `Backend Calls Not Replayed by Method / Phase` (`hms_proxy_backend_calls_not_replayed_total`) and `Backend Session Liveness Checks by Pool / Outcome` (`hms_proxy_backend_session_validations_total`); the impersonation session evictions panel description now covers the `stale_idle` and `stale_probe` reasons. README carries an example alert, `HmsProxyBackendCallNotReplayed`.

- **Proxy and backend liveness metrics**: `hms_proxy_up`, `hms_proxy_start_time_seconds`, `hms_proxy_backend_up{backend}`, `hms_proxy_backend_last_success_timestamp_seconds{backend}`, `hms_proxy_backend_last_probe_timestamp_seconds{backend}`, and `hms_proxy_backend_circuit_state{backend,state}`. Values are sampled at scrape time from the backend runtime state that also backs `/readyz`. Backend liveness without client traffic is only visible with `routing.backend-state-polling.enabled=true`; example alerts are in the README, panels in the Grafana dashboard.

- **Iceberg REST request body limit (`rest-catalog.max-request-body-bytes`, default 16 MiB)**: a larger body is refused with `413` before any JSON parsing, from its `Content-Length` or, for a chunked upload, as soon as more than the limit has been read. Previously a body of any size was parsed into memory whole.

- **Spark SQL `global_temp` system database, file data sources (path-based tables), and quoted path queries (`csv."hdfs://..."`)**:
  - Added native handling for Apache Spark SQL's reserved in-memory database `global_temp` and direct path-based queries (e.g. `SELECT ... FROM csv.hdfs://...`, `csv."hdfs://..."`, or `parquet.`/path/to/data``) in `SparkPlaceholderNamespace`.
  - When executing direct file relation queries, Spark SQL and table format catalogs (such as Apache Iceberg `HiveTableOperations`) probe the metastore for database or table existence via Thrift RPC `get_database("csv")`, `get_table(format, path)` or `get_table_req` before falling back to direct file reading.
  - The proxy recognizes storage paths and URI schemes (`hdfs://`, `s3a://`, `file://`, slashes `/`), enclosing quotes (`"`, `'`, `` ` ``), format-prefixed names (`csv."hdfs://..."`), and standard file formats (`csv`, `parquet`, `orc`, `json`, `avro`, `text`, `binaryfile`, `delta`, `iceberg`) and immediately returns `NoSuchObjectException` prior to Apache Ranger authorization checks. This avoids false-positive `MetaException: Access denied` failures under `mask-unauthorized-as-not-found=false`, preventing fatal Iceberg `RuntimeException: Failed to get table info from metastore ...` errors and Spark data pipeline failures.
  - When `get_database` is called for a format name (`get_database("csv")` or `get_database("csv.\"hdfs://...\"")`) or when Spark applications launch (probing `externalCatalog.databaseExists("global_temp")`), the proxy immediately returns `NoSuchObjectException: Database ... not found` without contacting backend metastores or querying Apache Ranger authorizers.
  - Supported early interception for batch metadata RPC `get_table_objects_by_name` targeting format pseudo-databases or lists of path-based tables.
  - Fixed placeholder evaluation order in `RoutingHandler`: placeholder validation (`HivePlaceholderNamespace` for `_dummy_database`/`_dummy_table` and `SparkPlaceholderNamespace` for `global_temp`, file formats, and path-based tables) is now performed at the very beginning of routing before `validateReadExposure`.
  - In `RoutingMetaStoreProxy`, recognized `SparkPlaceholderNamespace.isSparkPlaceholderNoSuchObject` to prevent false-positive `LOG.warn` log messages on normal Spark SQL metadata probes.
  - Integrated early return handling across dedicated handlers (`GetTableReqHandler`, `GetTablesReqHandler`, `GetTableMetaHandler`, `TableConstraintsHandler`) and defensive guard rails in `RoutingSupport`.
  - Added smoke runner `smoke-stand/run-spark-path-based-smoke.sh` for testing direct file queries on the local docker-compose stand.


- **Soft remote catalog merging (`catalog.<name>.merge-with-default`)**:
  - Added support for `catalog.<name>.merge-with-default=true` to enable dynamic soft merging of remote catalog databases into the default catalog without static schema enumeration and without shadowing.
  - Databases unique to the remote catalog (not present in the default catalog) are automatically exposed to clients without a catalog prefix and routed to the remote catalog (canonical access via `catalog__db` is also preserved).
  - When a database exists in both the default and remote catalogs, the default catalog database is served without a prefix, while the remote database is not shadowed and remains accessible via its explicit prefix (`catalog__db`).
  - Database creation (`create_database`) without an explicit prefix when soft merging is active is guaranteed to route to the default catalog.
  - Full support for dynamic schema discovery (on-demand lookup and background refresh), mutual exclusivity validation with `unprefixed-databases`, and prohibition on `routing.default-catalog`.

- **Automated smoke test environment initialization and merged catalogs smoke suite**:
  - Added `smoke-stand/init-stand.sh` for full automated bootstrap of fresh docker-compose environments (waiting for HDFS to exit Safemode across both clusters, provisioning `/warehouse` and `/external` with `1777` permissions, pre-creating `smoke_txn_tbl`, and registering Iceberg tables `smoke_iceberg_tbl` and `smoke_iceberg_tbl_ap` via REST writer).
  - Scenario runners `scripts/run-real-installation-smoke.sh` and `scripts/run-real-installation-smoke-simple.sh` now automatically trigger `init-stand.sh` when `stand-proxy` is detected, eliminating manual setup steps on first launch.
  - Added automated Java 17 resolution in `prepare.sh` and `run-real-installation-smoke.sh` via `JAVA_HOME`, `/usr/libexec/java_home`, and Liberica/OpenJDK system directories, preventing macOS launch failures when system Java is absent from PATH.
  - Suppressed noisy Hadoop client logging warnings and errors (`NativeCodeLoader`, `ShellBasedUnixGroupsMapping`, `UserGroupInformation`) in `HmsMetastoreSmokeCli` and `log4j.properties`.
  - Added end-to-end smoke verification script `smoke-stand/run-merged-databases-smoke.sh` and integrated the `merge_with_default` scenario into `scripts/run-real-installation-smoke.sh` to validate soft catalog merging without shadowing, default catalog `create_database` routing, live `SIGHUP` reload, and Safe Reload fault-tolerance.

### Changed

- **A failed connect to a backend reaches the client with the catalog name**: the metastore client reports it as `MetaException("Could not connect to meta store using any of the URIs provided…")`, which names the host but not the catalog, and the proxy used to pass it through unchanged (on the simple stand `create_table` against the stopped `apache` returned `… UnknownHostException: hms-apache`). `BackendErrorNormalizer` now wraps it like transport failures: `MetaException: Backend catalog 'apache' failed in method 'create_table' with MetaException: Could not connect …`. The class stays `MetaException`, the original text stays inside the message and the original exception is the `cause`, so the outage fallback and `ThriftFailureClassifier.isConnectFailure` still recognize it. A client that parsed the text by its `Could not connect to meta store` prefix will see a different start of the message. Other `MetaException`s and exceptions from `org.apache.hadoop.hive.metastore.api` are unchanged.
- **Stand scenarios `run-database-cache-smoke.sh`, `run-news-txn-smoke.sh`, `run-schema-pattern-smoke.sh`, `run-spark-path-based-smoke.sh` and `run-unprefixed-db-and-reload-smoke.sh` run on the Kerberos stand** (`docker compose --env-file .env.kerberos --profile kerberos --profile hdp up -d`). The mode is taken from `KERBEROS_ENABLED` of the running container. The CLI scenarios call `HmsMetastoreSmokeCli` with `--auth kerberos`, the user's principal and keytab and `--server-principal hive/proxy@SMOKE.LOCAL`, and check the keytab with `kinit` before the first call; `run-news-txn-smoke.sh` runs `kinit` in `stand-hs2-hdp` and connects with `principal=hive/hs2-hdp@SMOKE.LOCAL`. Added `smoke-stand/proxy/hms-proxy-db-cache-kerberos.properties` (mounted in `docker-compose.yml`). `run-database-cache-smoke.sh` recreates only `proxy` (`--no-deps`), waits for `/readyz` and afterwards restores the config the proxy was started with; before, it always restored `hms-proxy.properties`, which left the proxy on the Kerberos stand without SASL. `run-unprefixed-db-and-reload-smoke.sh` edits the config the proxy runs with instead of always `hms-proxy.properties`, and fails if its default catalog is not `hdp`. The plain mode of the scenarios is unchanged.
- **`run-partition-and-rename-smoke.sh`, `run-merged-databases-smoke.sh` and `run-cross-dc-resilience-smoke.sh` also run on the Kerberos stand**, the same way as the five scenarios above. Cross-DC gets `smoke-stand/proxy/hms-proxy-cross-dc-kerberos.properties` (mounted in `docker-compose.yml`); the scenario recreates only `proxy` (`--no-deps`) and afterwards puts back the config the proxy ran with instead of always `hms-proxy.properties`. `run-merged-databases-smoke.sh` edits the config the proxy runs with. `HmsMetastoreSmokeCli metadata --expect-error` now works for every op, not only `rename_table` and `exchange_partition`: every exception of the cause chain is compared with the expected string as `ClassName: message`, and a failure to connect or log in is never the expected error.
- **Idle impersonation sessions and users are now closed by default**: the default of `catalog.<name>.impersonation-session-idle-ttl-ms` changes from `0` (never) to `600000` (10 minutes), and `catalog.<name>.impersonation-client-idle-ttl-ms` from `0` to `1800000` (30 minutes). With the old defaults every catalog could hold up to 128 users × 4 sessions, i.e. up to 512 never-closed connections to the backend HMS, each pinning a backend worker thread. An explicit `0` restores the old behavior. A value below the new default is now kept as configured (the `CatalogConfig` constructor no longer raises a TTL to the default).
- Documentation (`README`, `SMOKE`, `FAILOVER`, `COMPATIBILITY`, `smoke-stand/README`, `smoke-stand/TEST-MATRIX`, RU and EN) follows one style: evaluative wording without a mechanism and inline bold are removed, parameter lists are tables, and `smoke-stand/TEST-MATRIX` statuses are the word `pass` instead of emoji; the `semantic_risk` texts in `capabilities.yaml` are rewritten the same way. Inaccuracies fixed: the conditions for a `503` from `/readyz` in `FAILOVER` (also `HALF_OPEN`, `degraded` and unhealthy Kerberos), the cluster in the external-table purge example in `smoke-stand/README.en.md` (`namenode-b`, not `namenode`), the description of `run-spark-path-based-smoke.sh` (it now lists the checks the scenario actually makes), and a stale EN item claiming the metastore has no `hive-exec` is removed. No behavior or configuration changed.

### Fixed

- **Delegation-token store failures (`TokenStoreException`) dropped TCP sockets and hung HiveServer2 `CloseSession`**: `FrontDoorSecurity` (`issueDelegationToken`, `renewDelegationToken`, `cancelDelegationToken`) and `LocalDelegationTokenStore.removeMasterKey` did not catch the unchecked `DelegationTokenStore.TokenStoreException`, and `RoutingMetaStoreProxy` rethrew every `RuntimeException` directly into `TThreadPoolServer`. During ZooKeeper degradation the Thrift server closed the socket without a reply (`Error occurred during processing of message`), causing HiveServer2's `RetryingMetaStoreClient` to receive `TTransportException` and enter its reconnect retry loop (up to 24 × 5s per `cancel_delegation_token`), blocking JDBC session close. Delegation-token operations now wrap `TokenStoreException` and `IOException` in `MetaException` (matching `HiveMetaStore.HMSHandler`), and `RoutingMetaStoreProxy` wraps unexpected `RuntimeException` instances in `MetaException` (without logging the stack trace twice at `WARN` and `ERROR`), rethrowing only `Error` unwrapped.
- **The cross-DC scenario did not catch a regression of the `/readyz` prober** fixed in `56018ac`: `docker stop` makes the probe fail fast instead of hang, so the 503 window never opened in the scenario, on the old code or the new. The new step 4b puts `stand-hms-apache` on `docker pause` and requires `/readyz` 200 for 20 seconds. The cross-DC configs declare `catalogs=apache,hdp` so that the hung `apache` probe is awaited before the `hdp` one. Measured on the Kerberos stand: a build without the `isDone()` check in `BackendProbeRunner` fails the step 3 times out of 3, the current code passes 3 of 3.
- **Catalog order changed from one restart to the next**: `ProxyConfig` kept the catalogs in `Map.copyOf`, and the JDK salts the iteration order of such a `Map` on every JVM start (on JDK 17, `{hdp, apache}` came out as `[apache, hdp]` in 5 of 8 starts and as `[hdp, apache]` in 3). The proxy walks the catalogs in this order everywhere: router backends, liveness probes, fan-out, merged database listings. It changed routing in one place: an unprefixed name present in two catalogs with `merge-with-default` went to the catalog checked first and could go to the other one after a restart. The order now follows `catalogs=`: the database goes to the catalog declared earlier. The other catalog walks do not affect the outcome: validation rejects duplicate `unprefixed-databases`, and database prefixes are sorted by length.
- **`/readyz` without background polling took the proxy out of the load balancer when only a remote catalog was down**: backend probes were awaited in turn against one shared deadline, and the already finished probe of the `default-catalog` was failed with `TimeoutException: readiness probe deadline exceeded` once a hung probe of another backend used up the deadline. Measured on the Kerberos stand with `hms-proxy-cross-dc-kerberos.properties`: while only `stand-hms-apache` (`required-for-readiness=false`) was stopped, `/readyz` answered `503` for about 25 seconds. Background polling got this fix in `0334a4c`; `/readyz` had its own copy of the code. Both paths now use one `routing/BackendProbeRunner`: a finished probe counts by its own result, and a backend whose previous probe has not returned is not probed again (`previous probe still running`).
- **`run-partition-and-rename-smoke.sh` failed right after the stand was recreated** with `SafeModeException` on the first `create_table`: the scenario did not wait for the namenodes to leave safe mode. It now does (`hdfs dfsadmin -safemode wait`, after a `kinit` with the namenode keytab under Kerberos), and a `dfsadmin` refusal fails the scenario.
- **The `run-news-txn-smoke.sh` check could not fail on a repeated run**: the scenario recreates its tables, the new transactional table gets write id 1 again, and Hive 3's query results cache answered the verification `select ... group by` with the previous run's rows. Measured on the Kerberos stand: a run that inserted a row with host `other.example.org` printed `news.yandex.ru` and passed. The scenario now disables the cache (`set hive.query.results.cache.enabled=false`) and prints the row it actually got on failure.
- **The "object is gone" checks of `run-partition-and-rename-smoke.sh` (four) and `run-merged-databases-smoke.sh` (one) could not fail**: they read `if run_cli ... 2>/dev/null; then fail; fi` and counted any failure, an unreachable proxy included, as the object being gone. Measured: against `--uri thrift://localhost:9999` the old form passed. They now expect `--expect-error NoSuchObjectException` and fail on the same address with `Connection refused`, and on an existing table with `get_table succeeded`.
- **The split-brain check of `run-cross-dc-resilience-smoke.sh` could not fail**: it only required `create_table` against the stopped `apache` catalog to fail, and without the protection the write fails the same way, on the stopped metastore. The scenario now requires a `MetaException` naming the `apache` catalog or its host `hms-apache`, an unchanged `hms_proxy_catalog_fallback_total` counter for `create_table`, and `NoSuchObjectException` for that table on the `hdp` replica.
- **The lenient startup step of `run-cross-dc-resilience-smoke.sh` tested a start against a running metastore**: `WAIT_FOR_APACHE=false` never reached the container (it was missing from the `environment` of the `proxy` service), and `docker compose up proxy` without `--no-deps` started the stopped `stand-hms-apache` again through `depends_on`. The variable is passed through `docker-compose.yml`, the proxy is recreated with `--no-deps`, and the scenario checks that `stand-hms-apache` stays stopped.
- **`run-merged-databases-smoke.sh` silently skipped waiting for HDFS to leave safe mode on the Kerberos stand**: `hdfs dfsadmin -safemode wait` without a ticket exits with 255 (`AccessControlException: Client cannot authenticate via:[TOKEN, KERBEROS]`), and `|| true` swallowed it. The scenario runs `kinit` in the namenode containers and fails on a refusal.
- **Duplicate panel IDs in the Grafana dashboard**: the panels `Default-Catalog Routing Rate` and `Ambiguous Routing Rate` shared IDs `16` and `17` with the session acquire timeout panels, and the `Apache Ranger Authorization` row shared ID `1010` with the `Impersonation Pool` row. They are now `45`, `46` and `1017`, so a link to a panel by ID (`viewPanel`) and a JSON edit address exactly one panel. The layout is fixed in the same file: the rows from `Routing` down occupied the same grid lines as the panels of the `Adaptive Timeout` row (the `Routing` header sat at `y=80`, its panels at `y=64`), which left the panel order to Grafana at load time. The `y` coordinates are recomputed row after row; panel sizes, columns and contents are unchanged.

- **`smoke-stand/init-stand.sh` on a fresh Kerberos stand**: the script ran no `kinit` in `stand-proxy` before the Iceberg REST writer nor in the namenode containers before `hdfs dfs`, so on newly created containers it failed with `Cannot read from System.in`, and the `smoke_iceberg_tbl_ap` metadata file silently never reached HDFS (the refusal went to `/dev/null`), which made the REST smoke answer `500 NotFoundException`. Both logins now run, and a failed upload ends the script with an error.

- **The first call after the backend dropped its connections no longer fails on dead pooled sessions**: a metastore that closed its connections (a restart, a drop on its side) left sessions in the proxy pools that looked alive. A read was retried once, but the retry borrowed the next such session and failed with `Backend catalog '<name>' failed in method '<method>' with TTransportException`; a write, since the change that stopped replaying writes, was not retried at all and failed on the first dead session. After a transport failure (other than a read timeout) the proxy now closes every idle session of the pool, and before a call that cannot be replayed it checks, with `getStatus`, a session idle longer than `catalog.<name>.session-validate-after-idle-ms` (new key, default `5000`, `0` turns it off). A drop between the check and the call is not covered: such a write still returns the error and is not replayed. New metrics: `hms_proxy_backend_session_validations_total{catalog,pool,outcome}`, `hms_proxy_backend_calls_not_replayed_total{catalog,method,phase}`, and the `stale_idle` and `stale_probe` reasons of `hms_proxy_impersonation_session_evictions_total`.

- **Background backend polling (`routing.backend-state-polling`) reports an unreachable backend**: a failure to connect (`MetaException("Could not connect to meta store…")`, where the metastore client drops the `TTransportException` cause) did not count as a connectivity failure — the backend stayed `connected=true`, the circuit breaker ignored it, and `/readyz` reported `backendConnectivity: true`. `ThriftFailureClassifier.isConnectFailure` now recognizes it. Also, a probe of a dead backend cancelled at the deadline kept its pool thread, so the probes of healthy backends expired in the queue (`probe deadline exceeded`) and showed them as down; a backend is no longer probed again until its previous probe has returned.

- **`smoke-stand/init-stand.sh` on the Kerberos profile**: `smoke_txn_tbl` and `smoke_iceberg_tbl` were created without Kerberos (beeline without a principal, the REST writer without SPNEGO), and the failure went to `/dev/null`. A fresh Kerberos stand had neither table, so the notification smoke failed with `Internal error processing add_write_notification_log` and the REST smoke on the missing `smoke_iceberg_tbl`. The script now authenticates, checks the tables after creating them, and exits with an error when it cannot.

- **`ALTER TABLE ... PARTITION (...) RENAME TO PARTITION (...)` through the Hortonworks front door no longer fails on an HDP backend with a `NullPointerException`**: `RenamePartitionHandler` translated the client `catName` (`hive` or the proxy catalog name) to the internal name, got `null` and sent `rename_partition_req` to the backend without a catalog. Unlike `alter_table_req`/`alter_partitions_req`, the HDP metastore passes this request's `catName` on without defaulting it and fails on it. An empty catalog is now replaced with the backend's default catalog (`metastore.catalog.default` / `hive.metastore.catalog.default` from `catalog.<name>.conf.*`, otherwise `hive`). The positional `rename_partition` sent by the Apache front door is unaffected.
- **Stand SQL smoke: the exchange partition and external partition location blocks run for the first time**: their SQL was built from strings with escaped `\${...}`, so beeline received a literal `${managed_hdp}` (`ParseException`) - both blocks, on by default, had never passed. Each is now checked by a pair of result markers (`assert_file_contains_result`): exchange - the row reached the target table and left the source one; external partition - a row written through the partition is read from a file under the partition's own location, and `describe formatted ... partition` reports exactly that location (the previous check wanted a path ending in the table name and could not pass). Both pairs were seen red against a proxy with a no-op `exchange_partitions` and with `add_partitions_req` dropping the location.
- **`smoke-stand/init-stand.sh` creates the SQL smoke read tables** (`smoke_read_hdp` in `hdp__default`, `smoke_read_ap` in `apache__default`, names overridable with `HMS_SMOKE_HDP_READ_TABLE`/`HMS_SMOKE_APACHE_READ_TABLE`) - through the proxy, each through the front door of its own metastore, so the step does not depend on which catalog is the default and works under Kerberos. A fresh stand used to fail the run with `Table not found smoke_read_hdp`. The `env/sql*.env` headers and `smoke-stand/README.en.md` spell out the full run order: `init-stand.sh` from the host, the fat jar copied into the container (`HMS_SMOKE_FAT_JAR`), both HiveServer2 restarted after HDFS is restarted.
- **A view created over another catalog's table reads again**: when a view was written (`federation.view-text-rewrite.mode=REWRITE`), a reference into another catalog such as `apache__default.t` was internalized to that catalog's backend database name (`default.t`) and stored in the view's own catalog backend without its catalog. On read it turned into a database of the view's catalog (`hdp__default.t`), and `select` failed with `Table not found ... in definition of VIEW`. The `<backend catalog>.<db>.<table>` form and the Spark parameters `view.default.database` / `view.catalogAndNamespace.part.N` lost their catalog the same way. The defect dates back to the introduction of the rewrite and surfaced once the rewrite was enabled by default (`798f3a6`). Only references of the view's own catalog are internalized now; a reference into another catalog is stored in its external form and returned to the client unchanged. A client that reads the backend directly, bypassing the proxy, cannot read such a view: a cross-catalog reference only exists in the proxy namespace. Views created with a cross-catalog reference before the fix already store the wrong reference (its catalog is lost) and must be recreated.
- **`CREATE OR REPLACE VIEW` over an existing view through the Hortonworks front door rewrites the view text again**: replacing an existing view arrives as `alter_table_req`, and the Hortonworks bridge (the Hive 4 one as well) hands it to routing with a `Table` of the client's isolated class loader. The view text rewrite did not recognise that object and silently skipped it, so the backend received external names (`hdp__default.t`) that do not exist there. Such a view read fine through the proxy but not from the backend directly. Together with the defect above it made repeated runs alternate: creating a view broke its cross-catalog reference, replacing an existing one left it alone. A `Table` of an isolated class loader now gets the same fields rewritten as the regular one: `viewOriginalText`, `viewExpandedText` and the view parameters. The rest of the struct is not converted, so fields missing from the 3.1 IDL are not lost.
- **Proxy shutdown closes every component even when one fails**: `RoutingMetaStoreProxy.close()` and `RoutingHandler.close()` closed components back to back without protection, so an exception (for example from the Ranger plugin cleanup) left the synthetic lock manager, the backend routing controller, the database cache refresher and `UserGroupResolver` open, and with it the on-disk group cache flush on shutdown (`persist-on-shutdown`) was lost. Every step now runs, failures are logged and the first one is rethrown at the end (`util/ShutdownSequence`).
- **Proxy shutdown no longer waits for idle clients**: after leaving its accept loop libthrift 0.9.3 waits up to 60s for the whole worker pool, and a worker on an idle keep-alive connection (HiveServer2 holds one per session) waits for the next request until `server.client-socket-timeout-ms`. A SIGTERM with HiveServer2 connected therefore hung until `server.shutdown-timeout-seconds` (30s), after which the JVM halted without the ordered backend teardown, and `docker stop` with its default timeout killed the process with SIGKILL. Stopping a listener now shuts down the read side of every accepted connection (`shutdownInput`): an idle worker reads EOF and exits at once, while a request in flight still completes and replies. Applies to the primary and the additional Thrift listeners.
- **No more `InterruptedException received for ExpiredTokenRemover thread` ERROR on every Kerberos shutdown**: Hive logs the interrupt sent by its own `stopThreads()` at ERROR. The shipped `log4j.properties` drops exactly that message with an appender filter; other errors of the same logger still surface. With a custom logging configuration the message is expected on shutdown and harmless.
- **Safe Reload reports what it did not apply**: a configuration reload only rebuilt the catalog router, the federation layer and the routing layer, while edits to every other setting (backends and their pools, `security.*`, Ranger, rate limits, `routing.*`, listeners, new catalogs) were silently accepted and had no effect until a restart. Such differences from the running configuration are now listed in a WARN and in the reload result (`ConfigReloadScope`), and the applicable part is still applied. The README no longer calls the reload atomic and lists what applies without a restart.
- **A broken configuration file is no longer re-parsed every 5 seconds**: a failed reload did not update the remembered modification time, so the background poller re-parsed the file and logged an ERROR on every interval until the file was fixed.
- **`access-mode` changed by a reload now also applies to synthetic write locks**: `LockHandler` kept the startup configuration, so a catalog switched to `READ_ONLY` or `READ_WRITE_DB_WHITELIST` by a reload rejected `create_table` and other writes but still granted write locks. `LockHandler` now reads the live configuration.
- **The database list/metadata and `get_config_value` caches no longer flush completely when full**: when every entry is live, the least recently used one (for `get_config_value`, the one closest to expiry) is evicted instead of clearing the cache, which sent every hot key to the backend at once.
- **A request context no longer stays on a pooled thread when metrics or audit fail**: `RoutingMetaStoreProxy` cleared the request id and observation `ThreadLocal`s after writing the metric and the audit log, so an exception from either left them to the next request on that thread.
- **Database lookup under `merge-with-default` no longer accumulates memory or misroutes on a backend failure**: the miss cache (`negativeResolutionCache` in `CatalogRouter`) never dropped expired entries, so every new nonexistent name a client asked for stayed in memory forever. Any `get_database` error, including an unreachable backend, also counted as a miss: for 5 seconds the name stopped resolving to the catalog that actually holds the database and the request went to the default catalog. The cache is now capped (`routing.merge-with-default.negative-cache-max-entries`, default `10000`; the TTL moves to `routing.merge-with-default.negative-cache-ttl-ms`, default `5000`), expired entries are evicted, a miss is remembered only when every backend answered `NoSuchObjectException`, and concurrent misses on one name share a single check instead of one per request.
- **The Hive 4 isolated runtime no longer pins its classloader**: `ThriftValueConverter` cached foreign-libthrift serializers in a `WeakHashMap` keyed by the loader, but every value was an instance of that loader's classes and kept the key reachable, so the loader (and its metaspace) was never released, contrary to the comment. The cache moves to a `ClassValue` keyed by the struct class and leaves with its loader; a serializer is built per call from cached constructors.
- **The on-disk group cache is capped by user count**: `GroupDiskCache` grew without bound (under `SIMPLE` authentication the client names the user through `set_ugi`). New key `security.group-disk-cache.max-entries` (default `50000`): a full cache evicts the user refreshed longest ago, and startup loads the newest entries. Entries past `entry-ttl-seconds` are still kept for the serve-stale fallback.
- **Backend delegation tokens are revoked when their impersonation session closes**: under Kerberos the proxy obtained a fresh backend delegation token on every impersonation session open (including each reopen after a transport failure or an eviction) and never revoked it, so tokens piled up in the backend HMS token store until their max lifetime. The token is now cancelled through `cancel_delegation_token` once its session is closed, and immediately when a token-authenticated session fails to open. Revocation runs on a dedicated background thread with a bounded queue so it never adds another network timeout to a request whose session just died; closing a catalog drains the queue before the shared pool closes. New metric `hms_proxy_backend_delegation_token_cancels_total{catalog,outcome}`.
- **Impersonation idle TTLs apply even when the user never comes back**: `impersonation-session-idle-ttl-ms` and `impersonation-client-idle-ttl-ms` used to be checked only on that user's next call, so a departed user's sessions were never closed. The background thread `hms-proxy-impersonation-sweep-<catalog>` now closes them. Expired sessions are also no longer closed while holding the user's pool lock.
- **A call whose reply was lost is replayed only when that is safe**:
  - Previously any `TTransportException` (including a read timeout or a reset after the request was already sent) triggered one retry on a fresh session in both the shared and the impersonation pool. For writing RPCs (`create_table`, `add_partition`, `alter_table`, `open_txns`, `commit_txn`, `lock`, ...) this could apply the operation twice on the backend.
  - The session is still discarded, but the call is now replayed only when it changes no metastore state (`HmsOperationPolicy.replayableAfterLostReply`) or the request was provably never sent (`TTransportException` of type `NOT_OPEN`). Otherwise the failure goes back to the client, which owns the retry decision. A method the proxy does not know is treated as a write. Delegation-token issue, renewal and cancellation, as well as `shutdown`/`reinitialize`, are never replayed.
- **Smoke `--scenario all` no longer runs the Ranger checks against a proxy without Ranger**: `run-real-installation-smoke.sh` auto-enabled the Ranger block as soon as Ranger users or databases were set in the env, even with an explicit `HMS_SMOKE_RANGER_ENABLED=false`. The stand's Kerberos smoke (`smoke-stand/env/kerberos.env`, a proxy config without Ranger) therefore always failed on `'alice' MUST NOT see 'finance'` and left the `sales`/`finance` databases behind. An explicitly set flag now wins over auto-detection; with the flag unset nothing changes, and `--scenario ranger` behaves as before.
- **The circuit breaker no longer counts replies from a live backend as connectivity failures**: `TApplicationException` of type `UNKNOWN_METHOD` or `INTERNAL_ERROR` (libthrift uses the latter to wrap any failure of a method that declares no exceptions, such as `open_txns` or `show_locks`) used to bump the failure counter, mark the backend unreachable and could open the circuit for a healthy catalog. Only transport failures, timeouts and protocol desyncs now count, classified by `ThriftFailureClassifier`.

- **Documentation synchronization and configuration property validator fix**:
  - **Apache Ranger properties registered in `ProxyConfigLoader`**: added all supported Ranger configuration properties (`ranger.roles.enabled`, `ranger.mask-unauthorized-as-not-found`, `ranger.client.*`, `ranger.ssl.*`, `ranger.policy.*`, `ranger.config-dir`, `ranger.audit.enabled` and their kebab/dot variants) to `STATIC_KNOWN_KEYS` and `PER_CATALOG_KNOWN_SUFFIXES`, preventing false-positive unknown property failures under `config.strict-validation=true`.
  - **Bilingual documentation sync (`README.md` / `README.en.md`)**:
    - Restored missing `## Frontend profile and runtime jars` and `## ACID / txn / lock policy` sections in `README.en.md`, and replaced the outdated example stub with the comprehensive mixed configuration guide (`## Mixed configuration example: Hortonworks front + hdp backend + apache backend + Kerberos`).
    - Documented `### External Table and Partition Location Rewriting & Normalization` (`federation.external-table-location-rewrite.*`) in both guides.
    - Added `hms_proxy_cache_refreshes_total` and distributed ZooKeeper cache invalidation metrics (`hms_proxy_cache_invalidation_events_*`, `hms_proxy_cache_invalidation_errors_total`) to Prometheus tables and metric descriptions.
    - Added configuration snippet for persistent group disk cache (`security.group-disk-cache.*`) under security documentation.
  - **Smoke testing guides sync (`SMOKE.md` / `SMOKE.en.md`, `smoke-stand/README.en.md`)**:
    - Ported `## Table/Partition Rename and Partition Exchange (run-partition-and-rename-smoke.sh)` to `smoke-stand/README.en.md`.
    - Added scenario 18 `Unprefixed Databases and Dynamic Config Reload Verification` (`--scenario unprefixed` / `smoke-stand/run-unprefixed-db-and-reload-smoke.sh`) to the smoke checklists.
  - **Russian documentation style polish**:
    - Polished Russian documentation styling across `README.md`, `SMOKE.md`, `smoke-stand/README.md`, `COMPATIBILITY.md`, and `FAILOVER.md`, eliminating passive voice, nominalizations, and bureaucratic jargon while strictly preserving technical identifiers, configuration parameters, and invariants.

## [v1.3.0] - 2026-10-10

### Added

- **Configurable masking for unauthorized objects in Apache Ranger (`ranger.mask-unauthorized-as-not-found`)**:
  - Added configuration property `ranger.mask-unauthorized-as-not-found` (global and per-catalog `catalog.<name>.ranger.mask-unauthorized-as-not-found`), defaulting to `false`.
  - By default (`false`), unauthorized database and table metadata requests rejected by Ranger throw `MetaException` prefixed with `Access denied: ...`. This prevents HiveServer2 from masking authorization failures as confusing `Table not found` / `Database not found` compilation errors and provides clear permission denied feedback to clients.
  - When set to `true`, zero-information-disclosure masking is preserved: unauthorized accesses throw `NoSuchObjectException`, concealing the existence of protected objects.

- **Persistent On-Disk User Group Cache (`security.group-disk-cache.*`)**:
  - Implemented an embedded JSON-based on-disk user group cache for instant zero-latency cold starts and resilience against Active Directory / LDAP outages.
  - Configuration properties: `security.group-disk-cache.enabled` (default `false`), `security.group-disk-cache.path` (path to cache JSON file), `security.group-disk-cache.entry-ttl-seconds` (entry TTL, default 86400 / 24h), `security.group-disk-cache.persist-interval-seconds` (background flush interval, default 60s), and `security.group-disk-cache.persist-on-shutdown` (atomic save on graceful shutdown, default `true`).
  - **Instant Cold Start**: preloads cached user-group mappings from disk upon proxy startup, eliminating synchronous round-trips to AD/LDAP domain controllers and initial connection latency.
  - **Serve-Stale Fallback**: when directory services (AD/LDAP) are unreachable or fail, the proxy transparently serves last-known groups from disk instead of rejecting requests.
  - **Atomic Persistence**: safely writes updates via `.tmp` staging file and `AtomicMove` (with fallback to `REPLACE_EXISTING`), preventing data corruption across unexpected process crashes.
  - Unified resolution pipeline via `UserGroupResolver`, seamlessly integrated into `ImpersonationResolver` and `SetUgiHandler`.
  - Prometheus observability metrics: request counters (`hms_proxy_cache_requests_total{cache="group_disk",result="hit|miss"}`), disk flush tracking (`hms_proxy_cache_refreshes_total{cache="group_disk",status="success|error"}`), and cache size gauge (`hms_proxy_cache_entries{cache="group_disk"}`).

- **Distributed ZooKeeper Metadata Cache Invalidation (`routing.cache.distributed-invalidation.*`)**:
  - Implemented cross-replica cache invalidation synchronization for metadata caches (`TableMetadataCache`, `PartitionMetadataCache`, `DatabaseMetadataCache`) in multi-instance `hms-proxy` deployments behind load balancers.
  - Supports `NONE` (local JVM-only invalidation) and `ZOOKEEPER` (`DistributedCacheInvalidationMode`) modes.
  - When DDL mutations (`alter_table*`, `drop_table*`, `truncate_table*`, `drop_database`) execute on any proxy replica, a compact binary invalidation event (`CacheInvalidationEvent`) is published to ZooKeeper under `routing.cache.distributed-invalidation.base-path` (default `/hms-proxy-cache-invalidation`).
  - All `hms-proxy` replicas monitor events in real-time via Apache Curator `PathChildrenCache` and instantly evict cached entries for the affected tables, partitions, and databases.
  - **Echo Suppression**: Self-published events are filtered out based on unique `instance-id`.
  - **Fail-Safe Protection on Split-Brain / ZooKeeper Outage**: Automatically flushes all local metadata caches whenever the ZooKeeper connection transitions to `LOST` or `SUSPENDED`, preventing isolated nodes from serving stale schemas.
  - **Background Retention Sweep**: Periodic cleaner (`purge-interval-ms`) removes expired event znodes older than the retention window (`event-retention-ms`, default 5 minutes).
  - Connection string fallback to `synthetic-read-lock.store.zookeeper.connect-string` when invalidation `connect-string` is not explicitly set.
  - Added Prometheus metrics: `hms_proxy_cache_invalidation_events_published_total`, `hms_proxy_cache_invalidation_events_received_total`, and `hms_proxy_cache_invalidation_errors_total`.

- **Table Constraints Routing & Externalization**:
  - Implemented dedicated `TableConstraintsHandler` covering all Hive Metastore table constraint RPCs:
    `get_primary_keys` (`PrimaryKeysRequest`), `get_foreign_keys` (`ForeignKeysRequest`), `get_unique_constraints` (`UniqueConstraintsRequest`), `get_not_null_constraints` (`NotNullConstraintsRequest`), `get_default_constraints` (`DefaultConstraintsRequest`), `get_check_constraints` (`CheckConstraintsRequest`), and `get_all_table_constraints` (`AllTableConstraintsRequest`).
  - Supports target database and catalog extraction from constraint request objects (including dual lookup by `foreign_db_name` / `parent_db_name` in `ForeignKeysRequest`), schema name internalization for backend dispatch, and transparent externalization of database names in responses (`table_db`, `fktable_db`, `pktable_db`).
- **Optimization and fast-fail for Hive placeholder table (`_dummy_database._dummy_table`)**:
  - In adherence to project architecture rules (`AGENTS.md`), placeholder knowledge is strictly encapsulated in `HivePlaceholderNamespace`.
  - Metadata requests targeting the dummy placeholder table (`get_table_req`, `get_table`, `get_database`) now fail fast with `NoSuchObjectException` directly at the proxy layer without dispatching network calls to backend metastores.
  - In `RoutingMetaStoreProxy`, placeholder `NoSuchObjectException`s are logged cleanly at `DEBUG` level rather than `WARN` with full stack traces in `client-error/proxy-error`, and error registration in metrics (`markError()`) is bypassed.

- **Hard mapping of unprefixed databases to remote catalogs (`catalog.<name>.unprefixed-databases`)**:
  - Exposes designated databases from a remote catalog directly into the federated namespace without any catalog prefix (e.g. `beemetrics` instead of `remote__beemetrics`).
  - If a database with the same name exists in the default catalog (`default-catalog`), the remote database automatically shadows (replaces) it in `get_all_databases` and `get_databases`.
  - All read, write, and DDL operations (`get_database`, `get_table`, `get_partitions`, `create_table`, Iceberg REST write gate, and locking) route transparently to the remote catalog.
  - Strict validation at startup: wildcards (`*`, `%`, `?`) are rejected, configuration on `default-catalog` is prohibited, and database collisions across remote catalogs are blocked.
- **Dynamic runtime configuration reload without service restart (`ConfigReloadManager`)**:
  - Automatic configuration file polling on a configurable interval (`config.reload.poll-interval-seconds`, defaults to 5 seconds; set to `0` to disable).
  - SIGHUP signal support (`kill -HUP <pid>`) for instant configuration reloading.
  - Safe Reload: syntax or validation errors in updated files are logged in detail while the proxy keeps running safely on its existing configuration.
  - Live atomic reconfiguration of `CatalogRouter` and `FederationLayer` accompanied by cache invalidation across `DatabaseListCache`, `DatabaseMetadataCache`, `TableMetadataCache`, and `PartitionMetadataCache`.
- **Smoke testing for unprefixed databases and dynamic reload**:
  - Added standalone test script `smoke-stand/run-unprefixed-db-and-reload-smoke.sh` for Docker stand covering unprefixed database routing, default-catalog database shadowing, DDL operations, Safe Reload on invalid configuration via `SIGHUP`, and configuration restore.
  - Added `--scenario unprefixed` to `scripts/run-real-installation-smoke.sh` (with automatic execution in `--scenario all` when `HMS_SMOKE_UNPREFIXED_DB` is set).
  - Added `HMS_SMOKE_UNPREFIXED_*` configuration variables to `scripts/hms-real-installation-smoke.{simple,kerberos}.env.example`.

- **Unknown configuration property validation and structured startup logging**:
  - **Unknown property detection and fail-fast with typo suggestions**:
    - Introduced strict property access tracking in `PropertyReader` and unconsumed property key detection in `ProxyConfigLoader`.
    - Boot-time typo detection powered by Levenshtein distance: misspelled properties (e.g. `server.ports=9083` or `catalog.main.access_mode=READ_ONLY`) fail fast at startup with helpful suggestions (*"Unrecognized configuration property: 'server.ports' (did you mean 'server.port'?)"*), preventing silent fallback to defaults.
    - Added `config.strict-validation` (defaults to `true`). When set to `false`, unrecognized properties emit a `WARN` log instead of failing proxy startup.
    - Full support for open-ended and dynamic Hadoop/Hive prefixes (`backend.conf.*`, `catalog.<name>.conf.*`, `security.front-door-conf.*`, `catalog.<name>.expose-table-patterns.*`, `rate-limit.source-cidr.*`).
    - Added compatibility aliases `routing.cache.table-metadata.*` and `routing.cache.partition-metadata.*` alongside `routing.table-metadata-cache.*` and `routing.partition-metadata-cache.*`, as well as `catalog.<name>.standalone-metastore-jar` (for `catalog.<name>.backend-standalone-metastore-jar`) and `security.outbound-*` (`security.outbound-principal`, `security.outbound-keytab` for `security.client-*`).
  - **Structured effective configuration logging (`ProxyConfigLogger`)**:
    - Emits a clean, tree-structured summary of the effective runtime configuration at `INFO` level during startup: primary and additional listeners, security modes, thread pools, socket timeouts, TCP keepalive, per-catalog settings (access modes, exposure rules, session pools, quotas, fallback), REST catalog, management HTTP, resilience sub-systems (caches, adaptive timeouts, circuit breaker, background refresh), Rate Limiting, Ranger, and DDL guards.
    - Automatic secret masking: values for sensitive configuration keys containing `password`, `secret`, `credential`, `token`, `private`, or `keytab-password` are rendered as `******` to prevent leakage into log streams.
- **Metastore utility and configuration RPC localization (Group 1: Introspection & Validation)**:
  - **`getMetaConf(key)` and `setMetaConf(key, value)`**:
    - Handled locally in the proxy layer via `CompatibilityHandler` and `MetastoreCompatibility`.
    - `setMetaConf` maintains session configuration in an isolated per-connection client state (`ClientRequestContext`), eliminating shared connection mutations in the backend connection pool and preventing `requires explicit namespace ownership` errors in multi-catalog deployments.
    - Strictly validates value types using `MetastoreConf.ConfVars.validate(...)` and adheres to metastore session configuration whitelists (`metaVars`).
    - `getMetaConf` resolves the value from the client connection session, the default catalog's configuration (`hiveConf`), or metastore defaults, completely avoiding remote network calls to HMS.
  - **`partition_name_has_valid_characters(part_vals, throw_exception)`**:
    - Fully handled in-memory via `MetaStoreUtils.partitionNameHasValidCharacters` / `validatePartitionNameCharacters` honoring the `whitelist.pattern` configured on the default catalog.
  - **`get_metastore_db_uuid()`**:
    - Resolved on the initial call to `defaultBackend` (with a deterministic proxy UUID fallback if the backend fails) and cached in an `AtomicReference<String>`, instantaneously serving subsequent requests from Spark and other analytical engines without roundtrip latency.
  - **`flushCache()`**:
    - Purges all internal in-memory caches within `hms-proxy`: `ConfigValueCache`, `DatabaseListCache`, `DatabaseMetadataCache`, `TableMetadataCache`, `PartitionMetadataCache`, and the negative cache in `IcebergTablePointerGuard`.
    - Dispatches a best-effort `flushCache()` call to the default backend without throwing client errors on backend failure.
- **Cross-DC & WAN Resilience suite**:
  - **Lenient Startup (`catalog.<name>.startup-mode=STRICT|LENIENT`)**:
    - Enables hms-proxy to start up cleanly and serve traffic even when remote or secondary metastore backends are temporarily unreachable at boot time.
    - Metastore sessions for lenient catalogs connect lazily on the first request or upon connectivity recovery.
    - The default catalog (`routing.default-catalog`) strictly enforces `STRICT` mode, preventing startup without the primary metastore.
  - **Granular Readiness Probing in `/readyz` (`catalog.<name>.required-for-readiness`, `management.readyz.require-all-catalogs`)**:
    - The `/readyz` health probe differentiates critical from non-critical catalogs: outages of secondary catalogs with `required-for-readiness=false` return HTTP 200 `{"status":"ready"}`, keeping the local proxy instance in rotation on the local load balancer.
    - The JSON payload reports `"requiredForReadiness": true|false` per catalog, and the aggregate `"backendConnectivity"` flag evaluates only required catalogs.
    - Added global switch `management.readyz.require-all-catalogs=false` to ignore non-default catalog outages in readiness checks when desired.
  - **Table & Partition Metadata Caches (`routing.cache.table-metadata.*`, `routing.cache.partition-metadata.*`)**:
    - Implemented high-performance, thread-safe in-memory caches for table (`get_table`) and partition (`get_partition*`, `get_part_specs*`) metadata to slash WAN latency across distributed datacenters.
    - Protected with SingleFlight request coalescing to eliminate cache stampedes and LRU eviction.
    - Always serves defensive deep copies (`ThriftReflectionCache.deepCopy`) to prevent in-memory mutation by client threads.
    - Automatically invalidated on DDL mutations (`alter_table*`, `drop_table*`, `truncate_table*`).
  - **Serve-Stale-on-Error Mode (`routing.cache.serve-stale-on-error`, `stale-grace-period-ms`)**:
    - When backends across WAN links suffer transient transport, socket, or timeout failures, expired cache entries are transparently served during the configurable grace period (`stale-grace-period-ms`, default 5 minutes), maintaining read availability for clients.
  - **WAN Concurrency Governor (`catalog.<name>.max-concurrent-calls`, `concurrency-timeout-ms`)**:
    - Protects inter-datacenter WAN bandwidth and metastore backend resources via fair semaphore bounds on concurrent in-flight RPCs per catalog.
    - Queued requests wait up to `concurrency-timeout-ms` before failing fast with an informative `MetaException`.
  - **Catalog Shadow / Replica Fallback (`catalog.<name>.fallback-catalog`, `fallback-on-outage`)**:
    - Transparently falls back read-only RPCs to a local shadow replica catalog (`fallback-catalog`) when the primary catalog experiences an outage or trip in circuit breaker.
    - Mutating operations (`mutating=true`) are strictly barred from falling back, preventing split-brain states and covert writes to read replicas.
    - Exposed Prometheus metric `hms_proxy_catalog_fallback_total{primary_catalog,fallback_catalog,method}`.
  - **End-to-End Cross-DC Smoke Testing on Docker Stand (`smoke-stand/run-cross-dc-resilience-smoke.sh`)**:
    - Introduced an automated test suite verifying table and partition metadata caching (hit/miss), automatic DDL invalidation upon `alter_table`, serve-stale-on-error during simulated remote metastore outages, granular `/readyz` probing (HTTP 200 during non-critical outages), shadow fallback with split-brain mutation rejection, and lenient startup with secondary backends offline.
    - Added `alter_table` command to `HmsMetastoreSmokeCli` tool for testing DDL table mutations.
    - Added standalone configuration profile `smoke-stand/proxy/hms-proxy-cross-dc.properties` and made `entrypoint.sh` wait conditional via `WAIT_FOR_APACHE`.

### Fixed

- **Table listing errors on unauthorized or hidden databases (`NoSuchObjectException` in `get_all_tables`)**:
  - Previously, when a client requested a list of tables (`get_all_tables`, `get_tables`, `get_tables_by_type`, `get_table_objects_by_name`, `get_materialized_views_for_rewriting`, `get_tables_req`, `get_tables_ext`, etc.) in a database to which the user had no access (Ranger/authorizer) or which was hidden by `FederationLayer`, the proxy threw `NoSuchObjectException`.
  - Because the Hive Metastore Thrift IDL does not declare `NoSuchObjectException` for table listing RPCs (their Thrift signatures only declare `MetaException`), Apache Thrift wrapped the exception into a fatal `TApplicationException: Internal error processing get_all_tables`, breaking clients (DataGrip, Beeline, HiveServer2, BI tools).
  - In `RoutingHandler`, `GetTablesReqHandler`, and `GetTablesExtHandler`, added database accessibility checks via `RoutingSupport.isDatabaseAccessible`: if the database is inaccessible or hidden for the caller, the proxy immediately returns an empty list (`Collections.emptyList()` / empty `GetTablesResult`), matching canonical Apache Hive Metastore behavior and preventing client crashes.
- **Ranger policy engine ConcurrentModificationException protection (`RangerMetadataAuthorizer`)**:
  - In Ranger SDK 2.5.0, background `PolicyRefresher` thread mutates internal policy repository collections, which under concurrent access evaluation from client worker threads could cause `ConcurrentModificationException` in `RangerPolicyEvaluator` / `RangerDefaultPolicyEvaluator.isMatch`.
  - In `RangerMetadataAuthorizer`, access evaluation is now wrapped in `evaluateAccessWithRetry`: on `ConcurrentModificationException`, it yields execution (`Thread.yield()`) and performs a single retry.
  - On persistent failure, a safe read fallback (`fail-open` with `WARN` logging) ensures client sessions are not terminated abruptly.
- **Disable Ranger roles polling and suppress error logs for Ranger 1.x / HDP 3.1 (`ranger.roles.enabled`)**:
  - Eliminated hundreds of `ERROR RangerAdminRESTClient: Error getting Roles; exception: ... response: 404` messages per hour when connecting to older Apache Ranger versions (such as Ranger 1.x in HDP 3.1.0) where the REST API endpoint `/service/roles/download/{serviceName}` does not exist.
  - Added configuration flag `ranger.roles.enabled` (global) and `catalog.<name>.ranger.roles.enabled` (per-catalog), defaulting to `true`. When set to `false`, the proxy configures the Ranger plugin with `NoOpRolesRangerAdminClient`, completely eliminating unnecessary HTTP requests for roles.
  - Elevated logger level for `org.apache.ranger.admin.client.RangerAdminRESTClient` to `FATAL` in `log4j.properties`, guaranteeing clean logs even when roles polling remains active against older Ranger deployments.
- **Delegation Token session resilience and service signature matching (`metastore.token.signature`)**:
  - Resolved `Unable to open isolated backend metastore client for catalog <catalog> with delegation token for user '<user>'` error that caused Spark applications (`HiveDelegationTokenProvider`) and other clients to fail during delegation token acquisition and fail in YARN with `GSSException: No valid credentials provided (Failed to find any Kerberos tgt)`:
    1. **Automatic Fallback to direct Kerberos connection in `BackendRuntime`**: When opening an impersonation session with an acquired delegation token (`sessionFactory.openImpersonating(..., delegationToken)`) fails, the proxy logs a `WARN` event and automatically falls back to a direct Kerberos connection (via the proxy keytab with `loginUserFromKeytabAndReturnUGI` followed by `set_ugi(userName, groupNames)`), preventing request crashes when backend HMS encounters SASL DIGEST-MD5 errors.
    2. **Token service signature matching (`metastore.token.signature` / `hive.metastore.token.signature`)**: In `IsolatedMetastoreClient` and `BackendInvocationSession`, when decoding delegation tokens from URL strings, the token service name is now explicitly set to match the configured token signature (`token.setService(...)`). This ensures reliable token lookup by `DelegationTokenSelector` in `HiveMetaStoreClient` and prevents spurious Kerberos GSSAPI fallback when a signature is configured.

- **Active Directory / LDAP group authorization in Apache Ranger (AD/LDAP Group Resolution & Matching)**:
  - Fixed an issue where Apache Ranger policies based on user groups were not evaluated properly for Kerberos-authenticated clients or during `set_ugi` calls:
    1. **Server-side group resolution for Kerberos clients**: In `ImpersonationResolver`, user groups for authenticated clients (`remoteUser != null`) no longer default to an empty list — they are now automatically resolved via the Hadoop group mapping service (`UserGroupInformation.createRemoteUser(userName).getGroupNames()`).
    2. **Group backfill on `set_ugi`**: In `SetUgiHandler` and `ImpersonationResolver`, when `set_ugi(user, [])` is received with an empty group list, the proxy transparently resolves user group memberships via Hadoop UGI.
    3. **Case-insensitive & Distinguished Name (DN) normalization for Ranger**: The Apache Ranger policy engine is case-sensitive and typically configures group names in lowercase (`sales`, `domain users`), whereas Active Directory / LDAP returns groups in mixed-case format (MixedCase) or as full DNs (`CN=Sales,OU=Groups,DC=example,DC=com`). `RangerMetadataAuthorizer` now normalizes group names (extracting CN from DN and injecting lowercase variations `toLowerCase(Locale.ROOT)`), ensuring accurate policy matching regardless of case and directory format.
    4. **Group mapping configuration propagation (`security.front-door-conf.*`)**: In `FrontDoorSecurity`, front-door configuration properties (including `hadoop.security.group.mapping`) are now installed into the process-wide UGI configuration even when `security.mode=NONE`.

- **Primary & Foreign Keys constraint RPC routing (`get_primary_keys`, `get_foreign_keys`, etc.)**:
  - Fixed `MetaException: Operation get_primary_keys requires explicit namespace ownership...` error that occurred when HiveServer2 / Qlik queried table constraint metadata for tables belonging to secondary federated catalogs.
  - All constraint methods now accurately route to the table's owning catalog backend, and response structures (`SQLPrimaryKey`, `SQLForeignKey`, etc.) return properly externalized database names.
- **Log noise and false metric error suppression for `_dummy_database._dummy_table`**:
  - Eliminated tens of thousands of noisy `WARN client-error/proxy-error` log events with `NoSuchObjectException` stack traces caused by regular HiveServer2 calls on `_dummy_database._dummy_table`.
  - Such requests are handled directly by the proxy, logged at `DEBUG` level, and no longer skew error counters in observability metrics.

- **ODBC dot-separated database prefix and name normalization in `CatalogRouter` (Qlik, Simba/Cloudera ODBC)**:
  - Fixed query routing to remote catalogs when ODBC clients (notably Qlik via Cloudera/Simba ODBC) query metadata where HiveServer2 replaces underscores `_` in patterns and qualifiers with dots `.` (`MetadataOperation.convertPattern`), resulting in names like `bt..acp.clc` or patterns like `@hive#bt..acp.clc`.
  - Added catalog double-dot prefix recognition (`<catalog>..`) in `CatalogRouter.normalizeExternalDbName`, canonicalizing it to `<catalog>__`.
  - Updated `CatalogRouter.resolveDatabase` and `resolvePattern` to handle dot-separated catalog prefixes and convert dots back to underscores in the internal backend database name (`acp.clc` -> `acp_clc`) for exact names (containing no `*` or `%` wildcards).
  - This prevents misrouting such requests to `defaultCatalog` (where the database does not exist) and eliminates `Database does not exist` errors during metadata discovery.
- **Hive 4 catalog request wrappers and namespace conflict resolution (Hive 4 Catalog Wrappers)**:
  - **`GetTableRequest` / `GetPartitionRequest` in `FederationLayer`**: Fixed false catalog conflict error (`Catalog 'hive' conflicts with namespace '...' owned by catalog '...'`) occurring when Hive 4 clients access remote federated tables (e.g., `bt__sales.orders`), where `HiveMetaStoreClient` automatically injects `catName = "hive"` (or configured `defaultCatalog`) into all request objects. The client default catalog no longer conflicts with a qualified remote catalog schema.
  - **`GetDatabaseObjectsRequest` and `GetDatabaseRequest` in `Hive4FrontendBridge`**: Added support for explicit `catalogName` in Hive 4 request objects. Requests targeting remote catalogs have their database names prefixed with the catalog name, while default catalog/hive requests preserve proper multi-catalog fanout.
  - **Leading wildcard patterns with catalog framing in `CatalogRouter`**: Fixed leak of `@hive#` framing in `backendDatabasePattern` when pattern queries begin with a wildcard (e.g., `SHOW DATABASES LIKE '*sales*'`, received as `@hive#*sales*`). The pattern is now properly normalized to `*sales*` before being forwarded to the remote metastore.
- **Fix Hive pattern matching in `CatalogRouter` for ODBC/JDBC clients (Qlik, Simba ODBC)**:
  - Fixed an issue in `CatalogRouter.compileHivePattern` where ODBC clients (notably Qlik via Simba ODBC) failed to see schemas and tables containing underscores `_` in their names (e.g. `edo_reporting_dm`, `domain_edo_beedocs_dm`, `bt__crm`).
  - When processing SQL LIKE requests from drivers, HiveServer2 (`MetadataOperation.convertPattern`) translates single-character wildcards `_` into dots `.` (regex single-character wildcard). Previously, `compileHivePattern` escaped `.` as a literal dot `\.`, which caused post-filtering in `matchesHivePattern` to purge all schemas and tables matching the pattern.
  - The `.` character in `compileHivePattern` is now retained as an unescaped regex single-character wildcard `.` (matching native Hive Metastore `ObjectStore` behavior), enabling proper matching of dot-separated patterns against underscore-containing schema and table names.
- **Database pattern translation in fanout queries for remote catalogs (get_databases / get_table_meta)**:
  - Fixed an issue where queries like `SHOW DATABASES`, `SHOW DATABASES LIKE 'remote*'`, `SHOW DATABASES LIKE 'remote_%'`, or schema filtering in JDBC/Beeline/DBeaver failed to return remote catalog schemas (while Spark displayed them correctly).
  - Added support for Hive 3 catalog transport framing (`@<catalog>#`, `@<catalog>#*`, `@<catalog>#!`, `@<catalog>#<pattern>`):
    - Added `normalizeDatabasePattern` method to `CatalogRouter` to correctly extract the clean database pattern and normalize `@<catalog>#` (used by Hive 3 to query all databases in a catalog) into `*`;
    - Enabled Hive framing normalization in `canMatchRemoteCatalogs` so that `SHOW DATABASES` calls (transmitting `get_databases("@hive#")`) properly trigger fanout across all attached catalogs;
    - Ensured `backendDatabasePattern` forwards `*` to remote backends for general patterns (`*`, `@hive#`) without leaking the local Hive 3 `@hive#` framing to the remote metastore;
    - Strips the catalog prefix for remote catalogs (e.g., `titanium__sales*` translates to `sales*`);
    - Translates catalog-level wildcard prefixes (`titanium*`, `titanium_*`, `titanium%`) to `*` (or the corresponding remainder) for the remote metastore, since remote schemas are stored without the catalog prefix;
    - Skips backends that cannot possibly match the specified pattern during fanout, reducing backend network load.
  - Updated `GetDatabasesHandler` and `GetTableMetaHandler` to query backends with translated patterns and apply post-filtering against the normalized client pattern via `CatalogRouter.matchesHivePattern` (supporting `*`, `%`, `|`, `.*`, and case-insensitivity).
- **Local processing of namespaceless partition syntax RPCs (partition_name_to_spec / partition_name_to_vals)**:
  - Fixed `MetaException("Operation partition_name_to_spec requires explicit namespace ownership for deterministic routing...")` occurring in multi-catalog deployments when using Apache Airflow macros like `macros.hive.max_partition(metastore_conn_id="hive_metastore", schema="...", table="...", field="...")` or direct client partition parsing RPCs.
  - Handled `partition_name_to_spec` and `partition_name_to_vals` locally in proxy memory via `Warehouse.makeSpecFromName` with zero network latency and without consuming metastore backend connections, while retaining registration in `AdminIntrospectionOps` under `Policy.NAMESPACELESS_VALIDATION`.
- **In-memory caching of get_config_value and impersonation timeout elimination**:
  - Resolved `Timed out waiting for impersonation session for user '...' in catalog '...' after 30000 ms` caused by concurrent client bursts of `get_config_value`. Metastore configuration is caller-independent, so `CompatibilityHandler` now forwards `get_config_value` through the default catalog's shared session pool (`impersonation = null`), preventing queueing and pool exhaustion in per-user impersonation pools.
  - Introduced thread-safe `ConfigValueCache` with single-flight deduplication across concurrent queries for the same property and negative caching (via sentinel) for properties absent in the backend metastore.
  - Configured via `routing.config-value-cache.ttl-ms` (or `ttl-seconds`, default 1 hour / 3,600,000 ms) and `routing.config-value-cache.max-entries` (default 1000 entries). Setting `ttl-ms=0` disables caching.
- **Partition location rewriting for external tables (External Table Location Rewrite)**:
  - Extended `ExternalTableLocationRewriter` to support partition mutations (`supports`: `add_partition*`, `alter_partition*`, `rename_partition*`).
  - Supported qualifying unqualified locations (`QUALIFY_UNQUALIFIED`) and rewriting client `source-default-fs` to catalog `targetDefaultFs` (`REWRITE_IF_SOURCE_DEFAULT_FS`) across `Partition` objects, `List<Partition>` collections, and request envelopes `AlterPartitionsRequest`, `AddPartitionsRequest`, `RenamePartitionRequest` (including dynamic classes from isolated ClassLoaders).
  - Wired `ExternalTableLocationRewriter` into `AlterPartitionsReqHandler`, `AddPartitionsReqHandler`, and `RenamePartitionHandler` prior to dispatching requests to backends, and added full internalization of `dbName`, `catName`, `validWriteIdList`, and nested partition database names in `AlterPartitionsReqHandler`.
- **Routing and safety enforcement for exchange_partition, rename_partition, and create_table_req**:
  - **`exchange_partition` and `exchange_partitions`**: Introduced dedicated `ExchangePartitionHandler` that independently resolves `source_db` and `dest_db` schemas, enforces single-catalog boundaries (rejecting cross-catalog partition exchange with `MetaException`), validates write permissions on read-only catalogs, internalizes both schema names, and invalidates the negative cache in `IcebergTablePointerGuard` for both tables.
  - **`rename_partition` and `rename_partition_req`**: Unified in `RenamePartitionHandler` with enforcement preventing ACID transactional partition renames on non-default catalogs, rewriting of `validWriteIdList` and `catName`, internalizing `new_part.dbName`, and invalidating the Iceberg negative cache.
  - **`create_table_req`**: Enhanced `CreateTableReqHandler` to forbid transactional (`transactional=true`) tables on non-default catalogs, connected `ExternalTableLocationRewriter` (with support for isolated Table classes), and internalized both `fktable_db` and `pktable_db` with single-catalog constraint checks.
  - **`get_all_table_constraints`**: Added externalization of parent database schema (`pktable_db`) for foreign keys (`SQLForeignKey`) in `GetAllTableConstraintsHandler`.
  - **`drop_table`**: Added cache invalidation in `IcebergTablePointerGuard` in `DropTableHandler` upon successful table drop.
  - **`ThriftReflectionCache.deepCopy`**: Added reflection-based fallback to handle objects from isolated ClassLoaders safely without relying on a shared `TBase` interface.
- **Cross-schema table rename and move (ALTER TABLE ... RENAME TO)**:
  - Fixed an issue where renaming/moving a table to another database schema (`ALTER TABLE {stg_db}.{table_name} RENAME TO {tgt_db}.{table_name}`) failed to relocate the table, leaving it in the source database `stg_db`.
  - Previously, `alter_table_req` internalized the entire request using the source table's namespace (`sourceNamespace`), causing `table.setDbName(...)` to unconditionally overwrite the target database with the source database, turning the operation into a no-op intra-schema rename.
  - Introduced unified `AlterTableHandler` handling `alter_table_req`, `alter_table`, `alter_table_with_environment_context`, and `alter_table_with_cascade`. The handler independently resolves `sourceNamespace` and `targetNamespace`, enforces single-catalog boundaries (rejecting cross-catalog moves with `InvalidOperationException`), validates catalog permissions, preserves the internalized target database on the routed table object, and coordinates with `ExternalTableLocationRewriter` and `IcebergTablePointerGuard`.
- **Preserve null partNames in TRUNCATE TABLE**:
  - Fixed coercion of `partNames = null` into an empty list `List.of()` in `TruncateTableReqHandler`, `HortonworksFrontendBridge`, and `Hive4FrontendBridge`. Previously, when executing `TRUNCATE TABLE` without a `PARTITION (...)` spec (for unpartitioned tables or entire partitioned tables), the proxy sent an empty partition list `[]` instead of `null` to the backend. In Hive Metastore, passing an empty list means selecting 0 partitions to truncate, causing HMS to return success as a silent no-op without actually deleting data files from the table directory on HDFS.
- **Ranger table policy enforcement in get_table_meta**:
  - Added `support.metadataAuthorizer.isTableAllowed(...)` check in `GetTableMetaHandler` across `resolved`, `defaultNamespace`, and `fanout` dispatch paths, preventing metadata leakage of denied tables via the `get_table_meta` RPC.
- **Handled set_ugi under enabled impersonation**:
  - Avoided backend `fallback.invokeGlobal` call in `SetUgiHandler` when client impersonation is enabled (`security.impersonation-enabled=true`). Secure backends establish connections using delegation tokens and reject `set_ugi`, which previously resulted in `UndeclaredThrowableException`. `SetUgiHandler` now associates the UGI with the client connection and returns groups directly.
- **Eliminated race condition in Iceberg REST metrics test**:
  - Added polling await in `recordsRestRequestMetricsAndListenerInfo` (`IcebergRestEndpointIntegrationTest`) for asynchronous metrics recorded in the HTTP server thread pool's `finally` block, preventing intermittent test failures on busy GitHub Actions CI runners.
- **Unified HDP runtime version in routing test and eliminated ClassCastException**:
  - Replaced incorrect `HORTONWORKS_3_1_0_3_1_5_6150_1` profile with production `HORTONWORKS_3_1_0_3_1_0_78` in `alterTableRenamesTableAcrossSchemasWithHdpBackend` (`RoutingMetaStoreProxyNamespaceRoutingTest`), aligning the profile with the configured `HDP_JAR` (`hive-standalone-metastore-3.1.0.3.1.0.0-78.jar`).
  - Fixed a hidden `ClassCastException` in `IcebergTablePointerGuard` during `get_table` lookup caused by creating a redundant `MetastoreApiClassLoader` in the test mock instead of reusing the isolated backend class loader.
- **Eliminated fat.jar upload timeout in GitHub Actions release workflow**:
  - Migrated the release publication step in `_release-build.yml` from `softprops/action-gh-release@v2` to the official `gh release` CLI.
  - Resolves `Headers Timeout Error` and hanging asset uploads for large binary artifacts (`dist/*-fat.jar`, >130 MB) to the GitHub API on runners executing under Node 24.

### Added

- **Smoke testing for table and partition mutations, partition exchange, and location rewriting on stand**:
  - Added dedicated test runner `smoke-stand/run-partition-and-rename-smoke.sh` validating table and partition renames, partition exchange (`EXCHANGE PARTITION`), and external partition location rewriting (`ExternalTableLocationRewriter`) on Docker stand, including negative assertions for strict cross-catalog denial.
  - Extended `HmsMetastoreSmokeCli` tool with direct Thrift operations `rename_table`, `exchange_partition`, `rename_partition`, `add_partition`, `alter_partition`, `get_partition`, alongside `--partition-keys` and `--expect-error` options.
  - Added `EXCHANGE PARTITION` and external partition location assertions to SQL smoke runner `scripts/run-real-installation-smoke.sh` via Beeline (configurable with `HMS_SMOKE_SQL_RUN_EXCHANGE_PARTITION` and `HMS_SMOKE_SQL_RUN_EXTERNAL_PARTITION`).
- **Coverage for production HDP 3.1.0.0-78 in Thrift serialization and jar resolver tests**:
  - Added `hortonworks78TruncateTableReqSerializesResponse` test in `FrontendBridgeThriftSerializationTest` with constant `HDP_78_JAR`, verifying end-to-end binary Thrift protocol round-trip for production `FrontendProfile.HORTONWORKS_3_1_0_3_1_0_78`.
  - Added `backendJarResolverUsesHortonworksDefaultJar` unit test in `MetastoreRuntimeJarResolverTest`, validating default jar path resolution for production `MetastoreRuntimeProfile.HORTONWORKS_3_1_0_3_1_0_78`.
- **Automatic View Reference Rewriting for Spark and Federated Catalogs**:
  - Enabled automatic view SQL rewriting by default (`federation.view-text-rewrite.mode=REWRITE`, `preserve-original-text=false`), ensuring catalog prefixes (e.g. `hdp__inrs_dds.inwhs_transaction`) are automatically prepended when clients access views through catalog prefixes.
  - Supported rewriting both `viewExpandedText` and client-facing `viewOriginalText`, preventing table resolution failures in Spark applications (such as Spark queries on cluster Titanium failing to find tables located on the remote HDP backend `ns-etl`).
  - Added rewriting of Spark view properties (`view.default.database` and `view.catalogAndNamespace.part.X`) in table parameters (`Table.parameters`), keeping Spark Catalyst table resolution context consistent with the proxy catalog namespace.
  - Extended view detection (`isViewLike`) to recognize `tableType="VIEW"` and tables containing view SQL text without explicit `VIRTUAL_VIEW` types.
  - Added qualification of unqualified tables in `SqlReferenceScanner` (`FROM table` -> `FROM catalog__db.table`) while properly preserving CTE names declared in `WITH ... AS (...)`.
- **Batch Operations, Constraints, and Extended RPCs for Hive 4 and HDP**:
  - `get_table_objects_by_name_req`: supported batch table fetching by name list via `GetTablesRequest` with database internalization, exposure filtering, and table externalization in `GetTablesResult`; supported on Hive 4 and Hortonworks front doors as well as Apache, Hortonworks, and Hive 4 backends.
  - `create_table_req`: end-to-end table creation routing via `CreateTableRequest` for Hive 4 and HDP 6150 backends, preserving concurrent `EnvironmentContext` and all table constraints (primary keys, foreign keys, unique, not null, default, check constraints) with database internalization; graceful fallback to `create_table_with_constraints` / `create_table_with_environment_context` for Apache 3.1.3.
  - `get_all_table_constraints`: fetches all table constraints via `AllTableConstraintsRequest` -> `AllTableConstraintsResponse` natively for Hive 4, and via fallback aggregation of 6 legacy constraint RPCs (`get_primary_keys`, `get_foreign_keys`, `get_unique_constraints`, `get_not_null_constraints`, `get_default_constraints`, `get_check_constraints`) for Apache 3.1.3 and HDP backends with database externalization across all returned constraints.
  - `delete_column_statistics_req`: supported column statistics deletion across tables and partitions via `DeleteColumnStatisticsRequest` routed to Hive 4 with fallback to `delete_table_column_statistics` / `delete_partition_column_statistics` for legacy backends.
  - `get_max_allocated_table_write_id`: retrieves the maximum allocated table write ID via `MaxAllocatedTableWriteIdRequest` -> `MaxAllocatedTableWriteIdResponse` for Hive 4 transaction planning, with graceful fallback to `maxWriteId=0` for non-Hive 4 backends.
  - `append_partition_req`: supported appending partition by values or by string name via `AppendPartitionRequest` on the Hive 4 front door.
  - `drop_partition_req`: fixed partition drop handling by string `partName` (when `partVals` is empty) on the Hive 4 front door.
  - Fixed column statistics deletion signatures on the Hive 4 front door: `delete_table_column_statistics` (4 arguments: `db, tbl, col, engine`) and `delete_partition_column_statistics` (5 arguments: `db, tbl, part, col, engine`).
- **End-to-End Optimizations and Partition Reading RPCs for Hive 4 and HDP**:
  - `get_table_req`: preserves embedded column statistics (`Table.colStats`), validity flags (`isStatsCompliant=true`), client capabilities (`capabilities`), and transactional state (`validWriteIdList`) when routing to Hive 4 backends, returning responses in the caller's ClassLoader without dropping fields; provides automatic graceful fallback to Apache 3.1.3 `get_table_req` or positional `get_table` for legacy backends.
  - Supported structured partition read calls in Hive 4:
    - `get_partition_req` (`GetPartitionRequest` -> `GetPartitionResponse`) with fallback to `get_partition`.
    - `get_partitions_req` (`PartitionsRequest` -> `PartitionsResponse`), preserving parameter key patterns (`includeParamKeyPattern`, `excludeParamKeyPattern`), `skipColumnSchemaForPartition`, `validWriteIdList`, and fallback to `get_partitions`.
    - `get_partitions_by_names_req` (`GetPartitionsByNamesRequest` -> `GetPartitionsByNamesResult`), preserving `get_col_stats` and embedded column stats in partitions (supported in Hive 4 and HDP 6150) with fallback to `get_partitions_by_names`.
    - `get_partitions_by_filter_req` (`GetPartitionsByFilterRequest` -> `List<Partition>`), preserving `skipColumnSchemaForPartition`, `validWriteIdList`, and fallback to `get_partitions_by_filter`.
  - Implemented return value ClassLoader resolution (`resolveReturnClassLoader`) in `IsolatedInvocationBridge` to guarantee Thrift structure integrity across isolated runtime bridges.
- **Partitioned Transactional Table Insert Smoke Test (`run-news-txn-smoke.sh`)**:
  - Added `smoke-stand/run-news-txn-smoke.sh` smoke script verifying end-to-end `INSERT INTO ... PARTITION (...) SELECT ... FROM ...` operations into partitioned ACID ORC tables from staging sources via HiveServer2 on the Docker stand.
- **Database Cache Background Auto-Refresh**:
  - Implemented `DatabaseCacheRefresher` coordinator performing proactive periodic background refreshing of `DatabaseListCache` and `DatabaseMetadataCache` (`get_database` / `get_database_req`), maintaining hot caches without backend query latency for clients.
  - Added configurable activity window (`activity-window-ms`, default 1 hour): background refreshes actively poll metastores only while client requests are observed, automatically going idle after inactivity.
  - Built-in fault tolerance: backend errors preserve existing cached entries without propagating failures to clients, recording errors in `result="failure"` metrics and warnings in logs.
  - Exported `hms_proxy_cache_refreshes_total{cache, catalog, result}` Prometheus metrics, added monitoring panels to Grafana Dashboard, and added `smoke-stand/run-database-cache-smoke.sh` scenario to Docker stand.
- **Apache Ranger Authorization & Shared Metadata Cache**:
  - Integrated Apache Ranger authorization plugin (`ranger-plugins-common` 2.5.0) to enforce database- and table-level access control directly at proxy Thrift RPC boundaries.
  - Added global shared metadata cache mode (`shared-across-users=true` for database lists and catalog metadata), enabling secure reuse of cached metastore objects across users filtered by Ranger policies.
  - Added Kerberos authentication support for Apache Ranger verification: generated user keytab files (`admin`, `alice`, `bob`, `eve`, `charlie`, `david`) in the Docker stand's KDC, added `smoke-stand/proxy/hms-proxy-ranger-kerberos.properties` configuration profile, and enabled Kerberized Ranger smoke runs by default.
  - Implemented Ranger policy verification smoke scenario in `scripts/run-real-installation-smoke.sh` (`--scenario ranger` and in `--scenario all`) supporting both simple and Kerberos authentication (`--keytab`, `--client-principal`).
  - Extended table-level policy granularity tests: hiding of forbidden tables (`secret_orders`) within permitted databases (`sales`) in `get_all_tables`, `get_tables` with pattern, and `get_table_meta`, plus strict `NoSuchObjectException` refusal on direct `get_table` calls.
  - Added group-based authorization verification: validating permissions for users `charlie` (in `sales` group) and `david` (in `finance` group).
  - Added unit tests in `RoutingMetaStoreProxyRangerTest` validating table-level denials within permitted databases and group-based access rules.
  - Exported Ranger and cache metrics to Prometheus, added monitoring panels to Grafana dashboard.
- **Kerberos Impersonation via Delegation Tokens**:
  - Implemented end-to-end impersonation: the proxy requests a delegation token (`get_delegation_token`) from the secured HMS backend and connects client sessions using SASL DIGEST-MD5 under `createProxyUser(user).doAs(...)`.
  - All HDFS filesystem objects (database directories, tables, partitions) are created with ownership belonging to the client request's actual user instead of the proxy service user.
- **JVM Memory Metrics**:
  - Added metrics for heap/non-heap memory usage, JVM memory pools, and direct buffer pools (`jvm_memory_used_bytes`, `jvm_memory_committed_bytes`, `jvm_buffer_pool_used_bytes`).
  - Added JVM resource monitoring section to the Grafana dashboard.
- **Java AST Index Tooling**:
  - Added `scripts/build-java-ast-index.sh` and `scripts/java-index-query.sh` based on `ast-grep` for fast structural search of classes, methods, and call hierarchies without context token overhead.
- **Fault Tolerance Documentation (`FAILOVER.en.md`)**:
  - Authored comprehensive guide detailing backend failure modes, timeouts, degraded reads, and failover recovery procedures.

### Changed

- **Russian Documentation Quality and Terminology Revision**:
  - Completed comprehensive linguistic audit across all Russian documentation files (`README.md`, `COMPATIBILITY.md`, `FAILOVER.md`, `SMOKE.md`, `smoke-stand/README.md`, `smoke-stand/TEST-MATRIX.md`, `capabilities.yaml`, `AGENTS.md`).
  - Eliminated literal calques and rough translations in favor of natural technical Russian.
  - Renamed the architectural section header from "Three pillars" to "Three key principles" ("Три ключевых принципа").
  - Replaced technical jargon, colloquialisms, and inconsistent informal phrasing with formal technical documentation terminology.
  - Corrected grammatical agreements, restored Russian typography ("ё"), eliminated duplicate explanations of `_dummy_database` in `README.md`, and unified tone across all guides.
- **Documentation Primary Locale**:
  - Russian documentation is now primary without language suffix (`README.md`, `CHANGELOG.md`, `COMPATIBILITY.md`, `FAILOVER.md`, `SMOKE.md`), while English versions use the `.en.md` suffix (`README.en.md`, `CHANGELOG.en.md`, etc.).
- **GUI Clients and Schema Pattern Documentation**:
  - Documented DBeaver, Hue, and DataGrip interoperability, HiveServer2 schema pattern translation mechanics, and the `schema_pattern` smoke scenario in `README.en.md`, `SMOKE.en.md`, `smoke-stand/README.en.md`, and `capabilities.yaml`.

### Fixed

- **Fix Smoke Stand Configuration and ACID Transactional Test Scenarios**:
  - Enabled statistics autogathering (`hive.stats.autogather=true`) in Hortonworks HiveServer2 (`smoke-stand/hs2-hdp/entrypoint.sh`), which previously masked failures in `StatsTask` (`set_aggr_stats_for` / `update_table_column_statistics_req`).
  - Lifted the `HMS_SMOKE_TRANSACTIONAL_SQL_FRONT_DOORS=hdp` restriction in `smoke-stand/env/sql.env` and `smoke-stand/env/sql-apache.env`: after preserving `writeId` and `validWriteIdList` in proxy bridges, transactional SQL tests with statistics collection now run against both `apache` and `hdp` front doors.
  - Added non-transactional and transactional `SELECT *` queries under active `DbTxnManager` to `scripts/run-real-installation-smoke.sh` and `smoke-stand/run-news-txn-smoke.sh` to verify `get_valid_write_ids` routing with empty table lists (`fullTableNames: []`), along with strict assertion checks for transactional query output markers (`txn_hdp_row_ok`, `txn_apache_row_ok`).
  - Added empty table list `get_valid_write_ids` validation to `HmsMetastoreSmokeCli` to test default-catalog transaction lifecycle routing.
  - Updated test matrix row C6 in `smoke-stand/TEST-MATRIX.md` and `TEST-MATRIX.en.md`.
- **Preserve Transactional Context and Pass-Through Extended Thrift Requests for HDP and Hive 4**:
  - Eliminated dropping of transactional state fields (`writeId`, `validWriteIdList`, `engine`) during request forwarding across frontend bridges `HortonworksFrontendBridge` and `Hive4FrontendBridge`:
    - `alter_table_req`: forwards `writeId`, `validWriteIdList`, and `environmentContext` to backends with Iceberg pointer safety via `IcebergTablePointerGuard` and graceful fallback to `alter_table_with_environment_context` for standard Apache 3.1.3 backends.
    - `alter_partitions_req`: forwards `writeId` and `validWriteIdList` with fallback to `alter_partitions_with_environment_context`.
    - `truncate_table_req`: preserves `writeId` and `validWriteIdList` with fallback to `truncate_table`.
    - `rename_partition_req`: forwards `validWriteIdList` with fallback to `rename_partition`.
    - `get_table_statistics_req` and `get_partitions_statistics_req`: internalizes qualified table names in `validWriteIdList` and externalizes response payloads without downcasting request objects to Apache 3.1.3 types.
    - `add_partitions_req`: routes with preserved `validWriteIdList` and fallback to `add_partitions_req(AddPartitionsRequest)`.
    - `add_write_notification_log_in_batch`: batch notification logging for Hive 4 backends with database internalization and catalog access validation.
  - Added automatic signature upgrades in `Hive4BackendAdapter` for positional methods supplying the default argument `engine = "hive"`:
    - `delete_table_column_statistics(db, tbl, col)` -> `delete_table_column_statistics(db, tbl, col, "hive")`.
    - `delete_partition_column_statistics(db, tbl, part, col)` -> `delete_partition_column_statistics(db, tbl, part, col, "hive")`.
  - Allowed `APACHE_4_1_0` backend runtime profile in `AddWriteNotificationLogHandler` alongside Hortonworks runtimes.
  - Registered operations `alter_table_req`, `alter_partitions_req`, `truncate_table_req`, `rename_partition_req`, `get_table_statistics_req`, `get_partitions_statistics_req`, `add_partitions_req`, `add_write_notification_log_in_batch` in `HmsOperationPolicy` access rules.
- **Preserve transactional write state (`writeId`, `validWriteIdList`) during column stats update (`set_aggr_stats_for`)**:
  - Fixed `MetaException: Cannot change stats state for a transactional table without providing the transactional write state for verification (new write ID -1, valid write IDs null)` when executing `INSERT INTO <acid_table>` in HiveServer2 during statistics gathering (`StatsTask`).
  - Previously, `set_aggr_stats_for` and `update_table_column_statistics_req` in `HortonworksFrontendBridge` and `Hive4FrontendBridge` were coerced into Apache Hive 3.1.3 `SetPartitionsStatsRequest`, which lacked `writeId` (field 3) and `validWriteIdList` (field 4) present in HDP 3.1.0 and Hive 4. Consequently, Thrift dropped these fields, causing the backend metastore to reject the update.
  - Introduced dedicated `SetAggrStatsForHandler` delegating via `support.invokeBackendNamed(backend, "set_aggr_stats_for", routedRequest)` without stripping vendor-specific fields.
  - Added rewriting of qualified table names in `validWriteIdList` (`<fullTableName>:<highWatermark>:<minOpenWriteId>:...`) within `NamespaceInternalizer` to replace client-facing database names with backend database names.
  - Added `set_aggr_stats_for(Object request)` to `HortonworksFrontendExtension` and `RoutingMetaStoreProxy`, and enabled argument conversion in `BackendInvocationSession.invokeByName` via `ThriftValueConverter` for non-isolated runtimes.
- **Routing `get_valid_write_ids` without namespace to default catalog**:
  - Fixed `MetaException: Operation get_valid_write_ids requires explicit namespace ownership...` on read queries (`SELECT`) executed under Hive ACID transaction manager (`DbTxnManager`).
  - HiveServer2 issues `get_valid_write_ids` with an empty table list (`fullTableNames: []`) for `SELECT` queries. Configured fallback for `get_valid_write_ids` to the default transactional backend (`Policy.TXN_AND_LOCK_LIFECYCLE`): requests lacking table namespace now safely route to the default catalog backend running `TxnHandler`, returning an empty write ID list successfully.
- **Database Cache Background Refresh Parameter Cascading**:
  - Fixed parsing of `activityWindowMs` and `intervalMs` in `LatencyRoutingConfigParser`: avoided integer division truncation to zero when inheriting default millisecond durations.
- **Stand Smoke Scripts Robustness**:
  - Fixed `get_database` output parsing markers in `smoke-stand/run-database-cache-smoke.sh` and `smoke-stand/run-ranger-shared-cache-smoke.sh`, safeguarded metric sum aggregation under `pipefail` on empty grep results, and added `--force-recreate` flag when restarting proxy container in Docker Compose.
- **HiveServer2 / JDBC Schema Pattern Routing (DBeaver, Hue)**:
  - Fixed an issue where default and remote catalog tables were hidden or timed out in metadata navigators of DBeaver, Hue, and DataGrip:
    - HiveServer2 translates unescaped underscores in LIKE patterns within `getTables` to dots (`convertSchemaPattern`), turning `dmp_raw` into `dmp.raw`. In `CatalogRouter.normalizeExternalDbName`, eliminated erroneous truncation of the prefix segment for unregistered catalog names (previously `dmp.raw` was mistakenly stripped down to `raw`).
    - Added `canMatchRemoteCatalogs(pattern)` check in `GetTableMetaHandler` and `GetDatabasesHandler`: patterns targeting solely the default catalog (e.g., `default`, `dmp.raw`) are routed directly to `defaultBackend()` instead of falling into expensive parallel fanout across remote backends, eliminating 3+ second latencies and timeouts when loading tables in DBeaver.
    - Added support for converted schema prefix patterns (including catalogs with underscores in their names) in `CatalogRouter.resolvePattern`.
    - Updated `GetTableMetaHandler` to dynamically externalize table metadata using each table's actual backend database name (`result.getDbName()`), ensuring correct database naming for wildcard queries like `catalog..*`.
- **Prevent Thrift User Context Leak**:
  - Bound `UserGroupInformation` in `set_ugi` to connection transport context (`ClientRequestContext.setConnectionUgi`), eliminating authentication context bleed across `TThreadPoolServer` worker threads.
- **Thrift RPC Exception Normalization**:
  - Unified and properly mapped infrastructure `TException` instances across all backend adapter invocation paths (both direct invocation and reflection).

---

## [v1.2.1] - 2026-09-01

### Added

- **Sliding Batch Cache Expiration**:
  - Implemented sliding batch expiration for database list and metadata caches to prevent stampede effects and smooth backend request spikes during concurrent periodic polling.
- **Synthetic Response for `refresh_privileges`**:
  - Added `routing.refresh-privileges.synthetic-success` configuration setting to quickly and safely respond to frequent privilege invalidation calls from HiveServer2/Ranger without burdening backends.
  - Supported `ttl-seconds` alias for cache time-to-live configuration options.
- **Release Notes Automation**:
  - Added `cliff.toml` configuration and `git-cliff` integration to generate release notes from git history automatically.

### Optimized

- **Single-Flight Coalescing & Fanout Acceleration**:
  - Implemented single-flight coalescing for concurrent identical metadata lookups, eliminating redundant backend RPC calls.
  - Accelerated parallel fanout listing queries (`get_all_databases`) across registered catalogs.

### Fixed

- Fixed `refresh_privileges` RPC routing and proper handling of `READ_ONLY` catalogs.

---

## [v1.2.0] - 2026-08-05

## 2026-08-05

### Tests & Verification

- **Full SQL Data Path Coverage**:
  - Covered data-moving and data-modifying operations on the live stand: `CTAS` (CREATE TABLE AS SELECT), `INSERT OVERWRITE`, `LOAD DATA`, and table conversion `managed <-> external` (matrix row C12).
- **`MSCK REPAIR TABLE` Coverage**:
  - Implemented smoke scenario verifying partition recovery by traversing HDFS directories and registering partitions in the metastore via the proxy.

## 2026-08-04

### Added

- **Backend Container Builds on Hadoop 3.1 & Vendor Hadoop**:
  - Rebuilt Apache Metastore image on Hadoop 3.1 and Hortonworks Metastore image on vendor Hadoop distribution.
  - Added `hms/override-{hdp,apache}` classpath override slot ahead of Maven dependencies, fixing `TRUNCATE` failures caused by `HdfsAdmin` API incompatibility.
- **Strict Table Truncate Verification**:
  - `TRUNCATE` smoke checks now assert actual data emptiness in HDFS rather than merely the absence of RPC errors.
- **Valid Iceberg Tables for Hive 3.1 Line**:
  - Created Hive 3.1 Iceberg tables as `EXTERNAL TABLE` in smoke scenarios, preventing deadlock conflicts under `DbTxnManager`.

## 2026-08-03

### Tests & Verification

- **Full SQL Layer Verification in Kerberos**:
  - Validated both front door pairings (Apache and Hortonworks) in a secured Kerberos environment.
- **Front-Door Pair Configuration**:
  - Configured and tested each front door against its own metastore as the default catalog, alongside remote catalogs.
  - Confirmed preservation of transaction Write IDs through the proxy (matrix row C6).

## 2026-07-31

### Fixed

- A single write no longer costs a Hive-created Iceberg table its readability
  on the Hive 3.1 line. Iceberg writes one of two storage descriptors on every
  commit, and picks the plain-files one - abstract `FileInputFormat`,
  `FileOutputFormat`, `LazySimpleSerDe`, and no `storage_handler` - whenever the
  committing engine has the Hive engine disabled and the table sets no
  `engine.hive.enabled` of its own. A table created by Hive 4's `STORED BY
  ICEBERG` sets none, so one commit was enough to leave every 3.1 client failing
  with `Cannot create an instance of InputFormat class
  org.apache.hadoop.mapred.FileInputFormat`. The table stayed a valid Iceberg
  table and Hive 4 kept reading it, which is why the damage was easy to miss.
  Two settings close it, one per write path, both defaulting to on:
  `rest-catalog.hive-engine-descriptor` makes the proxy's own REST commits write
  the Hive-engine descriptor, and
  `routing.iceberg-pointer-guard.hive-engine-descriptor` makes the pointer guard
  keep the descriptor the metastore record already holds when a commit arriving
  over Thrift - a Hive 3.1 `INSERT`, say - would blank it. The second one exists
  because that Iceberg runs inside the client's JVM, where the proxy's
  configuration has no reach. The guard only ever keeps a descriptor and never
  imposes one: a record without `storage_handler` is a table with no Hive
  descriptor to lose, and its alters pass through untouched. Only the three
  format fields come from the record; columns, location and the rest stay the
  client's to change. A table degraded earlier repairs itself on its next
  commit, so no migration is needed. Measured on the stand on both profiles: the
  four-participant `--origin hive4` interop run now passes end to end, 5 rows
  with every front door agreeing.

### Changed

- The interop scenario stopped asserting a limitation it never tested.
  `run-iceberg-interop-smoke.sh` used to remove the `hdp` and `apache`
  participants from every `--origin hive4` run, citing the matrix's H12 row,
  which claimed a Hive 4-created Iceberg table is unreadable by the 3.1 line
  because `STORED BY ICEBERG` leaves an abstract input format behind. Measuring
  it instead of trusting it showed the recorded cause was wrong twice over: such
  a table lands a concrete descriptor and both 3.1 engines read it, and what
  actually broke it was the proxy's own commit path. The carve-out is deleted,
  so the run now exercises all four participants, and the scenario asserts the
  descriptor stays Hive-readable after the REST participant's append - a row
  count alone would not notice a relapse, because Hive 4 reads a degraded table
  just fine. The matrix records what the carve-out cost, because the lesson
  generalizes: a skip must never stand in for a check.

## 2026-07-30

### Added

- `rest-catalog.purge.mode` bounds what `DELETE
  .../tables/{tbl}?purgeRequested=true` may delete: `ALLOW` (default, today's
  behaviour - whatever the table's metadata and manifests point at),
  `ALLOWLIST` (only under `rest-catalog.purge.allowed-prefixes`) and `REFUSE`
  (`403` to every purge; a drop without the parameter still works). A purge the
  policy does not permit is refused before the table is dropped, so nothing is
  destroyed and the client can retry without `purgeRequested`. `ALLOWLIST`
  checks the boundary twice: the table's location and `metadata.json` before the
  drop, and every path deleted while walking the manifests, which is skipped and
  logged rather than deleted when it falls outside the prefixes. The second
  check exists because in the REST protocol the client writes the manifests, so
  a commit can point a snapshot at files in another tree - paths a pre-flight
  check cannot see. `allowed-prefixes` is required by `ALLOWLIST` and rejected
  with the other modes; both contradictions fail at startup.
- `smoke-stand/run-iceberg-rowlevel-smoke.sh` covers row-level `DELETE` and
  `UPDATE` over Iceberg, the one part of the protocol every other scenario
  misses because they only ever append and so never produce a delete file. Hive
  4 - the only engine on the stand with native row-level DML - modifies a v2
  table the REST front door created, and the other three front doors then have to
  read what it left behind; the run is repeated for each
  `write.delete.mode`/`write.update.mode` value. It found the boundary to be on
  the **write** side, not the read side: a 3.1 HiveServer2 carrying
  `iceberg-hive-runtime` 1.6.1 does apply position delete files and reads a
  merge-on-read result correctly, but cannot produce one - `DELETE` and `UPDATE`
  are refused at compile time with `SemanticException [Error 10297] ... not
  transactional`, before a plan exists, so a 3.1 client fails loudly instead of
  half-writing. The proxy relays the same `alter_table` either way; no routing
  decision differs. Two guards keep the scenario from passing vacuously: every
  read assertion is a full row scan rather than `count(*)`, which Hive can answer
  from the Iceberg summary it keeps as table stats without touching a delete
  file, and the mode is asserted from the table's file shape - 1 delete file
  under `merge-on-read`, 0 under `copy-on-write` - rather than trusted as a
  setting. Recorded as H13-H20 in
  [smoke-stand/TEST-MATRIX.md](smoke-stand/TEST-MATRIX.md), green on both the
  plain and the Kerberos profile. The stand's `IcebergRestWriter` grew
  `--properties` (to create a table at a chosen format version and write mode)
  and a `files` command (data- and delete-file counts of the planned scan).
- `smoke-stand/run-iceberg-txn-contention-smoke.sh` measures what a multi-table
  `POST /v1/{prefix}/transactions/commit` does under contention, because a
  client can reasonably read "transaction" as all-or-nothing. The contention is
  real rather than injected: a competing writer appends to one of the two tables
  through the same front door, advancing that table's `main` ref, and the
  transaction arrives carrying the snapshot id read before that append - what a
  losing racer would send, so no timing games are needed. Measured: the
  transaction is refused `409 CommitFailedException: Requirement failed: branch
  main has changed`, neither table is left carrying the update, and the competing
  writer's rows survive - identically on the plain and the Kerberos profile. The
  run ends with a positive control - the same
  transaction at the current snapshot id must be accepted and applied to both
  tables - without which the refusal would look equally convincing on a
  malformed body or a non-writable table. This does **not** make the route
  atomic in general: when a commit fails rather than a requirement, Iceberg's
  adapter validates all requirements up front and then commits table by table
  with no rollback, so the earlier tables stay committed and the request answers
  `500 CommitStateUnknownException`. Both halves are recorded as I5 and I6 in the test
  matrix, which also drops "no multi-table transactions under contention" from
  its list of gaps.
- Writer isolation (I2, I3) now has its Kerberos column: 5 and 8 concurrent REST
  writers against the Hive 4 backend, row count equal to the writers that
  reported success in every run. The stand README's claim that eight writers
  "reliably" produce seven commits and one refusal was corrected - whether any
  writer runs out of retries varies run to run, and a run where all eight commit
  is equally correct; the invariant the scenario asserts is the row count, not
  the refusal.

### Fixed

- The Iceberg pointer guard's repair is now atomic against a concurrent commit.
  Reading the record and applying the alter were two calls, so a commit landing
  between them was still overwritten - loudly on Hive 4 backends, where the
  compare-and-swap catches it, but silently on the 3.1 line, which ignores those
  keys. A repair now holds the table lock Iceberg itself takes (EXCLUSIVE, table
  level, the request shape of `MetastoreLock`, identical in Iceberg 1.6.1 inside
  HiveServer2 and 1.9.2 in the proxy) across a re-read, the merge and the
  backend's `alter_table`. The lock is requested only when a repair is needed:
  an honest Iceberg commit sends its `alter_table` from inside that very lock,
  so acquiring it before deciding would deadlock against the caller being
  served; Hive's own `INSERT` holds no lock on the target table at all, which the
  stand log confirms. New keys
  `routing.iceberg-pointer-guard.lock-enabled` (default `true`) and
  `routing.iceberg-pointer-guard.lock-acquire-timeout-ms` (default `10000`, `0`
  = one attempt without waiting). A lock that is not granted never refuses the
  write - the alter goes through repaired but unprotected, counted as
  `repair_lock_timeout` - because failing an ordinary Hive write whenever the
  metastore's lock table hiccups is the worse failure. Non-default catalogs are
  deliberately not locked: their writers are served by the synthetic lock shim,
  so nothing contends for the object the lock would hold. Measured on the
  Kerberos stand with the 3.1 backend as the default catalog
  (`run-iceberg-concurrency-smoke.sh --prefix hdp --writers 4 --sql-writers 2
  --sql-engine hdp --kerberos`): twelve runs before the change lost one committed
  row, twelve runs after it lost none, with `repair_locked` equal to `repaired`
  in every run and no lock timeout, failure or stranded lock. On the SQL sections
  B and C no lock is taken at all - none of their tables is an Iceberg table - and
  on the path that does lock the three added round trips stay inside the
  measurement's own run-to-run noise.
- The Iceberg pointer guard now fires on the `alter_table` shape HiveServer2
  actually sends. It used to decide whether a request concerned an Iceberg
  table by looking for `metadata_location` in the incoming `Table`; verified on
  the wire, the `alter_table_with_environment_context` that opens an `INSERT`
  carries exactly `{EXTERNAL, numFiles, numRows, totalSize,
  transient_lastDdlTime}` and no Iceberg key at all, so the guard returned on
  its first check and was a no-op for the very shape that loses data.
  Iceberg-ness is now decided from the metastore's own record, and the stand
  confirms it: ten cross-front-door concurrency runs
  (`run-iceberg-concurrency-smoke.sh --prefix hive4 --writers 4 --sql-writers 2
  --sql-engine hdp --kerberos`) matched row counts to successful writers with
  the guard's `repaired` counter non-zero in every run - the evidence the
  previous six clean runs never had.
- The repair is now a merge rather than a pointer stitch. A metastore applies
  the parameters of an `alter_table` wholesale, so the request erased every
  Iceberg key the record held and it omitted - `table_type`,
  `storage_handler`, `previous_metadata_location` and the `current-snapshot-*`
  set, not only `metadata_location`. The backend now receives the record's
  parameters with the client's applied on top and both pointers forced back to
  the record's values, so everything the client meant to change still goes
  through and nothing it silently omitted is lost. An honest Iceberg commit,
  recognised by a `previous_metadata_location` equal to the current pointer, is
  still passed through untouched.
- The guard reads the record through the backend adapter instead of by raw
  method name. Hive 4 dropped the positional `get_table` from its IDL, so the
  by-name read failed with `NoSuchMethodException` on exactly the backend line
  whose `expected_parameter_key`/`expected_parameter_value` compare-and-swap
  the guard relies on; the stand showed 13 `read_failed` events and not one
  repair before the fix.

### Added

- `routing.iceberg-pointer-guard.enabled` (default `true`),
  `routing.iceberg-pointer-guard.table-cache-ttl-ms` (default `30000`, `0`
  disables caching) and
  `routing.iceberg-pointer-guard.table-cache-max-entries` (default `10000`)
  bound the cost of deciding Iceberg-ness from the metastore, which is one
  `get_table` per `alter_table`. A name the metastore answered is not an
  Iceberg table is remembered for the TTL, so ordinary Hive tables - where the
  `alter_table` volume is - pay one read and then nothing; Iceberg tables are
  never cached, because their current pointer has to be read fresh on every
  alter. A `create_table` or an `alter_table` carrying a pointer drops the
  remembered answer immediately.
- `hms_proxy_iceberg_pointer_guard_events_total{catalog,outcome}` counts the
  guard's decisions - `repaired`, `forward_commit`, `not_iceberg`,
  `cache_suppressed`, `read_failed`. Everything except `cache_suppressed` cost
  one backend read, so both the added round trips and the cache hit rate are
  readable from one metric.

## 2026-07-28

### Added

- The Iceberg REST front door now supports table writes - create, commit
  (update), drop, rename, register - when the request's namespace resolves
  to `routing.default-catalog`. `RoutingMetaStoreClient` now implements
  `createTable`, `dropTable`, `alter_table_with_environmentContext` and the
  commit-lock RPCs (`lock`, `checkLock`, `unlock`, `heartbeat`, `showLocks`)
  instead of throwing `UnsupportedOperationException` for all of them; every
  other `IMetaStoreClient` method it does not need for this stays
  unsupported.
- Every Iceberg REST write route is refused with `403`
  (`ForbiddenException`) whenever its namespace resolves to any catalog
  other than the default one: only the default catalog's tables are backed
  by a real HMS lock, and every other catalog is served by the synthetic
  lock shim, which grants an `EXCLUSIVE` lock unconditionally with no
  conflict checking - a commit routed there would race a concurrent writer
  into a silently lost update. The new `WriteRouteGate` checks the
  **resolved** catalog, not the request's own URL prefix, so a federated
  `<catalog><separator><db>` name reached through the default prefix is
  refused exactly like a direct request against the non-default prefix; the
  gate covers every write route `RESTCatalogAdapter` exposes (table and view
  CRUD, namespace CRUD, rename, multi-table transaction commit), not only
  the five table-write routes this phase actually implements.
- `GET /v1/config` and `GET /v1/{prefix}/config` now advertise the write/read
  asymmetry between catalogs: the default catalog's `endpoints` field
  carries the five table-write routes on top of the nine read routes from
  the previous phase; every other catalog's carries only the nine read
  routes. A spec-compliant client can discover the restriction instead of
  learning about it from a failed request.
- `--scenario rest` in the smoke runners drives the table write round trip -
  create (asserting `200`), load (asserting `metadata-location` comes back),
  drop (asserting a `2xx`) - and the two negative cases: a direct create
  under a non-default prefix, and a create under that prefix's federated
  namespace name reached through the default prefix, both asserting `403`.
  Guarded by the new `HMS_SMOKE_REST_WRITE_TABLE`; skipped when unset. The
  runner also now asserts the config write/read asymmetry above, for both
  the default catalog and a configured second catalog.
- `RoutingMetaStoreClient` now implements `createDatabase`,
  `dropDatabase(String, boolean, boolean, boolean)` and `alterDatabase`
  instead of throwing `UnsupportedOperationException` - genuinely new: until
  now every namespace-DDL Iceberg REST route answered unsupported regardless
  of catalog. Names are translated through the existing
  `CatalogNameTranslation`, and the `Database` payload passed to
  create/alter is translated on a copy, never by mutating the caller's
  object.
- `GET /v1/config` and `GET /v1/{prefix}/config` now advertise the full
  served write surface: view CRUD/rename and namespace CRUD were already
  reachable through the same generic dispatch path table writes use, and
  `WriteRouteGate` already gated all thirteen write routes - only discovery
  and smoke lagged behind. The default catalog's `endpoints` now carry all
  thirteen write routes (table, view and namespace DDL, transaction
  commit); every other catalog still advertises the nine read routes only.
- `--scenario rest` now also drives a namespace DDL round trip
  (create/load/update-property/drop), a view round trip
  (create/list/drop, asserting a real `metadata-location`) and a
  multi-table transaction-commit round trip via
  `POST /v1/{prefix}/transactions/commit`, asserting the table's
  `metadata-location` actually changed rather than trusting the `204`
  alone. All three are guarded by the existing `HMS_SMOKE_REST_WRITE_TABLE`.

### Fixed

- Every HDFS write from inside the proxy's own JVM failed with
  `NoSuchMethodError: FSOutputSummer.<init>`, deep inside
  `DFSOutputStream` - table writes are the first proxy code path to open an
  HDFS output stream itself; reads use a different, unaffected class path.
  `orc-core` (pulled in transitively by `hive-standalone-metastore`) was
  dragging a stale `hadoop-hdfs:2.2.0` alongside `hadoop-common:2.6.0`
  elsewhere in the tree, and Maven's mediation never compared them (they are
  different artifact IDs). `pom.xml` now excludes that transitive
  `hadoop-hdfs` and depends on `hadoop-hdfs:2.6.0` directly, to match
  `hadoop-common`.
- The Iceberg REST request dispatcher (`IcebergHttpHandler`) only caught
  `Exception`, so a `NoSuchMethodError` (or any other `java.lang.Error`)
  escaping request handling unwound past both catch blocks with no response
  ever sent - the JDK HTTP server logged the stack trace to stderr and
  abandoned the exchange, leaving the client's connection hanging
  indefinitely with no timeout on the server side. The catch-all is now
  `Throwable`, so such failures map to the usual error response like any
  other failure instead of hanging the caller.

---

## [v1.1.0] - 2026-07-27

## 2026-07-27

### Added

- The direct HMS smoke CLI takes `--second-db` / `--second-table`, appending a
  second component to the lock request. Until now it sent exactly one component
  per request and so could never produce the shape that broke every
  cross-catalog query — the runner drives it as a new `cross-catalog lock`
  step in `--scenario all` and `--scenario locks`. It defaults to
  `--unlock false`: the surviving lock is a real one owned by the transaction,
  and a metastore refuses to unlock those.
- The SQL smoke runs against every configured front door. With
  `HMS_SMOKE_BEELINE_HDP_JDBC_URL` set the whole suite repeats against a
  HiveServer2 on the Hortonworks listener; an Apache and a Hortonworks client
  cannot share one, because Thrift has no version negotiation.
  `HMS_SMOKE_SQL_HDP_SESSION_INIT` carries statements that pass needs first.
- Two joins in the SQL scenario exercise the lock path a single-namespace
  statement never reaches: `HMS_SMOKE_SQL_RUN_CROSS_CATALOG_JOIN` (default
  `true`, read-only) and `HMS_SMOKE_SQL_RUN_CROSS_DATABASE_JOIN` (default
  `false`, since it creates a database).
- `--scenario rest` in the smoke runners drives the Iceberg REST catalog
  front door with curl: config discovery, namespace and table listings, a
  table load (asserting `metadata-location` comes back), the invisibility of
  plain Hive tables, and clean failures for an unknown prefix, an unknown
  table and a write route. Configured via `HMS_SMOKE_REST_*`; skipped in
  `--scenario all` when `HMS_SMOKE_REST_URL` is unset. The local stand enables
  the listener on its plain profile (host port 19183) and registers a minimal
  Iceberg table for the load check.
- The Iceberg REST frontend now exposes every configured catalog as its own
  prefix, `/v1/<catalog>/...`, instead of only `routing.default-catalog`.
  `GET /v1/config?warehouse=<catalog>` returns `overrides.prefix=<catalog>`
  for warehouse discovery; an unknown warehouse is a 400
  (`BadRequestException`), and an unknown prefix is still a 404
  (`NoSuchCatalogException`). The default catalog's prefix keeps the phase-1
  federated view (its own databases plus every other catalog's databases
  under `<catalog><separator><db>` names) for compatibility; every other
  prefix is a clean, per-catalog view where those federated names never leak.
- The Iceberg REST frontend is now covered by Prometheus metrics:
  `hms_proxy_rest_requests_total{prefix,route,status}`,
  `hms_proxy_rest_request_duration_seconds{prefix,route}`, and
  `hms_proxy_rest_listener_info{bind_host,port}`. `--scenario rest` in the
  smoke runners checks the management `/metrics` endpoint carries the first
  and third series when `HMS_SMOKE_REST_METRICS_URL` is set. The bundled
  Grafana dashboard gains an Iceberg REST row: rate/error-ratio/latency
  stats, quantiles, and breakdowns by HTTP status, catalog prefix and route.
- `GET /v1/config` now advertises, in the `endpoints` field Iceberg 1.9.2
  added, exactly the nine read routes this front door serves: list/load
  namespace + namespace-exists, list/load table + table-exists, list/load
  view + view-exists. Modern clients use it to know not to attempt writes;
  older clients ignore the field. `GET /v1/{prefix}/config` now answers from
  the proxy's own handler with `overrides.prefix` for the catalog named in
  the path, instead of falling through to the vendored adapter and
  advertising every route including writes; an unknown catalog there is
  still a 404. The config endpoint now answers only to `GET`, in both the
  plain (`/v1/config`) and prefixed (`/v1/{prefix}/config`) form; any other
  method gets the same 404 an unknown route gets.

### Fixed

- Two SQL smoke assertions were checking the wrong thing, which only a second
  client exposed. The view-rewrite check compared raw text, but
  `SHOW CREATE TABLE` quotes identifiers on a Hortonworks HiveServer2 and not on
  an Apache one; backticks are now stripped before comparing. The cross-catalog
  join assertions looked for a column alias, which cannot appear because the
  runner passes `--showHeader=false`; the marker moved into the selected data.
- Error responses from the Iceberg REST front door no longer carry the
  server stack trace. They keep the mapped status code, `type` and
  `message`; only the `stack` field is gone. This listener may be
  unauthenticated, so the trace was leaking internal package structure, file
  names and line numbers. A request body that fails to parse now answers 400
  (`BadRequestException`) instead of falling through to a 500; this applies
  to every route that takes a body, and a valid metrics report still answers
  204 as before. `HEAD` responses no longer write a body: previously every
  `HEAD` that produced an error hit `IOException: stream closed` inside the
  JDK HTTP server and logged a WARN with a full stack trace on each request —
  the status the client saw was already correct, so this was pure log noise,
  and a client polling exists-checks for missing objects flooded the log.
  The same defect was fixed on the management listener (`/healthz`,
  `/readyz`, `/metrics`), where it was silent because that server has no
  catch-all logger.

### Changed

- The Iceberg REST front door moved from Iceberg `1.5.2` to `1.9.2`.
  `jackson-core` and `jackson-databind` are now pinned to `2.18.3` in
  `dependencyManagement`: `1.9.2` is compiled against Jackson `2.18` while
  Hive `3.1.3` brings databind `2.12`, and without the pin the tree resolved
  `core 2.18.3` next to `databind 2.12.0`, which would have broken
  `TableMetadataParser` — the path that reads `metadata.json`. The vendored
  `RESTCatalogAdapter` was re-taken from the `1.9.2` upstream tag; dispatch
  moved from the removed `execute(...)` overload to
  `handleRequest(route, vars, body, responseType)`, and error reporting
  moved from a captured-callback scheme to catching exceptions and mapping
  them with `RESTCatalogAdapter.configureResponseFromException`.
- View routes (`GET .../views`, `GET .../views/{view}`) now return real data
  — an empty `{"identifiers":[],"next-page-token":null}` listing rather than
  the previous empty `204` — because `HiveCatalog` became a `ViewCatalog`
  from Iceberg `1.7` on. `NAMESPACE_EXISTS`/`TABLE_EXISTS`/`VIEW_EXISTS` now
  answer per the REST spec across every catalog prefix: a `HEAD` on an
  existing namespace or table returns `204`, and `404` when it does not
  exist — the handler forwards any route `Route.from(...)` resolves with
  no allowlist, so these routes went live with the upgrade. `VIEW_EXISTS`
  is served by the same unconditional dispatch and answers `404` for a
  view that does not exist; the existing-view `204` case was not
  exercised because the stand has no views. Iceberg `1.5.2` shipped no
  `HEAD` routes at all, so a `HEAD` on an existing table used to return
  `404`, and clients such as PyIceberg reported
  `table_exists()` as `false` for tables that were really there; that is
  now fixed. Client compatibility is unaffected: the REST
  endpoint is a wire protocol, so a client's own Iceberg version is
  independent of the proxy's, and a `format-version: 2` table still loads as
  v2 (verified on the stand: format-version 2, 21 metadata fields). Stand
  validation (`--scenario rest`, `--scenario all`, and the SQL layer through
  both HiveServer2 instances) all completed successfully on the upgraded
  jar — the SQL layer is what proves the Jackson pin did not break the Hive
  paths. Listings also gained real pagination: `pageSize`/`pageToken` are now
  honored and a response can carry `next-page-token`, which Iceberg `1.5.2`
  did not support at all.

## 2026-07-26

### Fixed

- A query reading across catalogs (`SELECT ... FROM a JOIN catalog2__db.b`) failed
  with `Error in acquiring locks`. Hive locks every table a statement touches in one
  request, and the proxy rejected any request whose components resolved to more than
  one namespace. The same rejection also caught a join across two databases of a
  *single* catalog, which had one obvious backend all along. Such a request is now
  split: the components of one catalog are routed to its metastore, each rewritten to
  its own backend database, and the components of the other catalogs are dropped from
  the request that reaches the backend. The default catalog is the routing target
  whenever it is present, since it owns the TxnHandler and holds the only real locks;
  non-default catalogs are served by the synthetic shim, which records locks without
  ever enforcing them, so a dropped component loses a ledger entry rather than a
  guarantee. Writes into a `READ_ONLY` catalog are still refused whether or not their
  component survived the split, and every split is logged and counted by the new
  `hms_proxy_lock_request_split_total{catalog}` metric.
- The `notification` mode of the direct HMS smoke CLI could not connect at all on
  JDK 9+. `HiveMetaStoreClient` in the Hortonworks standalone jars builds its
  `URI[]` through `Arrays.asList(...).toArray()`, which returns `Object[]` since
  JDK 9 and makes `resolveUris` fail with
  `ClassCastException: [Ljava.lang.Object; cannot be cast to [Ljava.net.URI;`.
  That branch runs only for the default `RANDOM` URI selection, so the CLI now
  pins `metastore.thrift.uri.selection=SEQUENTIAL` (still overridable with
  `--conf`). The smoke client always talks to a single URI, so the selection
  strategy carries no meaning for it.

### Added

- The smoke runners accept `HMS_SMOKE_NOTIFICATION_URI`, which overrides
  `HMS_SMOKE_URI` for the notification scenario only. `add_write_notification_log`
  exists solely in the Hortonworks Thrift interface, and Thrift has no version
  negotiation, so that front door normally listens on a port of its own.

### Changed

- The negative half of the notification smoke no longer requires the client to
  see a `requires a Hortonworks backend runtime` message. The Hive IDL declares no
  exceptions for `add_write_notification_log`, so libthrift 0.9.3 replaces every
  server-side failure with `Internal error processing add_write_notification_log`
  — a real Hortonworks metastore loses its own error texts the same way. The
  runner now verifies the refusal of that exact RPC and points at the proxy log,
  which still states the reason.

## 2026-07-25

### Added

- The synthetic lock shim now also serves non-transactional write locks
  (`INSERT`, `UPDATE`, `DELETE`) for non-default catalogs, so an `INSERT` into a
  non-ACID table of a non-default catalog no longer fails with
  `Error in acquiring locks: No record of transaction txnid:NN could be found`.
  Hive opens the transaction against the default catalog's TxnHandler while the
  lock is routed by namespace to another metastore, which has no record of that
  transaction. The lock type is not restricted, because Hive takes `EXCLUSIVE`
  for an `INSERT` into a non-ACID table under the default
  `hive.txn.strict.locking.mode=true`. Components declaring
  `isTransactional=true` are still left to the backend. As with the existing
  `SELECT` and `NO_TXN` DDL cases, these locks are granted without any conflict
  checking: a non-default catalog gives no writer isolation. Catalog access mode
  is enforced — a write lock for a `READ_ONLY` catalog or for a database outside
  `catalog.<name>.write-db-whitelist` is rejected.
- Lock requests no longer route or reject on Hive's `_dummy_database._dummy_table`
  pseudo source. `INSERT ... VALUES` locks it next to the real target table, so such
  a request named two databases and was rejected as spanning multiple namespaces.
  The pseudo table exists in no metastore and there is nothing to lock on it, so it
  is skipped when the proxy picks the namespace and the shim eligibility of a lock
  request; a request naming only the pseudo source still follows the default pin.

- Bounded front-door client socket lifetime. Accepted connections now get a read
  timeout (`server.client-socket-timeout-ms`, default `600000`, `0` disables) and
  tunable TCP keepalive (`server.tcp-keepalive`, `server.tcp-keepalive-idle-seconds`,
  `server.tcp-keepalive-interval-seconds`, `server.tcp-keepalive-count`). Previously
  libthrift accepted sockets with an infinite read timeout and OS-default keepalive
  timers, so a client that died without FIN/RST pinned a worker thread until the
  OS gave up, slowly draining `server.max-worker-threads`. Additional frontend
  listeners inherit the primary values and can override each key per listener.
- `server.shutdown-timeout-seconds` (default `30`) bounds the ordered teardown on
  SIGTERM.

### Changed

- `federation.view-text-rewrite.preserve-original-text` now defaults to `true`. With
  `mode=REWRITE`, only `viewExpandedText` is rewritten unless the property is explicitly set to
  `false`, so the client-facing `viewOriginalText` is no longer mutated by default.
- Removed the `logs/hms-proxy-daily.log` `DailyRollingFileAppender` from the default logging
  config. It had no backup limit and grew without bound, and with three root appenders every
  third-party log line was written three times. The default is now stderr plus the size-bounded
  `logs/hms-proxy.log`.
- `/readyz` caches backend and Kerberos probe results for `management.readiness-cache-ms` (default
  2000) and refreshes them single-flight, so frequent scrapes no longer fan out one round of
  network probes per request. The response carries a new `probeAgeMs` field; set the property to
  `0` to probe on every request. Per-backend state fields are still rendered from current runtime
  state on every call.
- Documented that management endpoints are unauthenticated and that `/readyz` exposes Kerberos
  principals and backend error details, so the port belongs on an isolated monitoring network.

### Fixed

- Front-door bridge responses no longer break the client connection or fail
  serialization. `Hive4FrontendBridge` built a response wrapper for
  `get_partitions_by_filter_req`, `get_partition_names_req` and
  `drop_partition_req`, which Hive 4 types as `List<Partition>`, `List<String>`
  and `boolean` — every call threw and reached the client as a dropped
  connection. These now return the value directly. `get_partitions_req`,
  `get_partitions_by_names_req` and `get_fields_req` (plus
  `get_partitions_by_names_req` in `HortonworksFrontendBridge`) stored
  parent-classloader Apache values in isolated response structs, which failed
  the generated write scheme with a `ClassCastException`; list elements are now
  converted into the frontend classloader first.
- `get_databases_req` returns `Database` structs instead of the plain name list
  it used to put into the `List<Database>` field. Names are still resolved via
  `get_all_databases`/`get_databases`, then each database is fetched with
  `get_database`.
- `get_partition_names_req` applies the request `expr` instead of ignoring it.
  With a non-empty expression the bridge now calls `get_partitions_by_expr`
  (carrying `expr`, `defaultPartitionName` and `maxParts`) and rebuilds the
  partition names from the table partition keys; an empty expression keeps the
  previous `get_partition_names` path.
- Transactional DDL guard (`guard.transactional-ddl.*`) now covers every
  `create_table*` / `alter_table*` RPC instead of a fixed three-method list. In
  particular `create_table_with_environment_context` — the RPC
  `HiveMetaStoreClient` 3.1.x actually sends for `createTable` and the target
  both frontend bridges unwrap their `create_table_req` into — plus
  `create_table_with_constraints` and `alter_table_with_cascade` are now
  guarded, so REJECT/REWRITE policies apply to the main table-creation path.
- Operation registry write classification: `refresh_privileges` (bulk
  grant/revoke), `get_lock_materialization_rebuild` (acquires a rebuild lock),
  `check_lock` (heartbeats the txn/lock in `TxnHandler`), `cm_recycle`,
  `map_schema_version_to_serde`, `put_file_metadata`, `clear_file_metadata`,
  and `cache_file_metadata` are now classified as mutating writes, so
  `READ_ONLY` and `READ_WRITE_DB_WHITELIST` catalog access modes reject them.
  The dead `rollback_txn` registry entry (no such RPC in any supported Iface;
  rollback is `abort_txn`) was removed.
- Client identity (`ClientRequestContext.remoteAddress`/`remoteUser`) is now captured from
  inside the SASL processor instead of around it. Hive's `TUGIAssumingProcessor` publishes the
  per-request remote address and remote user into static ThreadLocals within its own
  `process()` call and never clears them, so the previous outer wrapper read whatever the
  connection previously served by that `TThreadPoolServer` worker thread had left behind. The
  first RPC of every new connection therefore ran with the identity of the previous client on
  that thread. This affected the `guard.transactional-ddl.client-addresses` decision (a stale
  allowed address bypassed the guard, a stale foreign address blocked a legitimate client),
  rate-limit token accounting (`rate-limit.principal.*`, `rate-limit.source.*`,
  `rate-limit.source-cidrs.*` charged the wrong bucket) and the `remoteAddress`/
  `authenticatedUser` fields of the audit log. Backend impersonation was not affected: it
  resolves the user from the UGI `doAs` context, which the SASL processor sets correctly.
- View text rewrite (`federation.view-text-rewrite.mode=REWRITE`) is now context-aware. The
  previous regex matched any `x.y` pair anywhere in the SQL text, so a table alias colliding with a
  database name, a dotted value inside a string literal or comment, and cross-catalog references
  such as `other_cat.sales.t` (whose catalog prefix was silently dropped) could all corrupt the
  view definition. A lexical scanner now skips string literals, `--` and `/* */` comments, numbers
  and backquoted identifiers, and rewrites only the database qualifier of a reference standing in a
  table position (`FROM`, `JOIN`, `INTO`, `TABLE`, `UPDATE`). Three-part `catalog.db.table`
  references keep their catalog prefix: outbound rewrite collapses only
  `<backend catalog>.<db>.<table>` into the external database name. Anything that cannot be
  resolved unambiguously is left untouched and logged at `DEBUG`.
- Shutdown hook now waits for the full ordered teardown. It previously stopped only
  the primary listener and returned immediately, letting the JVM halt before the main
  thread could close the additional frontend listeners, the management listener, the
  router backends and the front-door security.
- `MetastoreThriftServer.stop()` is now race-free against `serve()`. A stop that landed
  before libthrift cleared its internal `stopped_` flag used to be either skipped
  entirely (the `isServing()` guard) or erased, leaving the accept loop spinning on a
  closed socket. Additional listener threads are daemon threads, so a failure while
  starting one listener can no longer leave a zombie JVM holding ports.
- `MetastoreThriftServer.stop()` no longer closes the shared `FrontDoorSecurity`.
  Stopping one listener used to stop the delegation-token secret manager threads for
  every other listener; the component that opens it now owns closing it.

### Performance

- View text rewrite no longer walks the whole result graph through reflection. The thrift fields
  that can transitively reach a `Table` are now cached per class, so subtrees without view text
  (partitions, storage descriptors, column statistics) are skipped entirely: a `get_partitions`
  response with thousands of partitions no longer costs thousands of reflective calls per request.
  Rewriting a matched reference no longer compiles a fresh `Pattern` per match either.
- The bundled default `log4j.properties` no longer silently discards proxy output. The proxy
  package logger was set to `DEBUG` with `additivity=false` and no appenders of its own, so every
  proxy line — including the structured audit record — was rendered and then thrown away. The
  audit logger now has its own appender, `logs/hms-proxy-audit.log` (rolling at 100MB with 10
  backups, no layout prefix so the file stays valid JSON lines).
- Per-request debug tracing is off by default. The proxy package now logs at `INFO`, so
  `DebugLogUtil` no longer renders every request argument and backend response on every RPC. Set
  `log4j.logger.io.github.mmalykhin.hmsproxy=DEBUG` to opt back in.
- The management HTTP listener now serves requests from a dedicated thread pool
  (`management.threads`, default 4) instead of the single built-in dispatcher thread. A `/readyz`
  call blocked on an unreachable backend or KDC no longer stalls `/healthz` liveness checks or
  `/metrics` scrapes.
- `DebugLogUtil` renders into a single budget-bounded buffer, so a collection of large Thrift
  objects stops being materialized once the ~4000-character budget is spent instead of building and
  clipping each element in full.

## 2026-05-26

### Added

- Hive 4.1.x backend adapter. `APACHE_4_1_0` can now be configured as a
  per-catalog backend runtime profile (`catalog.<name>.runtime-profile=APACHE_4_1_0`)
  when the catalog's external HMS already runs Hive 4. The new `Hive4BackendAdapter`
  upgrades the two positional read methods Hive 4 removed (`get_table`,
  `get_table_objects_by_name`) to their `*_req` equivalents and unwraps the
  response back to the Apache 3.1.3 return type; everything else flows through
  the standard isolated `IMetaStoreClient` and the binary-compatible Thrift
  delegation. `BackendRuntime` and `BackendInvocationSession` now activate the
  isolated classloader for any profile whose new `MetastoreRuntimeProfile#requiresIsolation()`
  returns true (Hortonworks 3.1.0.x or Hive 4.1.0).

## 2026-05-25

### Added

- Multiple Thrift front-end listeners on different ports via
  `additional-frontends.<name>.*`. Each additional listener advertises its own
  `frontend-profile` (and uses its own `standalone-metastore-jar` for
  non-`APACHE_3_1_3` profiles) but shares the same `RoutingMetaStoreProxy`,
  federation, security, audit and Prometheus stack with the primary listener.
  This unblocks running, for example, an Apache 3.1.3 listener on 9083 and a
  Hortonworks 3.1.0.x listener on 9084 in the same JVM; clients have to be
  routed to the right port because the Thrift protocol has no version
  negotiation. Validation: unique listener names, unique `bindHost:port`
  bindings, port collision with primary rejected, readable jar required for
  non-Apache profiles.
- Hive 4.1.x front-door bridge (`compatibility.frontend-profile=APACHE_4_1_0`).
  Accepts Hive 4 Thrift clients and serves them against an Apache 3.1.3 backend
  via an isolated classloader and a dynamic Proxy, symmetric to the existing
  `HortonworksFrontendBridge`. Covers the 199 methods shared with Apache 3.1.3
  via binary-compatible Thrift delegation, plus explicit positional mappings for
  the Hive 4-only `*_req` wrappers most clients reach for on the read and
  standard-DDL paths (`get_database_req`, `get_databases_req`, `get_table_req`,
  `get_partition*_req`, `get_fields_req`, `create_table_req`, `drop_table_req`,
  `alter_table_req`, `truncate_table_req`, etc.). Truly Hive 4-only APIs (data
  connectors, scheduled queries, stored procedures, packages, ACID v2
  extensions) respond with `TApplicationException UNKNOWN_METHOD`.
- `hive-metastore/hive-standalone-metastore-common-4.1.0.jar` bundled for the
  isolated frontend runtime.
- `APACHE_4_1_0` enum value in `FrontendProfile` and `MetastoreRuntimeProfile`.
  The latter rejects being used as a backend (`BackendAdapterFactory` throws)
  — Hive 4 is supported as a front-door profile only.
- Iceberg REST Catalog frontend (experimental, read-only). A parallel HTTP
  listener configured via `rest-catalog.*` properties exposes a subset of the
  Iceberg REST Catalog spec — `GET /v1/config`, namespace list/load, and table
  list/load — backed by the same routing/federation pipeline as the Thrift HMS
  front door via an in-process `IMetaStoreClient` proxy. Only the proxy's
  `routing.default-catalog` is exposed (multi-catalog REST is planned).
- SPNEGO/Kerberos protection for the REST endpoint. The listener uses a
  separate `HTTP/<host>@REALM` principal (`rest-catalog.kerberos.principal` +
  `.keytab`); the authenticated principal is propagated into
  `ClientRequestContext.remoteUser` so audit logs match the user. Requires
  `security.mode=KERBEROS` on the front door.

### Tests

- `hadoop-minikdc` test dependency was added so the SPNEGO handshake can be
  validated end-to-end inside a single JVM (`SpnegoIntegrationTest`).

---

## [v1.0.1] - 2026-05-19

## 2026-05-19

### Changed

- The isolated backend classloader is now reused across `BackendRuntime` reloads of the same
  profile + jar pair instead of being rebuilt every time. Reduces classloader churn (and the
  metaspace/PermGen-style pressure that came with it) when several catalogs share the same
  isolated runtime, and shortens reconnect/reload latency.

## 2026-05-03

### Added

- New `Bump version series to 1.0` switch for nightly artifacts: jgitver now produces
  `hms-proxy-1.0.<distance>-<sha>.jar` instead of `0.1.<distance>-<sha>.jar`, matching the
  intended release series after `v1.0.0`. Tagged builds are unaffected (`hms-proxy-1.0.0.jar`
  at `v1.0.0`).

### Changed

- `/readyz` backend probes now run on a dedicated bounded executor sized by
  `routing.backend-state-polling.max-parallelism`, with a shared deadline propagated through
  `probeConnectivity(timeoutMs)` so the socket itself honours the probe budget. Previously,
  when backend-state polling was disabled, every readiness request fanned out
  `checkConnectivity()` through the common `ForkJoinPool` and joined without any timeout,
  letting a slow or hung HMS turn `/readyz` into a load source and starve the common pool.
  The probe executor is shut down with the management server.

### Fixed

- Parallel fanout workers no longer mutate the parent `RequestObservation` through
  `ThreadLocal` propagation. Each worker now owns a throwaway observation and surfaces the
  compat-fallback signal back through `FanoutTaskResult`, so the parent observation is updated
  only on the request thread (previously compat-fallback paths from worker threads could race
  on non-volatile state).

## 2026-05-02

### Changed

- Prometheus metrics now bound label cardinality. The `exception` label on
  `hms_proxy_backend_failures_total` and `hms_proxy_synthetic_read_lock_store_failures_total`
  is normalized against a known-exception whitelist; unknown exception classes collapse to
  `other`. Each metric also enforces a soft cap of 5000 distinct label series — once reached,
  new label combinations are routed to a single `overflow` series instead of growing the
  internal map and Prometheus output without bound.

- Adaptive socket timeout now throttles backend reconnects to prevent reconnect storms under
  volatile latency. Hysteresis was widened from a fixed 1 s delta to `max(2 s, 25 % of the
  current applied timeout)`, and a configurable cooldown
  (`routing.adaptive-timeout.reconnect-cooldown-ms`, default 30 s) blocks back-to-back
  reconnects. Each reconnect previously evicted the impersonation cache and forced a full
  Kerberos re-login, which made oscillation costly.

- **Impersonation:** each user now gets a per-user borrow/return pool of backend Thrift
  sessions instead of a single shared session serialized through one transport. Pool size and
  idle TTL are configurable per catalog via `catalog.<name>.impersonation-pool-max-size`
  (default `4`) and `catalog.<name>.impersonation-session-idle-ttl-ms` (default `0` = never
  close idle). Borrow timeout is bounded by the catalog's `latency-budget-ms`; transport
  failures discard only the faulted session and retry once on a fresh one. Adaptive-timeout
  reconnects and per-user LRU eviction close all sessions held by the affected user.

- Backend session pool borrow now fails fast instead of waiting forever. The shared pool
  borrow path uses `tryAcquire` bounded by the catalog's `latencyBudgetMs` (or 30 s default);
  exhaustion logs a warning and surfaces as `MetaException` to the client. The pool's
  `reconnectShared()` and `close()` paths use the same bounded acquire to prevent management
  operations from hanging when in-flight RPCs hold permits.

- Backend health polling is now parallel and bounded. The new
  `routing.backend-state-polling.max-parallelism` knob (default: number of catalogs) sizes a
  dedicated `ThreadPoolExecutor` that submits all probes concurrently under a shared deadline,
  replacing the sequential `Future.get` per backend. With 20 backends and a 5 s timeout, a
  poll cycle drops from roughly 100 s to roughly 5 s.

### Added

- Two new Prometheus counters expose adaptive-timeout dynamics:
  `hms_proxy_adaptive_timeout_reconnect_total{catalog}` for applied reconnects and
  `hms_proxy_adaptive_timeout_reconnect_skipped_total{catalog,reason}` for events suppressed
  by hysteresis or cooldown. The bundled Grafana dashboard ships with three new panels — an
  overall reconnect rate stat, per-catalog reconnect timeseries, and a stacked breakdown of
  suppressed events by reason.

- New Prometheus metrics for the per-user impersonation pool:
  `hms_proxy_impersonation_pool_users{catalog}` (distinct users currently cached),
  `hms_proxy_impersonation_pool_sessions{catalog,state=active|idle}` (sessions by state),
  `hms_proxy_impersonation_session_acquire_timeouts_total{catalog}` (per-user borrow
  timeouts) and
  `hms_proxy_impersonation_session_evictions_total{catalog,reason=idle|transport_failure|user_evicted|user_capacity}`.
  The Grafana dashboard ships with a new "Impersonation Pool" section with four panels for
  these metrics.

- New Prometheus counter `hms_proxy_backend_session_acquire_timeouts_total{catalog,operation}`
  for fail-fast events on the shared backend session pool. `operation=borrow` covers regular
  RPC dispatch; `operation=reconnect` covers admin reconnect attempts that could not quiesce
  the pool. Matching panels were added to the Grafana dashboard.

### Fixed

- `Gauge` values are now stored as `AtomicLong` (via `Double.doubleToRawLongBits`) instead of
  `DoubleAdder`, giving lock-free atomic `set()`/read. The previous `DoubleAdder` path used
  `add(-current); add(value)` under a lock, which let concurrent readers observe a partial
  update between the two adds.
- Reflection cache for `ThriftReflectionCache` switched from a static `ConcurrentHashMap`
  keyed by `Class<?>` to `ClassValue` so that entries are tied to the `Class` lifecycle and
  released when the isolated runtime is reloaded. Prevents classloader leaks on repeated
  isolated-runtime reloads.
- `IsolatedInvocationBridge` and `TBase` cross-classloader conversion now cache `Method` and
  `Constructor` lookups, eliminating repeated `getMethod`/`getConstructor` reflection on hot
  paths.

---

## [v1.0.0] - 2026-04-29

## 2026-04-29

### Added

- Console log output is now also written to two file appenders: `logs/hms-proxy.log` (rolling at
  50MB with 10 backups) and `logs/hms-proxy-daily.log` (date-suffixed). Log history survives
  restarts and is available for offline analysis.

### Changed

- Rewrote the Grafana dashboard to cover all 13 exported metrics, grouped into six sections —
  Requests & Latency, Backend Operations, Routing, Rate Limiting, Metadata Filtering, Synthetic
  Read Locks. Added panels for the previously missing `hms_proxy_rate_limited_total`,
  `hms_proxy_filtered_objects_total`, and `hms_proxy_synthetic_read_lock_store_info` metrics.
- Restructured GitHub Actions release workflows around a single reusable `_release-build.yml`
  pipeline. The manual `Release` dispatch now only computes the next `vX.Y.Z` and prints
  instructions for creating a signed tag locally; pushing the tag triggers `Tag Release` which
  builds and publishes. Pushes to `main` publish a rolling `nightly` prerelease that replaces the
  previous per-commit `build-*` and dated `nightly-*` releases.

### Fixed

- The Maven artifact version on tagged commits now reflects the tag (for example,
  `hms-proxy-1.0.0.jar` at `v1.0.0`) instead of the snapshot pattern. The jgitver
  `tagVersionPattern` was hardcoded to the same expression as the non-tagged path; it is now set
  to the default `${v}`. Snapshot builds on non-tagged commits keep the existing
  `0.1.<distance>-<sha>` naming.

## 2026-04-28

### Fixed

- When the management HTTP or metastore Thrift listener cannot bind its configured `host:port`
  (for example, the port is already in use), the proxy now logs an explicit ERROR identifying
  which listener failed and why before letting the exception propagate, instead of emitting only
  a raw stack trace on its way to a non-zero exit.

## 2026-04-20

### Changed

- Replaced the per-catalog single shared backend session and `synchronized` invocation gate with a
  borrow/return pool sized by `catalog.<name>.shared-session-pool-size` (default `1`). Non-impersonated
  calls to the same catalog can now run in parallel up to the pool size instead of serializing
  through one Thrift transport. **Note:** the default of `1` preserves the previous serialized
  behavior — to actually benefit from parallelism, set `catalog.<name>.shared-session-pool-size`
  explicitly (e.g. `8` or `16`) per catalog. Higher values keep more idle Thrift sessions open to the
  backend HMS (with proportional Kerberos cost when applicable) and lengthen `reconnectShared` drains.
- **Breaking:** `synthetic-read-lock.store.mode` must now be set explicitly, both in the
  properties file and when building `ProxyConfig` programmatically. The previous silent
  `IN_MEMORY` default was unsafe for multi-instance deployments — synthetic SELECT locks on
  non-default catalogs were lost on proxy restart or load-balancer failover without any signal at
  startup. Choose `IN_MEMORY` for single-instance setups (the startup `WARN` about lost SELECT
  locks still fires) or `ZOOKEEPER` for HA. If `synthetic-read-lock.store.zookeeper.*` is
  configured, `ZOOKEEPER` is inferred. In-process builders can use the new helper
  `ProxyConfig.SyntheticReadLockStoreConfig.inMemory()`.
- Refactored configuration and operation-policy internals by splitting nested config records into
  top-level types, reorganizing the config package into topical subpackages, and decomposing the
  HMS operation registry into per-category contributors. Public behavior is unchanged outside the
  explicit synthetic-read-lock configuration requirement above.

### Fixed

- Single-shot transport-failure retry now discards only the failed pooled session instead of
  resetting the entire shared connection.
- `TApplicationException` is no longer treated as a backend transport failure, avoiding pointless
  retries against healthy servers for dispatch-level errors such as unsupported HDP wrapper RPCs.
- Silenced non-critical compile and test warnings, and added a minimal test logging configuration
  to avoid noisy "No appenders could be found" output in the test suite.

### Docs

- Documented shared-session pool tuning guidance, including the need to set
  `catalog.<name>.shared-session-pool-size` explicitly to get parallelism and the operational
  trade-offs around idle sessions, Kerberos cost, and reconnect drain time.

## 2026-04-19

### Changed

- Hardened backend health probing and `/readyz`: probes now use ephemeral sessions, `/readyz`
  checks backends in parallel, and its JSON escaping now covers control characters fully.
- Refactored routing and configuration internals into smaller components: renamed
  `RoutingMetaStoreHandler` to `RoutingMetaStoreProxy`, split `BackendCallDispatcher`,
  `RoutingHandler`, and `ProxyConfigLoader` into focused collaborators and parsers, and
  consolidated per-RPC metadata into declarative policy registries.
- Reduced package coupling across routing, config, backend, frontend, federation, and utility
  layers by moving shared types to more appropriate packages and routing against the
  `FederationOperations` interface.

### Fixed

- Fixed parallel fanout head-of-line blocking by harvesting completed futures under a shared
  deadline instead of waiting on each backend sequentially.
- Backend health probes no longer mutate live shared sessions or evict impersonation clients when
  probe timeouts drift.
- Fixed stale `capabilities.yaml` references after the `RoutingMetaStoreProxy` rename.

## 2026-04-18

### Added

- Added configuration knobs for per-request hedged-read fanout deadlines, backend-state probe
  deadlines, and impersonation-client cache sizing and idle TTL.

### Changed

- Improved routing hot paths by replacing the synchronized rate limiter with a lock-free GCRA
  implementation and caching Thrift reflection used in namespace translation and table-name
  extraction.
- Refactored routing, namespace translation, and handler wiring into smaller components to reduce
  package coupling and improve unit-test coverage.

### Fixed

- Bounded parallel fanout and backend-state probes so hung backends cannot block requests or starve
  the single-threaded poller indefinitely.
- Cancelled pending fanout futures on timeout to prevent thread-pool exhaustion.
- Fixed blocking reconnect I/O under synchronization in backend clients.
- Fixed a `ThreadLocal` leak in `RoutingMetaStoreHandler`.
- Added cycle detection in namespace translation to avoid infinite recursion on cyclic Thrift object
  graphs.

## 2026-04-15

### Added

- Added best-effort external-table drop purge that removes table data from the routed catalog
  filesystem when enabled.

### Docs

- Documented external-table drop purge configuration and behavior in both READMEs and the example
  properties file.

## 2026-04-14

### Added

- Added external-table location rewrite for routed catalogs, with the source filesystem defaulting
  to the default catalog when not configured explicitly.

### Changed

- Made configuration mode parsing case-insensitive, including view rewrite modes.

### Fixed

- Fixed view-definition compatibility handling for statistics requests that use union payloads.

## 2026-04-13

### Docs

- Expanded smoke coverage and smoke guides for view-rewrite and UDF scenarios, including the
  real-installation smoke script.

## 2026-04-07

### Added

- Added `REWRITE_TO_NON_TRANSACTIONAL` and `REWRITE_MANAGED_TO_EXTERNAL` transactional DDL guard
  modes, and renamed the existing modes for clarity.

### Fixed

- Silenced benign SASL `ERROR` logs caused by probe connections that open a socket without sending
  SASL data.

## 2026-04-06

### Changed

- Updated the packaged build to ship project dependencies in a separate `lib/` directory.

### Fixed

- Fixed Hortonworks frontend compatibility so HDP-only exceptions and `alter_partitions_req`
  payloads are translated across the classloader boundary correctly.
- Corrected ACID routing so `allocate_table_write_ids` and `get_valid_write_ids` reach the default
  backend, while transactional table creation on non-default catalogs now fails fast with a clear
  `MetaException`.

## 2026-04-05

### Changed

- Refactored request handling into an interceptor chain that separates rate limiting, lock
  handling, compatibility adaptation, and routing.

### Fixed

- Fixed request-context loss in parallel fanout tasks and removed an unbounded fanout queue.

## 2026-04-04

### Added

- Added latency-aware backend routing with per-catalog latency budgets, adaptive timeouts,
  circuit-breaker state with half-open retry, optional backend-state polling, and degraded routing
  for safe read-only fanout RPCs.
- Added request overload protection with token-bucket rate limits for client principal, source IP,
  source CIDR pools, HMS method families, catalogs, and high-risk RPC classes.
- Added dedicated protection classes for `write`, `ddl`, `txn`, and `lock` RPCs.
- Added Prometheus visibility for throttled requests via `hms_proxy_rate_limited_total` and
  `status="throttled"` in `hms_proxy_requests_total`.

### Docs

- Documented latency-aware routing knobs, per-catalog latency budgets, and the expanded `/readyz`
  backend-state payload in both READMEs and the example properties file.
- Documented overload-protection configuration and operating model in both READMEs and the example
  properties file.

## 2026-04-03

### Added

- Added a synthetic proxy read-lock shim for non-ACID `SELECT` flows on non-default catalogs.
- Added direct smoke coverage for synthetic non-transactional `NO_TXN` lock flows, including
  `CREATE TABLE`-style DB locks and partition rename/drop style locks on non-default catalogs.
- Added ZooKeeper-backed persistence for synthetic read-lock state so transactions can continue
  through another proxy instance after failover.
- Added synthetic lock observability: Prometheus metrics, active-lock gauges, handoff counters,
  store-failure counters, and dashboard panels for synthetic lock activity.

### Changed

- Persistent token-store RPCs are now handled locally by the proxy instead of being forwarded.
- Backend lock failures are now surfaced as `MetaException` results for clearer client behavior.

### Fixed

- Fixed namespace-less HMS routing policy and documented its current behavior.
- Fixed synthetic lock handling for non-transactional `NO_TXN` DDL locks on non-default catalogs,
  including `CREATE TABLE` and partition rename flows routed through Hive txn/lock APIs.
- Ensured front-door security starts before backend runtimes.
- Avoided UGI fallback before the front-door keytab login is established.
- Configured ZooKeeper SASL JAAS before token manager startup.
- Fixed the ZooKeeper integration test so environments that cannot bind local ports now skip the
  embedded `TestingServer` case instead of failing the whole suite.

### Docs

- Documented ZooKeeper token-store credentials, overrides, namespace-less routing behavior, and the
  expanded synthetic `NO_TXN` lock smoke scenarios.

## 2026-04-02

### Added

- Added management HTTP endpoints for health, readiness, and metrics.
- Added Prometheus metrics and the initial Grafana dashboard bundle.
- Added structured audit logging and Kerberos readiness checks.
- Added per-catalog access modes.
- Added support for Hortonworks `3.1.5` metastore runtimes.
- Added HDP passthrough support for table extensions and materialized views.
- Added a view-definition rewrite compatibility layer.
- Added GitHub Actions CI.

### Changed

- Separated compatibility and federation layers to simplify routing and translation flow.
- Refactored routing policy to be independent from the compatibility bridge.
- Added compatibility fallbacks for more HDP request paths.
- Cached unsupported wrapper RPC detection for Hortonworks backends.
- Aligned Curator dependencies for the fat JAR.

### Fixed

- Enabled Kerberos authentication for `ZooKeeperTokenStore`.
- Ensured the front-door ZooKeeper token store uses the keytab login user.
- Limited transactional DDL mode to managed tables.

### Docs

- Expanded observability documentation.
- Added compatibility and test matrices.
- Clarified proxyuser versus ZooKeeper configuration.
- Updated general documentation around the new management and compatibility features.

## 2026-04-01

### Added

- Added a manual HMS smoke client.
- Added a transactional DDL guard.

### Changed

- Unified transactional DDL guard configuration and behavior.
- Generalized HDP request compatibility handling.
- Improved smoke test scenarios and coverage.
- Added `jgitver`-based versioning support.

### Fixed

- Fixed several metastore routing edge cases.

## 2026-03-31

### Added

- Added the Hortonworks front-end compatibility bridge.
- Added Russian documentation and bilingual smoke guides.
- Added vendored standalone metastore JARs for supported runtimes.

### Changed

- Refactored metastore runtimes and expanded Hortonworks bridge coverage.
- Clarified transaction routing policy for multi-catalog mode.
- Pinned ACID lifecycle RPC routing to the default catalog.
- Reorganized the repository by module and package.
- Split source and tests into package-based layout.
- Added fallback to the Apache runtime for selected HDP cases.

### Fixed

- Resolved `_HOST` Kerberos principals.
- Fixed isolated Hive class loading.
- Fixed HDP isolation regressions introduced during refactoring.
- Fixed the application main-class package.

## 2026-03-30

### Docs

- Clarified front-door delegation-token proxyuser requirements.

## 2026-03-28

### Changed

- Narrowed compatibility routing that falls back to the default backend.

## 2026-03-27

### Added

- Added managed and ACID table support with regression coverage.
- Added shared backend `HiveConf` overrides.

### Changed

- Preserved backend catalog names during compatibility internalization.
- Kept default catalog names unprefixed when translating namespaces.

### Fixed

- Applied a batch of routing and compatibility fixes around multi-catalog behavior.

## 2026-03-26

### Added

- Added ZooKeeper-backed storage for token-related state.
- Added `routing.catalog-db-separator` configuration.

### Changed

- Split impersonation logic into clearer paths and refactored related request handling.

### Fixed

- Applied a broad set of fixes around token storage, routing, and request handling.

## 2026-03-25

### Added

- Added per-user caching for impersonation flows.
- Added front-door delegation-token support.
- Added test coverage for global-function handling.

### Fixed

- Fixed `get_all_functions()` and related global-function paths.
- Fixed keytab handling and several delegation-token and impersonation issues.

## 2026-03-23

### Added

- Added client keytab support.
- Added initial impersonation support.

### Fixed

- Applied the first stabilization fixes for authentication and request flow.

## 2026-03-19

### Changed

- Added debug logging and refined logging configuration.
- Updated dependencies used in the fat-JAR build.

### Fixed

- Fixed log configuration issues discovered during early packaging work.

## 2026-03-17

### Added

- Added Maven Shade Plugin support for fat-JAR packaging.

### Docs

- Expanded the security section with Kerberos and non-Kerberos configuration examples.

### Fixed

- Removed the unnecessary tools dependency from the runtime path.

## 2026-03-16

### Fixed

- Applied an early round of stabilization fixes after the initial bootstrap.

## 2026-03-12

### Added

- Initial repository bootstrap.
- First working implementation commit.

[Unreleased]: https://github.com/balookrd/hms-proxy/compare/v26.12.0...HEAD
[v26.12.0]: https://github.com/balookrd/hms-proxy/compare/v26.11.1...v26.12.0
[v26.11.1]: https://github.com/balookrd/hms-proxy/compare/v26.11.0...v26.11.1
[v26.11.0]: https://github.com/balookrd/hms-proxy/compare/v1.3.0...v26.11.0
[v1.3.0]: https://github.com/balookrd/hms-proxy/compare/v1.2.1...v1.3.0
[v1.2.1]: https://github.com/balookrd/hms-proxy/compare/v1.2.0...v1.2.1
[v1.2.0]: https://github.com/balookrd/hms-proxy/compare/v1.1.0...v1.2.0
[v1.1.0]: https://github.com/balookrd/hms-proxy/compare/v1.0.1...v1.1.0
[v1.0.1]: https://github.com/balookrd/hms-proxy/compare/v1.0.0...v1.0.1
[v1.0.0]: https://github.com/balookrd/hms-proxy/releases/tag/v1.0.0

