# Changelog

Все заметные изменения проекта документируются в этом файле.
Формат основан на [Keep a Changelog](https://keepachangelog.com/ru/1.1.0/),
и проект использует [CalVer](https://calver.org/) вида `vYY.M.PATCH` без ведущего нуля в месяце (начиная с линейки `v26.11.0`; исторические релизы `v1.0.0` … `v1.3.0` придерживались [SemVer](https://semver.org/lang/ru/)).

English version: [CHANGELOG.en.md](CHANGELOG.en.md).

## [Unreleased]

### Добавлено / Улучшено

- **Детализация авторизации Ranger, объекта и ошибки в structured audit-логе и WARN-логе отказов (`AuthorizationDecision`, `RangerMetadataAuthorizer`, `RequestObservation`, `RoutingSupport`, `RoutingMetaStoreProxy`)**:
  - В JSON-события `hms_proxy_audit` (`hms-proxy-audit.log`) добавлены поля `accessResult` (`allowed` / `denied` / `bypass`), `rangerPolicyId` (ID сматчившейся политики Ranger, включая явные deny-политики, либо `null` при default deny / ошибке / bypass), `database`, `table` и `error` (краткое `<ExceptionClass>: <message>` при ошибке), что позволяет отличать отказы доступа от остальных ошибок и видеть политику доступа без ручного сведения двух логов.
  - В `WARN`-лог отказа Ranger (`RoutingSupport.logRangerAccessDenied` в `hms-proxy.log`) добавлены `requestId` и `policyId` (`none` при default deny).

### Исправлено

- **Исправлено «залипание» новых групп AD/LDAP в дисковом кэше групп (`GroupDiskCache`, `GroupDiskCacheConfig`, `UserGroupResolver`, `ManagementHttpServer`)**:
  - Дефолтный `security.group-disk-cache.entry-ttl-seconds` снижен с `86400` (24 часа) до `300` (5 минут, вровень с `hadoop.security.groups.cache.secs`), чтобы недавно выданные группы доступа подхватывались за минуты, а не спустя сутки.
  - Введён отдельный ключ `security.group-disk-cache.stale-ttl-seconds` (дефолт `86400`, 24 часа), разделяющий окно свежести (`entry-ttl-seconds`) и срок хранения stale-резерва на диске/в памяти для fallback при сбоях AD/LDAP и рестартах; при `entry-ttl-seconds > 3600` или `0` на старте выводится `WARN`.
  - Добавлен административный эндпоинт `POST /admin/groups/invalidate` (опционально `?user=<name>`, защищён `management.allowed-client-ips`), который сквозным образом сбрасывает и `GroupDiskCache` (с немедленной записью на диск), и кэш Hadoop `Groups`.
- **Безопасный no-op для `flushCache()` от не-админов и `DIGEST-MD5` клиентов под Kerberos (`CompatibilityHandler`, `PrincipalUtil`, `FrontDoorSecurity`)**:
  - `CompatibilityHandler.handleFlushCache` больше не бросает `MetaException` для обычных пользователей и клиентов с delegation token (`authMechanism=DIGEST-MD5`) при `security.mode=KERBEROS` (в Hive Thrift IDL `void flushCache()` не объявляет исключений, из-за чего отказ приводил к `TApplicationException: Internal error processing flushCache` на клиентах): неавторизованные вызовы безопасно игнорируются как no-op без сброса кэшей прокси и без обращения к бэкенду.
  - Проверка `security.token-store-admin-principals` вынесена в общий helper `PrincipalUtil.matchesConfiguredPrincipal` и унифицирована между `FrontDoorSecurity` и `CompatibilityHandler` (поддерживаются и полные принципалы, и короткие имена в том же realm).
- **Устойчивость ZooKeeper delegation-token store и остальных ZK-клиентов при сбоях сети и SASL (`ResilientZooKeeperTokenStore`, `FrontDoorSecurity`, `ZooKeeperSyntheticReadLockStore`, `ZooKeeperCacheInvalidator`)**:
  - `FrontDoorSecurity` автоматически подменяет штатный Hive `ZooKeeperTokenStore` на `ResilientZooKeeperTokenStore`: при ошибках `NoAuth` / `AuthFailed` / `SessionExpired` / `IllegalStateException` клиент пересоздаёт `CuratorFramework` (с cooldown 5 с) и обновляет Kerberos JAAS/TGT вместо бесконечного залипания в состоянии `STARTED`.
  - Добавлено короткое fail-fast окно (5 с) при потере связи с ZooKeeper (`SUSPENDED`/`LOST`/`ConnectionLoss`), сбрасываемое сразу при `CONNECTED`/`RECONNECTED`, чтобы `TokenStoreDelegationTokenSecretManager` не удерживал монитор и потоки `TThreadPoolServer` минутами на ретраях Curator.
  - В `FrontDoorSecurity.delegationTokenMetaException` добавлено `WARN`-логирование корневой причины ошибки; `ZooKeeperSyntheticReadLockStore` и `ZooKeeperCacheInvalidator` также обновляют JAAS/переподключают клиент при `NoAuth`/`AuthFailed`.
- **Защита `GroupDiskCache` от «отравления» пустым ответом службы каталогов (`UserGroupResolver`)**: если AD/LDAP-маппинг возвращает пустой список групп без исключения, `UserGroupResolver` больше не перезаписывает ранее кэшированные группы пустым массивом на весь `entry-ttl-seconds`, а отдаёт непустую stale-запись (либо возвращает `[]` без кэширования на диск, чтобы следующий запрос повторил обращение к каталогу). Уже существующие пустые записи в `GroupDiskCache` также обходятся и переразрешаются.
- **Устойчивость ретраев Ranger при `ConcurrentModificationException` и диагностика отказов (`RangerMetadataAuthorizer`, `RoutingSupport`)**:
  - В `RangerMetadataAuthorizer.evaluateAccessWithRetry` голый `Thread.yield()` заменён на короткий backoff (`5 мс` / `10 мс`), чтобы фоновый `PolicyRefresher` успевал завершить переключение `RangerPolicyEngine`.
  - При прямых отказах Ranger в `RoutingSupport.validateExposedDatabaseAccess` / `validateExposedTableAccess` добавлен `WARN`-лог с методом RPC, каталогом, БД/таблицей, пользователем, числом и превью групп (до 20), `authMechanism` и `remoteAddress`.

## [v26.12.0] - 2026-12-01

### Добавлено / Улучшено

- **Миграция клиентских зависимостей Hadoop с 2.6 на 3.1.3 (`pom.xml`)**:
  - Все runtime-артефакты `org.apache.hadoop:hadoop-*` (`hadoop-common`, `hadoop-auth`, `hadoop-annotations`, `hadoop-hdfs-client`, `hadoop-mapreduce-client-core` и транзитивные `hadoop-yarn-*`) переведены на единую версию **`3.1.3`** вровень с `hive-standalone-metastore:3.1.3` и кластерами Apache 3.1 / HDP 3.1; серверный `hadoop-hdfs:2.6.0` заменён на клиентский `hadoop-hdfs-client:3.1.3`.
  - Устранена зависимость от ветки Hadoop 2.6 (включая `HADOOP-10786` на Java 17 и старые транзитивные `mortbay.jetty:6.1.26` / `commons-httpclient:3.1`); в `<dependencyManagement>` зафиксированы `guava:27.0-jre`, `jackson-annotations:2.18.3`, `commons-configuration2:2.8.0` и `zookeeper:3.4.8` (обход ZOOKEEPER-3188 в `3.4.13` на JDK 17) при сохранении `avro:1.12.0`, `reload4j` и без `xerces`/`log4j`.
- **Per-catalog управление circuit breaker (`catalog.<name>.circuit-breaker.enabled`)**: добавлен опциональный ключ для точечного включения/отключения circuit breaker'а по каталогу (при отсутствии наследует глобальный `routing.circuit-breaker.enabled`), что позволяет защищать удалённые WAN-каталоги, не переводя локальный default-каталог в `circuit_open`.
- **Полное покрытие метрик и обновлённая раскладка Grafana dashboard (`monitoring/grafana/hms-proxy-dashboard.json`)**:
  - Добавлены панели для всех недостающих метрик из `PrometheusMetrics`: `hms_proxy_up`, `hms_proxy_backend_last_success_timestamp_seconds`, `hms_proxy_backend_circuit_state`, `hms_proxy_catalog_fallback_total`, `hms_proxy_lock_request_split_total`, `hms_proxy_backend_delegation_token_cancels_total`, `hms_proxy_iceberg_pointer_guard_events_total`, `hms_proxy_cache_invalidation_events_published_total`, `hms_proxy_cache_invalidation_events_received_total`, `hms_proxy_cache_invalidation_errors_total`, `hms_proxy_jvm_memory_pool_committed_bytes`, `hms_proxy_jvm_memory_pool_max_bytes` и `hms_proxy_jvm_buffer_pool_count` (100% покрытие метрик `hms_proxy_*`).
  - Графики `Heap Memory Usage` и `Non-Heap Memory Usage` переведены на разбивку `sum by (instance)`, верхний ряд **Liveness & Circuit Breakers** оставлен развёрнутым, а детальные ряды свёрнуты по умолчанию (`schemaVersion: 38` для совместимости с Grafana 9.4+ и 11.x).

### Исправлено

- **Принудительное обновление Kerberos TGT при no-op `checkTGTAndReloginFromKeytab()` (обход HADOOP-10786 на Java 17)**: добавлен `security/KerberosTicketRefresh`, проверяющий локальный `KerberosTicket` (TGT) в `Subject` на порог обновления 80% и истечение срока жизни. В `OutboundKerberosUgiCache`, `IsolatedMetastoreClient` и `KeytabUgiProvider`, если `UserGroupInformation.checkTGTAndReloginFromKeytab()` молча не обновил TGT (в Hadoop 2.6.0 `isKeytab` остаётся `false` на современных JDK, так как в `Subject` хранится `KeyTab`, а не `KerberosKey`), кэшированный UGI сбрасывается и выполняется свежий keytab-логин. Ранее после истечения 10-часового TGT все новые подключения к Kerberos-бэкендам и health-пробы падали с `Failed to find any Kerberos tgt` до рестарта прокси.
- **Изоляция ретраев в health-пробе бэкенда (`CatalogBackend.probeConnectivity`)**: на копии `HiveConf` для фоновых проб и `/readyz` теперь принудительно выставляются `connect.retries=1`, `failure.retries=0` и `client.connect.retry.delay=1s` (для обоих наборов ключей `hive.metastore.*` и `metastore.*`). Ранее высокие клиентские лимиты ретраев каталога (например, `24 × 5s = 120s`) наследовались пробой, блокировали поток пробы на несколько интервалов `backend-state-polling` и вызывали ложные `TimeoutException("previous probe still running")` с открытием circuit breaker'а.
- **Логирование ошибок старта в `HmsProxyApplication.main`**: необработанные `Exception` и `Error` при загрузке конфигурации и запуске прокси (а также подсказка по флагам Kerberos на модульных JDK) теперь логируются через `LOG.error(...)` в основной лог до проброса наружу, а не только попадают в `stderr`.

## [v26.11.1] - 2026-11-29

### Добавлено / Улучшено

- **Кэширование `*_req`-вызовов чтения таблиц и партиций и синхронизация `CatalogRouter` при фоновом рефреше (`routing`)**:
  - `GetTableReqHandler` подключён к `TableMetadataCache` для не-ACID запросов без `validWriteIdList` на не-Hive-4 бэкендах (включая `serve-stale-on-error` и инвалидацию при DDL-мутациях).
  - `GetPartitionReqHandler`, `GetPartitionsReqHandler`, `GetPartitionsByNamesReqHandler` и `GetPartitionsByFilterReqHandler` подключены к `PartitionMetadataCache` с детерминированной сигнатурой запроса (`RoutingSupport.encodeQuerySignature`, вынесенной из `RoutingHandler`), включая `validWriteIdList`, `get_col_stats`, `processorCapabilities`, `withAuth`, `userName`/`groupNames`.
  - Расширен `PartitionMetadataCache.deepCopy` через `ThriftReflectionCache.deepCopy` для защитного копирования структур из изолированных classloader'ов (Hortonworks / Hive 4).
  - В `GetAllDatabasesHandler` фоновое обновление `DatabaseCacheRefresher` (при `effectiveImpersonation == null`) теперь автоматически синхронизирует таблицу маршрутизации `CatalogRouter` для `default`-каталога и `merge-with-default`-каталогов (с фильтрацией через `filterExposedDatabases`).
  - В `GetTablesExtHandler` добавлен fallback через `get_table_meta` (с фильтрацией доступа и сборкой `ExtendedTableInfo` в classloader'е запроса) для не-Hortonworks бэкендов (например, `APACHE_3_1_3`), а в `GetMaxAllocatedTableWriteIdHandler` — read-разрешение вместо write-проверки для поддержки `READ_ONLY` каталогов.
  - В `BackendCallDispatcher.performBackendCall` исключения `ThriftFailureClassifier.isUnsupportedMethod` больше не инкрементируют метрики ошибок бэкенда и не влияют на circuit breaker / admission gate.
  - Добавлена единая настройка `zookeeper.connect-string` (`ConfigParsing.resolveZooKeeperConnectString`), используемая по умолчанию для `SyntheticReadLockStoreConfigParser`, `LatencyRoutingConfigParser` (распределённая инвалидация кэша) и `SecurityConfigParser` (`hive.cluster.delegation.token.store.zookeeper.connectString` в `frontDoorConf`), если подсистемные ключи не заданы явно.

### Исправлено

- **Приоритет и изоляция слияния каталогов (`merge-with-default`) в `CatalogRouter` и `GetAllDatabasesHandler`**:
  - Вместо плоской карты `dynamicMergedDatabases` известные базы каждого `merge-with-default`-каталога теперь хранятся раздельно (`mergedCatalogDatabases`), а выбор целевого каталога выполняется строго по порядку объявления в `catalogs=`. Ранее вызов `get_all_databases` / `get_databases` (`SHOW DATABASES`) перезаписывал одноимённые базы приоритетного каталога последним каталогом в списке.
  - В `GetAllDatabasesHandler.updateMergedRoutingTable` добавлена защита от деградированного fanout: если `default-catalog` или более приоритетный `merge-with-default`-каталог не ответил в `fanoutResults`, таблицы маршрутизации менее приоритетных каталогов не обновляются, а скрытые через `expose-db-patterns` / `expose-mode` базы отфильтровываются до записи в роутер.
  - В `CatalogRouter.probeDatabaseCatalog` при временной ошибке (`UNKNOWN`) со стороны `default-catalog` или более приоритетного `merge-with-default`-каталога результат последующего каталога не кэшируется в постоянную таблицу маршрутизации.

### Изменено (Архитектурный рефакторинг — Волна 4)

- **Разрыв циклов зависимостей между пакетами и контроль архитектуры**:
  - `ImpersonationContext` перенесён из `backend` в пакет `security` (удалена циклическая зависимость `security ↔ backend`).
  - `KerberosHealthProbe` перенесён из `observability` в пакет `security` (удалена циклическая зависимость `observability ↔ security`).
  - В `MetastoreThriftServer` удалена прямая зависимость от `frontend.FrontendProcessorFactory`: конструктор принимает готовый `TProcessor`, инъекция выполняется на уровне сборки приложения (`HmsProxyApplication`, `AdditionalFrontendThriftServers`), что разрывает цикл `security ↔ frontend`.
  - Добавлен архитектурный unit-тест `PackageDependencyAcyclicityTest`, проверяющий отсутствие сильно связных компонент (SCC) среди базовых пакетов (`util`, `thriftbridge`, `config`, `observability`, `security`, `compatibility`, `backend`, `frontend`) и запрещённых зависимостей (`security → backend`, `security → frontend`, `observability → security`).
- **Унификация пулов сессий бэкенда (`backend`)**:
  - Общий цикл заимствования, валидации, адаптивной ретрай-повторки, подсчёта открытых сессий и метрик вынесен в package-private `SessionPoolExecutor` (`BackendRuntime` и `CatalogBackend.ImpersonationClient`).
  - Исправлена утечка семафора параллелизма и счётчика активных сессий `impersonationActiveSessions` в `CatalogBackend.ImpersonationClient`, возникавшая при выбросе `Error` во время проверки `probe()` на заимствованной сессии (покрыто тестом `ImpersonationClientPoolTest.borrowValidatedPropagatesErrorAndReleasesImpersonationPermit`).
- **Унификация `*_req` хендлеров маршрутизации (`routing`)**:
  - Общая логика извлечения/интернализации `catName`/`dbName`/`tblName`, проверки доступа к экспортируемым БД и вызова методов с fallback при `NoSuchMethodException`/`TApplicationException` вынесена в `RequestObjectRouting` и применена во всех 14 request-object хендлерах (`GetPartitionReqHandler`, `GetPartitionsReqHandler`, `GetPartitionsByFilterReqHandler`, `GetPartitionsByNamesReqHandler`, `GetTableReqHandler`, `GetTablesReqHandler`, `TableStatisticsReqHandler`, `GetMaxAllocatedTableWriteIdHandler`, `AddPartitionsReqHandler`, `AlterPartitionsReqHandler`, `TruncateTableReqHandler`, `DeleteColumnStatisticsReqHandler`, `AddWriteNotificationLogHandler`, `CreateTableReqHandler`).
  - Дополнительно в `GetPartitionsByNamesReqHandler` добавлена поддержка поля `catName`, а в `GetMaxAllocatedTableWriteIdHandler` — защита от мутации входящего запроса на месте через `ThriftReflectionCache.deepCopy`.

### Исправлено и изменено (Политика мутаций, Маршрутизация, View SQL, Пулы бэкендов и Iceberg REST — Волна 3B)

- **Fail-closed классификация RPC и канонизация имён (`config/operation`)**:
  - `HmsMethodNameHeuristics.deriveMutation` переведён в fail-closed: неизвестные методы по умолчанию считаются мутирующими (`true`), а не read-only.
  - В `HmsOperationPolicy` (`describe`, `replayableAfterLostReply`) добавлен fallback-поиск через `HmsMethodNames.canonicalize` (`camelCase` → `snake_case`); явно размечены как `.nonMutating()` introspection/FB303 RPC (`getName`, `getVersion`, `aliveSince`, `getStatus`, `get_catalogs`, `get_catalog`, `get_config_value`, `partition_name_*`), `isPartitionMarkedForEvent`, Hive 4 read `fetch_partition_names_req`, запросы ролей/привилегий и read-методы (`validate_resource_plan`, `find_columns_with_stats`, `find_package`, `translate_table_dryrun`), а `flushCache` размечен как `.mutating()`.
- **Безопасность маршрутизации, ReDoS-защита и `catName`/`*_req` (`routing`, `federation`)**:
  - В `NamespaceTranslator` и `CatalogRouter` рекурсивный разбор префиксов заменён на итеративный с порогом глубины (`32`); в `CatalogRouter` удалён `java.util.regex.Pattern` и внедрён линейный ReDoS-безопасный матчер Hive-шаблонов (`*`, `|`).
  - `FederationLayer.findNamespaceInArgs` проверяет согласованность каталогов по всем элементам аргумента через `NamespaceTranslator.extractDbNames`.
  - В `CatalogConfig.isWriteDbWhitelisted` (и в `CatalogAccessModeGuard`, `RefreshPrivilegesHandler`) сравнение имён баз из `catalog.<name>.write-db-whitelist` стало регистронезависимым.
  - Обработчики `*_req` и batch RPC (`AddWriteNotificationLogBatchHandler`, `AddWriteNotificationLogHandler`, `DeleteColumnStatisticsReqHandler`, `TruncateTableReqHandler`, `AddPartitionsReqHandler`, `AlterPartitionsReqHandler`, `RenamePartitionHandler`, `SetAggrStatsForHandler`, `CreateTableReqHandler`, `AlterTableHandler`) теперь маршрутизируются с учётом `catName`/`cat_name`/`catalog` без мутации исходного объекта запроса; `add_write_notification_log_in_batch` поэлементно валидирует каталог и права по `requestList` (сохраняя обязательное поле `catalog` в Hive 4), а `create_table_req` — внешние ключи `fk.pktable_db`/`fk.catName` без преждевременного снятия префикса.
  - В `SparkPlaceholderNamespace` удалена грубая проверка `message.contains("/")`, скрывавшая ошибки по партициям со слэшами (оставлены `://` и файловые path-паттерны).
- **View SQL и CTE-парсер (`federation`)**:
  - `ViewDefinitionCompatibility` ограничивает `numParts <= 16` и экранирует обратными кавычками (backticks) внешние имена БД со спецсимволами.
  - `SqlReferenceScanner.findCteNames` переведён на итеративный разбор с поддержкой `WITH RECURSIVE`, `AS MATERIALIZED`, `AS NOT MATERIALIZED` и вложенных `WITH`.
- **Пулы бэкендов, кэш outbound Kerberos UGI и изолированный рантайм (`backend`, `thriftbridge`, `frontend`, `security`)**:
  - Вынесен общий `OutboundKerberosUgiCache` с `checkTGTAndReloginFromKeytab()` и перелогином из keytab; в `IsolatedMetastoreClient` добавлен per-classloader кэш UGI через `ClassValue`.
  - В `BackendRuntime` и `CatalogBackend` read timeout на `probe()` заменяет только текущую сессию без закрытия всего idle-пула, `Error` пробрасывается с освобождением permit (`discard`), а в `BackendRuntime.close()` введён режим `draining`: новые внешние вызовы отклоняются сразу, тогда как уже поставленные отмены delegation token (`cancel_delegation_token`) доезжают до конца.
  - Исправлены классификация `"connect timed out"` / `"connection timed out"` в `ThriftFailureClassifier.isReadTimeout`, раздельный перевод `List`/`Map` в `IsolatedInvocationBridge`, хранение имён типов вместо `Class<?>` в `ThriftMethodCache.MethodKey`, child-first `getResource`/`getResources` в `MetastoreApiClassLoader`, делегация 8 `*_req`/Hive 4 RPC в `HortonworksFrontendBridge`, кэширование `ExtensionMethods` в `RoutingMetaStoreProxy`, передача per-listener `FrontendProfile` через `ClientRequestContext` (включая `Snapshot` для fanout) и очистка `clearThreadLocalMetaConf()` в `finally`.
- **Iceberg REST (`restcatalog`)**:
  - `RestCatalogServer` отдаёт ответы на HTTP `HEAD` без тела с корректным `Content-Length`; `IcebergHttpHandler` очищает `clearThreadLocalMetaConf()` в `finally`.
  - В `GuardedFileIO`, `RoutingHiveCatalog`, `IcebergRestService` и `IcebergRestServices` добавлен `PrivilegedRunner`, выполняющий операции FileIO через `UserGroupInformation.doAs` (с `OutboundKerberosUgiCache`) при `security.mode=KERBEROS`.

### Исправлено (Стабильность, Безопасность и Эксплуатация — Волна 3A)

- **Hardening `RangerMetadataAuthorizer` и `GroupDiskCache`**:
  - В `RangerMetadataAuthorizer` XML-файлы из `ranger.config-dir` теперь загружаются **до** применения явных свойств из `hms-proxy.properties` (properties больше не затираются дефолтами XML, а `"http://localhost:6080"` ставится только при отсутствии URL в обоих источниках).
  - Оживлена опция `ranger.audit.enabled`: при `true` подключается `RangerDefaultAuditHandler` и аудируется ровно один финальный результат fallback-цепочки проверок (`select` → `read` → `use`/`show`), исключая спам промежуточных `DENY`.
  - Разбор `CN=` из LDAP DN групп переведён на RFC 4514 (`extractFirstCn`, поддержка экранированных запятых `\,` и multi-valued RDN `+`); добавлена очистка ранее созданных плагинов при сбое конструктора и идемпотентный `close()` с `ReentrantReadWriteLock` против гонки с `plugin.cleanup()`.
  - В `GroupDiskCache` флаг `dirty` заменён на монотонные поколения `mutationGeneration`/`persistedGeneration` (устраняет потерю обновлений при параллельном `put()`), создаваемые каталог/файл защищаются POSIX-правами `0700`/`0600`, временные `.tmp`-файлы гарантированно удаляются в `finally`, а `loadFromDisk()` отклоняет файлы больше `64 MiB` и неподдерживаемые `payload.version()`.
- **Без-DNS IP/CIDR-матчинг и жизненный цикл старта/reload**:
  - `ClientAddressMatcher` переведён на строгий парсер числовых IPv4/IPv6-литералов без блокирующих DNS-запросов и с корректной симметричной поддержкой IPv4-mapped IPv6 CIDR (например, `::ffff:10.0.0.0/104`) без влияния на обычные IPv6 CIDR вроде `::/64`.
  - `ConfigReloadManager`: откат уже обновлённых listener'ов при сбое реконфигурации, отслеживание отката `mtime` (`!fileTime.equals(...)`) и появления отсутствовавшего файла, идемпотентное восстановление предыдущего `SIGHUP`-обработчика в `close()`.
  - `HmsProxyApplication` и `RoutingPipelineFactory`: вложенное открытие и правильный LIFO-порядок остановки ресурсов (`managementServer` и `configReloadManager` закрываются до `handler` и `router`), а также откат уже созданных пулов/ресурсов при частичном сбое сборки пайплайна.
- **Валидация конфигурации, секреты в логах и метрики**:
  - `PropertyReader` и `AdaptiveTimeoutConfig` отклоняют `NaN`/`Infinity`; `LatencyRoutingConfigParser` валидирует `min-ms <= initial-ms <= max-ms` для adaptive timeout и допустимые значения `routing.refresh-privileges.mode` (`BACKEND`, `PASSTHROUGH`, `SYNTHETIC_SUCCESS`).
  - `ProxyConfigLogger` дополнительно маскирует ключи с `passwd`, `pwd`, `passphrase`, `access.key`/`access_key`/`accesskey` и inline-пароли в URI (`scheme://user:pass@host`); `DebugLogUtil` редактирует (`<redacted>`) аргументы и результаты delegation-token и master-key RPC в `DEBUG`-логах.
  - В `PrometheusMetrics` в `exposedMetrics` добавлены 3 метрики `hms_proxy_cache_invalidation_{events_published_total,events_received_total,errors_total}`, а рендер гистограмм снимает `sample.count()` однократно (`Math.max(cumulativeCount, count)`), сохраняя инвариант `le="+Inf" == _count`.
- **Распределённая ZK-инвалидация, Rate Limiting и `CompatibilityHandler`**:
  - `ZooKeeperCacheInvalidator`: исправлен путь `"/events"` при `znode="/"`, добавлен превентивный сброс кэшей при `ConnectionState.RECONNECTED`, распространена инвалидация на `CatalogRouter` и `IcebergTablePointerGuard` через `LocalCacheInvalidator`, закрываются ресурсы при сбое конструкторов, а публикация событий вынесена в асинхронный 1-поточный executor с ограниченной очередью (`1024`).
  - Добавлен параметр `rate-limit.max-buckets` (по умолчанию `50000`, `0` — без лимита) для защиты `RequestRateLimiter.TokenBucketGroup` от неограниченного роста числа бакетов с очисткой просроченных и вытеснением самых старых по `lastSeenNanos`.
  - `CompatibilityHandler`: `get_metastore_db_uuid` больше не кэширует синтетический fallback UUID навсегда при временном сбое бэкенда; `flushCache()` в режиме `security.mode=KERBEROS` разрешается только сервисным принципалам того же realm и `GSSAPI`-админам из `security.token-store-admin-principals`.

### Изменено (Thrift/SASL DoS-защита, Management HTTP, Iceberg REST Hardening и очистка зависимостей)

- **Thrift/SASL DoS-лимиты и `remoteAddress` в `SIMPLE`-режиме (`H2`)**:
  - В `ClientSocketConfig` / `ServerConfigParser` (наследуется также `additional-frontends.*`) добавлены: `server.thrift.max-string-length-bytes` (по умолчанию `64 MiB`, `0` отключает), `server.thrift.max-container-length` (`1 000 000`, `0` отключает), `server.sasl-handshake-timeout-ms` (`10 000` мс, `0` использует `client-socket-timeout-ms`) и `server.sasl-max-frame-bytes` (`1 MiB`, `0` — лимит libthrift `100 MiB`).
  - `MetastoreThriftServer` передаёт лимиты строк/контейнеров в `TBinaryProtocol.Factory`; `FrontDoorServerSocket.TrackedSocket` применяет короткий pre-auth timeout и проверяет 5-байтовый SASL-заголовок до аллокации буфера `TSaslTransport.receiveSaslMessage()`, восстанавливая обычный тайм-аут сразу после рукопожатия.
  - В `FrontDoorSecurity.wrapWithClientRequestContext` для `SIMPLE`-подключений добавлено извлечение `remoteAddress` из нижележащего `TSocket`.
- **Hardening `ManagementHttpServer`, `SingleFlightCache` и JDK `HttpServer`**:
  - Дефолт `management.bind-host` изменён с `server.bind-host` на `127.0.0.1`; добавлены `management.allowed-client-ips` (allowlist IP/CIDR с отказом `403 Forbidden`) и `management.readyz.include-details` (по умолчанию `false`: скрывает Kerberos-принципалы, детальные ошибки Kerberos и `lastError` бэкендов в `/readyz`).
  - `/healthz`, `/readyz` и `/metrics` принимают только `GET` и `HEAD` (иначе `405 Method Not Allowed` + `Allow: GET, HEAD`); безграничная очередь заменена на `ArrayBlockingQueue(32)` с отклонением при переполнении; `SingleFlightCache.tryGet` предотвращает зависание пула потоков на медленном холодном старте `/readyz` (возвращает `503 initializing`); `backendKerberosStatus()` теперь учитывает и `metastore.thrift.sasl.enabled`.
  - Добавлен `HttpServerTimeouts.installDefaultsIfUnset()`, выставляющий `sun.net.httpserver.maxReqTime=30`, `maxRspTime=300`, `jdk.httpserver.maxConnections=256`, `sun.net.httpserver.maxIdleConnections=64`, `nodelay=true` до запуска HTTP-листенеров (если не переопределено `-D`).
- **Hardening Iceberg REST Catalog (`C4` ч. 3, `C5`, `H2`, устойчивость API)**:
  - **Fail-closed SPNEGO (`C5`) и конфликты портов**: запуск с `rest-catalog.enabled=true` и `security.mode=KERBEROS` без `rest-catalog.kerberos.principal`/`keytab` запрещён на старте; биндинг `rest-catalog` проверяется на конфликт с `server`, `management` и `additional-frontends`. `SpnegoAuthenticator` вызывает `checkTGTAndReloginFromKeytab()` перед `doAs`.
  - **DoS-защита HTTP (`H2`)**: в `RestCatalogServer` убрана `CallerRunsPolicy` (заменена на ограниченную очередь `max(64, maxWorkerThreads * 4)` и `RejectedExecutionException` без блокировки NIO `Dispatcher`); в `IcebergHttpHandler` дренирование тела на `GET`/`HEAD`/`DELETE` ограничено через `BoundedInputStream` (`413 Payload Too Large`).
  - **Единый `GuardedFileIO` в `RoutingHiveCatalog` (`C4` ч. 3)**: `HiveCatalog.fileIO` заменяется через reflection на `GuardedFileIO` с лексической проверкой URI/схемы/authority через `RestFileIoPathGuard` **до** вызова `FileSystem.get(...)` (поддерживает `fs.defaultFS`, read-only федеративный доступ default-каталога к `fs.defaultFS` остальных каталогов без `file:` и новый параметр `rest-catalog.file-io.allowed-prefixes`), лимитом чтения файлов `rest-catalog.max-metadata-file-bytes` (по умолчанию `64 MiB`), проверкой symlink-побегов (`resolvePath` / `toRealPath`), применением `rest-catalog.purge.mode` к `deleteFile` (включая `UPDATE_TABLE` `write.metadata.delete-after-commit.enabled` и `dropView`, но разрешая откат временного metadata-файла, созданного тем же запросом при `409`), и `PrefixGuardedFileIO` без `CopyOnWriteArrayList` (`AtomicInteger` + bounded список до 64 путей) со строгим `matchesStrictDescendant`.
  - **Маршрутизация, валидация и транзакционная семантика**: `IcebergHttpHandler` переведён на `getRawPath()` со строгим percent-декодером (`400` на битом `%` или `%2F` в префиксе), case-insensitive `/v1/config`, блокировкой служебных роутов `RESTCatalogAdapter` (`/v1/oauth/tokens` → `404`), `400` на пустом/`null` JSON-теле, `RESTRequest.validate()` и нечисловом `pageSize`, санитизацией `JsonProcessingException` и 500-ответов. `WriteRouteGate` отклоняет `COMMIT_TRANSACTION` (включая пустой) на non-default сервисе; `RESTCatalogAdapter.commitTransaction` при сбое второй и последующих таблиц после успешного коммита первой возвращает `500 CommitStateUnknownException` вместо `409 Conflict`.
- **Чистка транзитивных зависимостей (`pom.xml`)**:
  - Из `ranger-plugins-common` (`ranger-plugins-audit`) исключены неиспользуемые `org.elasticsearch:*`, `org.elasticsearch.plugin:*` (и конфликтный `jackson-dataformat-*:2.10.4`), `org.apache.lucene:*`, `kafka-clients`, `com.amazonaws:*`; из `hive-standalone-metastore` — `derby`, `org.datanucleus:*`, `sqlline`; из `hadoop-hdfs` и `hive-common` — `jasper-runtime`, `org.apache.ant:*`, `org.eclipse.jetty:*` и `org.mortbay.jetty:*`.

### Изменено (Релизы и версионирование)

- **Переход на CalVer (`vYY.M.PATCH`) с сохранением `jgitver`**:
  - `.mvn/jgitver.config.xml`: в `versionPattern` захардкоженная серия `1.0.` заменена на `${v}` (`${v}-${meta.COMMIT_DISTANCE}-${meta.GIT_SHA1_8}`) и отключён `autoIncrementPatch` (`<autoIncrementPatch>false</autoIncrementPatch>`), чтобы версии сборок веток следовали за актуальным базовым тегом (`v1.3.0`, затем `vYY.M.PATCH`).
  - `.github/workflows/release.yml`, `tag-release.yml`, `_release-build.yml` и `.github/scripts/gen-release-notes.sh`: workflow `Release` принимает необязательную серию `series` (`YY.M`, по умолчанию текущий месяц UTC) без ведущего нуля в месяце; `Tag Release`, `nightly` и `gen-release-notes.sh` фильтруют теги строго по формату `vX.Y.Z` (`v1.x.y` + CalVer `vYY.M.PATCH`), сохраняя непрерывную цепочку сравнений начиная с `v1.3.0`.
  - Документация (`README.md`, `README.en.md`, `CHANGELOG.md`, `CHANGELOG.en.md`, `AGENTS.md`) синхронно обновлена под CalVer.

### Исправлено (Backend, Thrift-мост и Front-door совместимость)

- **Стабильность конвертации Thrift и изоляции `ClassLoader` (`H10`)**:
  - `ThriftValueConverter`: удалён `ThreadLocal<TDeserializer>`, для `ThreadLocal<TSerializer>` введён потолок удержания буфера (`MAX_RETAINED_SERIALIZER_BYTES = 64 KiB` — крупные ответы сбрасывают увеличенный буфер `ByteArrayOutputStream`), добавлен `isThriftStructClass`, а `convertForeignThriftInfrastructureException` теперь проверяет всю иерархию суперклассов (`TApplicationException`, `TTransportException` включая `TEOFException`/`TSaslNegotiationException`, `TProtocolException`, `TException`) и защищён от циклического `cause`.
  - `IsolatedInvocationBridge.invokeByName`: исключения всегда конвертируются в parent `ClassLoader` (`IsolatedInvocationBridge.class.getClassLoader()`), чтобы `ThriftFailureClassifier` и совместимость в маршрутизации корректно классифицировали сбои даже при аргументах из child `ClassLoader`.
- **Управление сессиями бэкенда, групповая ревалидация impersonation и жизненный цикл `MetastoreApiClassLoader` (`H10`)**:
  - `CatalogBackend`: при изменении состава `groupNames` для активного пользователя старый `ImpersonationClient` вытесняется (`groups_changed`, без лишнего вытеснения при перестановке порядка групп); `ensureClientSocketTimeout` и `probeConnectivity` используют copy-on-write snapshot `volatile HiveConf` вместо in-place мутации (устранён `ConcurrentModificationException`); распознаются оба семейства ключей конфигурации Hive 3/4 (`metastore.client.socket.timeout` и `metastore.thrift.sasl.enabled` наряду с `hive.metastore.*`).
  - `BackendInvocationSession.runAfterClose`: поддерживает сцепление нескольких callback'ов через sentinel `CLOSED` (гарантируя выполнение и отмены delegation token, и освобождения слота внешней сессии).
  - `BackendRuntime`: закрыта гонка `release()` / `borrow()` / `reconnectShared()` против `close()`, а `openImpersonationSession` и `openEphemeralSession` учитываются через `activeExternalSessions` при quiescing `isolatedClassLoader`.
  - `IsolatedMetastoreClient`: `UserGroupInformation.setConfiguration` вызывается строго однократно на `ClassLoader` через `ClassValue<AtomicBoolean>`, исключая гонки с параллельными SASL-хендшейками.
  - `MetastoreApiClassLoader`: `org.apache.hadoop.util.ShutdownHookManager` (и вложенные `$*`) оставлены parent-first, чтобы per-catalog загрузчики не удерживались навсегда JVM shutdown hook'ами и executor'ом.
- **Исправления front-door мостов и проброса каталога в Hive 4 (`H10`, `C7`)**:
  - `HortonworksFrontendBridge` и `Hive4FrontendBridge`: `convertResult(null, returnType)` возвращает пустой struct только для `TBase`-классов и честный `null` для `String`, `List`, `Map`, `Boolean` и т.д.; `typedList` конвертирует каждый элемент ограничений (`SQLPrimaryKey` и др.) через `ThriftValueConverter.convertTBase` при `extension == null`.
  - `Hive4FrontendBridge` (`C7`): добавлены единые `readCatalogName` (`getCatName` / `getCatalogName` / `getCat_name`) и `qualifyDbName` во всех `handle*Req` методах (включая `drop_table_req`, `drop_partition_req`, `append_partition_req`, `get_partition_names_req` в том числе с `expr`, `get_fields_req`, `delete_column_statistics_req` и др.), не допуская потери каталога и двойного префиксирования.

### Исправлено (Кэши метаданных, Iceberg/DDL-гарды, fallback, view rewrite и fanout)

- **Целостность кэшей метаданных, фонового обновления и инвалидации (`H8`)**:
  - `DatabaseListCache` и `DatabaseMetadataCache` (`DatabaseCacheRefresher`): фоновое обновление теперь передаёт эффективный контекст имперсонации (`null` при `shared-across-users=true`, исходный пользователь при `shared-across-users=false`) через `RefreshableLoader`, фиксирует TTL после завершения загрузки, изолирует возвращаемые копии (`List.copyOf`/`new ArrayList<>` и `new Database(...)`), предотвращает воскрешение устаревших данных при конкурентной инвалидации двухфазной проверкой счётчика `generation`, восстанавливает флаг прерывания при `InterruptedException` и не засчитывает фоновые тики в клиентские метрики/rate-limit (`GetAllDatabasesHandler`, `GetDatabasesHandler`, `RoutingHandler.get_database`). Скользящий TTL (`extendExpiration` / `extendCatalogExpiration`) и opt-in режим `background-refresh` сохранены.
  - `TableMetadataCache`, `PartitionMetadataCache`, `ConfigValueCache`: добавлена двухфазная защита от stale resurrection по `generation` (включая удаление `inFlight.clear()` из `clear()`), восстановление флага `Thread.currentThread().interrupt()` для ожидающих caller-потоков и глубокая изоляция копий (в `PartitionMetadataCache.deepCopy` поддержано копирование `TBase`-объектов, включая `ColumnStatistics` и списки структур).
  - Инвалидация и сигнатуры запросов (`RoutingHandler`, `RoutingSupport`, special-case хендлеры): `Arrays.deepToString` заменён на однозначную length-delimited / type-tagged сигнатуру `encodeQuerySignature`, запрещена ложная инвалидация кэшей на read-RPC (`get_partitions_by_expr`, `get_partition_values`), добавлена пропущенная инвалидация кэшей таблиц в `AddPartitionsReqHandler`, `AlterPartitionsReqHandler`, `RenamePartitionHandler`, `ExchangePartitionHandler`, `CreateTableReqHandler`, `DeleteColumnStatisticsReqHandler`, `SetAggrStatsForHandler` и `RoutingHandler` (`delete_table_column_statistics`, `operation.mutating()` + `RoutingSupport.extractTableNames` для коллекций и `ColumnStatistics.statsDesc`), а в `AlterTableHandler` исправлена проверка cross-DB rename с сохранением имени таблицы.
- **Усиление `IcebergTablePointerGuard`, `IcebergCommitLock` и `TransactionalTableMutationGuard` (`H5`, `H6`)**:
  - Добавлен `TableObjectView` для единообразной работы с parent-CL и child-CL `Table` (напрямую и внутри `CreateTableRequest`/`AlterTableRequest`).
  - `IcebergTablePointerGuard`: переведён на `TableObjectView`, регистронезависимый `TableKey` в negative cache, получение `routedRequest.getTable()` после `setTableOnRequest` в `AlterTableHandler`, вызов `invokeDirectUnmetered` при re-read под локом, отказ `MetaException` + `read_failed` (с гарантированным освобождением лока в `finally`) при сбое чтения под локом, перенос `keepHiveEngineDescriptor` на этап после re-read под локом и в `forward_commit`, логирование исходного входящего `metadata_location` до merge, а также поддержка child-CL `EnvironmentContext` и автоматическое создание `EnvironmentContext` внутри `AlterTableRequest` для compare-and-swap на Hive 4.
  - `IcebergCommitLock`: освобождает блокировку (`release`) до восстановления флага `Thread.currentThread().interrupt()`.
  - `TransactionalTableMutationGuard`: переведён на `TableObjectView` (охватывая child-CL `create_table_req`/`alter_table_req`) и трактует таблицу без `tableType` (`null`/пустой) как managed, если в `parameters` отсутствует `EXTERNAL=TRUE`.
- **Распознавание `UNKNOWN_METHOD` и устойчивость view rewrite / hot-reload / parallel fanout (`H9`, `H13`)**:
  - `ThriftFailureClassifier.isUnsupportedMethod`: обходит цепочку `getCause()` до `MAX_CAUSE_DEPTH` без изменения `unwrap()`, обеспечивая legacy-fallback `*_req` при `TApplicationException(UNKNOWN_METHOD)`, завёрнутом в `MetaException`.
  - `ViewDefinitionCompatibility`: добавлена симметричная экстернализация ссылок на другие БД того же каталога в `EXTERNALIZE` (`externalizeDbName`, без повторного префиксирования межкаталожных или уже внешних имён) и переписывание только последнего элемента `view.catalogAndNamespace.part.(numParts - 1)`, чтобы префиксы каталога вроде `spark_catalog` оставались нетронутыми.
  - `ExternalTableLocationRewriter`: вынесен в `RoutingSupport` и пересоздаётся в `reconfigure` для полноценного hot-reload во всех special-case и generic-хендлерах.
  - `BackendRoutingController` и `FanoutExecutor`: worker-пул `fanoutExecutor` создаётся и используется только при `routing.hedged-read.enabled=true` (при `false` fanout выполняется последовательно); `CallerRunsPolicy` заменён на ограниченную очередь `max(64, poolSize * 16)` с `AbortPolicy` и обработкой `RejectedExecutionException` через `degradedRoutingPolicy`, отмена pending-задач охватывает весь цикл submit+harvest, а `RequestContext.REQUEST_ID` и `ClientRequestContext.Snapshot` пробрасываются в worker-потоки и очищаются после вызова.

### Исправлено (Целостность групп, маршрутизации БД, локов и Circuit Breaker)

- **Стабильность резолва групп и `GroupDiskCache` (`H3`)**:
  - `UserGroupResolver` теперь вызывает `Groups.getUserToGroupsMappingService().getGroups(userName)` с single-flight по имени пользователя вместо `UGI.createRemoteUser(...).getGroupNames()` (который глотал `IOException` и перезаписывал кэш пустым списком на весь TTL, делая ветку serve-stale недостижимой).
  - `GroupDiskCache.put(...)` теперь обновляет метку времени `updatedAtEpochMs`, если существующая запись истекла по `entry-ttl-seconds`, даже при неизменном составе групп (устраняет вечный cache-miss после истечения первого TTL).
- **Безопасное обновление таблицы маршрутизации `merge-with-default` (`H7`)**:
  - `CatalogRouter` заменяет список БД `default`-каталога атомарным снимком без race-окна между `clear()` и `addAll()`, а `GetDatabasesHandler` / `GetAllDatabasesHandler` при суженном паттерне или активной пользовательской имперсонации пополняют таблицу аддитивно (`mergeDatabases`) без стирания остальных баз `default`-каталога.
- **Защита локов и `SyntheticReadLockStore` (`C6`, `H12`)**:
  - `LockRoutingHandler` отклоняет не-synthetic `lock`-запросы к non-default каталогам (`MetaException`), исключая зависшие локи и риск снятия чужих локов `default`-каталога при совпадении `lockId`; проверка `CatalogAccessModeGuard` охватывает все компоненты (разрешая `SELECT` + `SHARED_READ` на `READ_ONLY`, но блокируя обходы `READ_WRITE_DB_WHITELIST` и `NO_TXN` `EXCLUSIVE`/`SHARED_WRITE` DDL-локи на `READ_ONLY`).
  - `LockHandler` больше не перезаписывает успешный `commit_txn`/`abort_txn` исключением из `finally` при сбое `releaseTxn`.
  - В `InMemorySyntheticReadLockStore` устранена гонка `create` vs `removeTxnRef`; в `ZooKeeperSyntheticReadLockStore` корректно декодируется переполнение 32-bit signed `PERSISTENT_SEQUENTIAL`; добавлен лимит активных synthetic-локов `synthetic-read-lock.max-active-locks` (по умолчанию `50000`, `0` — без лимита).
- **Исправление машины состояний Circuit Breaker (`H11`)**:
  - `ProxyRuntimeState.admitBackendCall` удерживает `halfOpenInFlight = true` и пропускает в `HALF_OPEN` строго по одной пробе за раз; ошибки параллельных старых запросов не сбрасывают флаг чужой пробы и не выставляют ложное `connected = true` при состоянии `OPEN`/`HALF_OPEN`; текстовый fallback `"timed out"` в `isTimeoutFailure` ограничен транспортными и I/O-исключениями (`TTransportException`, `IOException`), чтобы доменный `MetaException("Lock acquisition timed out")` не размыкал контур бэкенда.

### Изменено (Security Hardening)

- **Жёсткое приведение `set_ugi` и проверки сервисных принципалов к модели классического HMS**:
  - При `security.mode=KERBEROS` вызов `set_ugi(user, groups)` больше не перепривязывает `CONNECTION_UGI` транспорта и не принимает клиентские группы (`SetUgiHandler`, `FrontDoorSecurity`, `ImpersonationResolver`): эффективная идентичность определяется исключительно SASL (`GSSAPI` или `DIGEST-MD5`), а группы всегда резолвятся на стороне сервера. В режиме `NONE`/`SIMPLE` сохранено поведение `TUGIBasedProcessor`.
  - Отключён fallback на `UserGroupInformation.getCurrentUser()` при отсутствии SASL-пользователя под Kerberos; добавлена проверка Kerberos realm в `RoutingMetaStoreProxy.isServicePrincipal` (cross-realm принципалы вида `hive/evil@OTHER.REALM` больше не обходят имперсонацию и Ranger), а `PrincipalUtil.shortUserName` возвращает `null` при пустом short name. В аудит-лог выводится раздельное поле `authenticatedUser` и (при отличии в `SIMPLE`) `effectiveUser`.
- **Защита административных RPC хранилища delegation tokens и ограничение `MemoryTokenStore`**:
  - Все 8 административных RPC `LocalDelegationTokenStore` (`add_token`, `remove_token`, `get_token`, `get_all_token_identifiers`, `add_master_key`, `update_master_key`, `remove_master_key`, `get_master_keys`) по умолчанию запрещены и разрешаются только Kerberos `GSSAPI`-принципалам из нового параметра `security.token-store-admin-principals`.
  - `get_delegation_token` и `renew_delegation_token` теперь требуют SASL `GSSAPI` (перевыпуск/продление по `DIGEST-MD5` токену запрещены), `FrontDoorSecurity.close()` закрывает `localTokenStore`, а для `MemoryTokenStore` введён потолок активных токенов `security.front-door-max-memory-tokens` (по умолчанию `10000`, `0` — без лимита).
- **Строгий fail-closed в `RangerMetadataAuthorizer` и закрытие обходов на альтернативных read-RPC**:
  - `RangerMetadataAuthorizer` переведён в режим **fail-closed**: `ConcurrentModificationException` в Ranger SDK ретраится до 2 раз (всего 3 попытки), после чего доступ отклоняется; любые другие исключения SDK, пустой `ImpersonationContext` или вызовы после `close()` также отклоняются. Ошибки резолва имперсонации в `RoutingSupport` и `GetTableMetaHandler` больше не маскируются под `null`; обход Ranger оставлен явно только для сервисных принципалов того же realm.
  - Проверки Apache Ranger и `ExposurePolicy` добавлены в `TableStatisticsReqHandler` (`get_table_statistics_req`, `get_partitions_statistics_req`), `TableConstraintsHandler` (включая обе стороны `get_foreign_keys` и `get_all_table_constraints`), `GetMaxAllocatedTableWriteIdHandler` (с корректным `MetaException` по Hive IDL), `GetAllMaterializedViewObjectsForRewritingHandler`, `PartitionOps` (`isPartitionMarkedForEvent`), а также в `RoutingHandler.validateReadExposure` для `get_valid_write_ids`, `get_partitions_by_expr`, `get_partition_values`, `get_aggr_stats_for` и `get_materialization_invalidation_info` (включая `CreationMetadata.tablesUsed`).
- **Усиление защиты Thrift external-table drop purge (`FileSystemExternalTableDropPurger`, `DropTableHandler`, `PathPrefixAllowlist`)**:
  - Purge запускается только при `deleteData=true` (`args[2]`), выполняется от имени вызывающего пользователя (`createProxyUser` при включённой имперсонации с закрытием временного кэша `FileSystem.closeAllForUGI`, не затрагивая общий `serviceUgi`), проверяет совместимость схемы/authority URI лексически до обращения к `FileSystem`, квалифицирует allowlist и блокирует сам корень allowlist, `..`/`%2e`-переходы и выход через symlink'и (`resolvePath` / `toRealPath`).
- **Тестовый smoke-стенд (`smoke-stand/proxy/Dockerfile`)**: добавлены UNIX-пользователи `charlie` (группа `sales`) и `david` (группа `finance`), чтобы проверки групповых политик Ranger под Kerberos опирались на реальный серверный резолв групп вместо клиентского `--groups`.

## [v26.11.0] - 2026-11-22

### Добавлено

- **Панели Grafana и пример алерта для метрик проверки сессий**: в ряд Backend Operations дашборда добавлены панели `Backend Calls Not Replayed by Method / Phase` (`hms_proxy_backend_calls_not_replayed_total`) и `Backend Session Liveness Checks by Pool / Outcome` (`hms_proxy_backend_session_validations_total`); описание панели вытеснений impersonation-сессий дополнено причинами `stale_idle` и `stale_probe`. В README — пример алерта `HmsProxyBackendCallNotReplayed`.

- **Метрики живости прокси и бэкендов**: `hms_proxy_up`, `hms_proxy_start_time_seconds`, `hms_proxy_backend_up{backend}`, `hms_proxy_backend_last_success_timestamp_seconds{backend}`, `hms_proxy_backend_last_probe_timestamp_seconds{backend}` и `hms_proxy_backend_circuit_state{backend,state}`. Значения берутся из runtime state бэкендов (того же, что у `/readyz`) в момент опроса `/metrics`. Живость бэкендов без клиентского трафика видна только при `routing.backend-state-polling.enabled=true`; примеры алертов — в README, панели — в Grafana dashboard.

- **Лимит тела запроса Iceberg REST (`rest-catalog.max-request-body-bytes`, дефолт 16 MiB)**: тело больше лимита отклоняется с `413` до разбора JSON — по `Content-Length` или, при chunked-передаче, как только прочитано больше лимита. Раньше тело любого размера разбиралось в память целиком.

- **Поддержка системной базы данных Spark SQL `global_temp`, файловых датасорсов (path-based tables) и запросов с кавычками (`csv."hdfs://..."`)**:
  - Добавлена встроенная поддержка системной зарезервированной in-memory базы данных Apache Spark SQL `global_temp` и прямых запросов к файловым источникам данных Spark SQL (path-based tables вида `SELECT ... FROM csv.hdfs://...`, `csv."hdfs://..."` или `parquet.`/path/to/data``) в `SparkPlaceholderNamespace`.
  - При выполнении прямых файловых запросов Spark SQL и клиенты форматов таблиц (в частности Apache Iceberg `HiveTableOperations`) проверяют наличие базы или таблицы в метасторе через Thrift RPC `get_database("csv")`, `get_table(format, path)` или `get_table_req` перед чтением файлов через файловый Data Source.
  - Прокси распознает пути и URI-схемы (`hdfs://`, `s3a://`, `file://`, слэши `/`), внешние кавычки (`"`, `'`, `` ` ``), префиксы форматов с точкой (`csv."hdfs://..."`), а также стандартные форматы файлов (`csv`, `parquet`, `orc`, `json`, `avro`, `text`, `binaryfile`, `delta`, `iceberg`) и немедленно возвращает `NoSuchObjectException` до вызова проверок в Apache Ranger. Это устраняет ложные отказы в доступе `MetaException: Access denied` при `mask-unauthorized-as-not-found=false`, предотвращая фатальные падения Iceberg `RuntimeException: Failed to get table info from metastore ...` и сбои процессов загрузки данных Spark.
  - При вызовах `get_database` на имя формата (`get_database("csv")` или `get_database("csv.\"hdfs://...\"")`) и при запуске Spark-приложений (проверка `externalCatalog.databaseExists("global_temp")`) прокси немедленно возвращает `NoSuchObjectException: Database ... not found` без обращения в бэкенд HMS и без проверок в Apache Ranger.
  - Поддержан перехват пакетных запросов метаданных таблиц `get_table_objects_by_name` для псевдо-баз форматов и списков таблиц с прямыми файловыми путями.
  - Исправлен порядок валидации плейсхолдеров в `RoutingHandler`: проверки плейсхолдеров (`HivePlaceholderNamespace` для `_dummy_database`/`_dummy_table` и `SparkPlaceholderNamespace` для `global_temp`, форматов данных и path-based таблиц) перенесены в самое начало маршрутизации до вызова `validateReadExposure`.
  - В `RoutingMetaStoreProxy` добавлено распознавание `SparkPlaceholderNamespace.isSparkPlaceholderNoSuchObject` для исключения ложных `LOG.warn` при штатных проверках от Spark SQL.
  - Поддержана ранняя обработка в специализированных обработчиках (`GetTableReqHandler`, `GetTablesReqHandler`, `GetTableMetaHandler`, `TableConstraintsHandler`) и эшелонированная защита в `RoutingSupport`.
  - Добавлен smoke-скрипт `smoke-stand/run-spark-path-based-smoke.sh` для проверки сценариев прямого чтения файлов на стенде.


- **Мягкое объединение удаленных каталогов с дефолтным (`catalog.<name>.merge-with-default`)**:
  - Добавлена поддержка параметра `catalog.<name>.merge-with-default=true` для мягкого динамического объединения схем удаленного каталога с каталогом по умолчанию без статического указания списка схем и без вытеснения (shadowing).
  - Схемы, уникальные для удаленного каталога (отсутствующие в каталоге по умолчанию), автоматически становятся доступны клиентам без префикса каталога и маршрутизируются в удаленный каталог (при этом канонический доступ с префиксом `catalog__db` также сохраняется).
  - При совпадении имени базы данных в дефолтном и удаленном каталогах схема дефолтного каталога сохраняется без префикса, а удаленная схема не скрывается и остается доступной по явному префиксу (`catalog__db`).
  - Создание новых баз данных (`create_database`) без указания префикса каталога при включенном объединении гарантированно направляется в каталог по умолчанию.
  - Поддержка динамического обнаружения баз данных (on-demand lookup и фоновое обновление), валидация несовместимости с `unprefixed-databases` и запрет использования на `routing.default-catalog`.

- **Автоматизация подготовки smoke-стенда и тестирование мягкого объединения каталогов**:
  - Создан скрипт `smoke-stand/init-stand.sh` для полной автоматической подготовки свежего docker-стенда (ожидание выхода HDFS из Safemode на обоих кластерах, создание директорий `/warehouse` и `/external` с правами `1777`, предварительное создание `smoke_txn_tbl` и регистрация Iceberg-таблиц `smoke_iceberg_tbl`, `smoke_iceberg_tbl_ap` через REST writer).
  - Раннеры `scripts/run-real-installation-smoke.sh` и `scripts/run-real-installation-smoke-simple.sh` теперь автоматически вызывают `init-stand.sh` при обнаружении работающего `stand-proxy`, устраняя необходимость ручной подготовки стенда перед первым запуском.
  - Добавлено автоматическое определение Java 17 в `prepare.sh` и `run-real-installation-smoke.sh` через `JAVA_HOME`, `/usr/libexec/java_home` и системные пути Liberica/OpenJDK, предотвращающее сбои при запуске на macOS.
  - Подавлены шумные предупреждения и ошибки Hadoop-библиотек (`NativeCodeLoader`, `ShellBasedUnixGroupsMapping`, `UserGroupInformation`) в клиентском логгере `HmsMetastoreSmokeCli` и `log4j.properties`.
  - Добавлен сквозной сценарий smoke-тестирования `smoke-stand/run-merged-databases-smoke.sh` и поддержка сценария `merge_with_default` в `scripts/run-real-installation-smoke.sh` для проверки мягкого объединения каталогов без вытеснения, изоляции `create_database`, динамического включения через `SIGHUP` и проверки Safe Reload на невалидной конфигурации.

### Изменено

- **Отказ подключиться к бэкенду приходит клиенту с именем каталога**: клиент метастора сообщает его как `MetaException("Could not connect to meta store using any of the URIs provided…")`, где есть хост, но нет каталога, и прокси раньше отдавал его без изменений (на simple-стенде `create_table` в остановленный `apache` возвращал `… UnknownHostException: hms-apache`). Теперь `BackendErrorNormalizer` оборачивает такую ошибку, как и транспортные: `MetaException: Backend catalog 'apache' failed in method 'create_table' with MetaException: Could not connect …`. Класс остаётся `MetaException`, исходный текст сохраняется внутри сообщения, исходное исключение — в `cause`, поэтому outage-fallback и `ThriftFailureClassifier.isConnectFailure` его по-прежнему узнают. Клиент, который разбирал текст по началу `Could not connect to meta store`, увидит другое начало сообщения. Остальные `MetaException` и исключения из `org.apache.hadoop.hive.metastore.api` не меняются.
- **Сценарии стенда `run-database-cache-smoke.sh`, `run-news-txn-smoke.sh`, `run-schema-pattern-smoke.sh`, `run-spark-path-based-smoke.sh` и `run-unprefixed-db-and-reload-smoke.sh` работают на Kerberos-стенде** (`docker compose --env-file .env.kerberos --profile kerberos --profile hdp up -d`). Режим определяется по `KERBEROS_ENABLED` запущенного контейнера. CLI-сценарии вызывают `HmsMetastoreSmokeCli` с `--auth kerberos`, принципалом и keytab пользователя и `--server-principal hive/proxy@SMOKE.LOCAL`, а перед первым вызовом проверяют keytab через `kinit`; `run-news-txn-smoke.sh` делает `kinit` в `stand-hs2-hdp` и подключается с `principal=hive/hs2-hdp@SMOKE.LOCAL`. Добавлен `smoke-stand/proxy/hms-proxy-db-cache-kerberos.properties` (смонтирован в `docker-compose.yml`). `run-database-cache-smoke.sh` пересоздаёт только `proxy` (`--no-deps`), ждёт `/readyz` и после прогона возвращает тот конфиг, с которым прокси был запущен, — раньше он всегда возвращал `hms-proxy.properties`, что на Kerberos-стенде оставляло прокси без SASL. `run-unprefixed-db-and-reload-smoke.sh` правит конфиг, с которым запущен прокси, а не всегда `hms-proxy.properties`, и завершается ошибкой, если каталог по умолчанию в нём не `hdp`. Simple-режим сценариев не изменился.
- **`run-partition-and-rename-smoke.sh`, `run-merged-databases-smoke.sh` и `run-cross-dc-resilience-smoke.sh` тоже работают на Kerberos-стенде**, тем же способом, что пять сценариев выше. Для cross-DC добавлен `smoke-stand/proxy/hms-proxy-cross-dc-kerberos.properties` (смонтирован в `docker-compose.yml`); сценарий пересоздаёт только `proxy` (`--no-deps`) и после прогона возвращает конфиг, с которым прокси был запущен, а не всегда `hms-proxy.properties`. `run-merged-databases-smoke.sh` правит конфиг, с которым запущен прокси. `HmsMetastoreSmokeCli metadata --expect-error` теперь работает для любой операции, а не только для `rename_table` и `exchange_partition`: с ожидаемой строкой сравнивается каждое исключение цепочки причин в форме `ИмяКласса: сообщение`, а отказ подключения или логина ожидаемой ошибкой не считается.
- **Простаивающие impersonation-сессии и пользователи теперь закрываются по умолчанию**: дефолт `catalog.<name>.impersonation-session-idle-ttl-ms` изменён с `0` (никогда) на `600000` (10 минут), `catalog.<name>.impersonation-client-idle-ttl-ms` — с `0` на `1800000` (30 минут). Раньше при дефолтах каждый каталог мог держать до 128 пользователей × 4 сессии, то есть до 512 вечно открытых соединений с бэкенд-HMS, каждое — с рабочим потоком на стороне бэкенда. Прежнее поведение возвращается явным `0`. Значение меньше нового дефолта теперь сохраняется как задано (конструктор `CatalogConfig` больше не поднимает TTL до дефолта).
- Документация (`README`, `SMOKE`, `FAILOVER`, `COMPATIBILITY`, `smoke-stand/README`, `smoke-stand/TEST-MATRIX`, RU и EN) приведена к единому стилю: убраны оценочные формулировки без механизма и жирный шрифт внутри абзацев, перечни параметров сведены в таблицы, статусы матрицы `smoke-stand/TEST-MATRIX` записываются словом `pass` вместо эмодзи; тексты `semantic_risk` в `capabilities.yaml` переписаны так же. Исправлены неточности: условия ответа `503` от `/readyz` в `FAILOVER` (также `HALF_OPEN`, `degraded` и нездоровый Kerberos), кластер в примере purge внешних таблиц в `smoke-stand/README.en.md` (`namenode-b`, а не `namenode`), описание `run-spark-path-based-smoke.sh` (теперь перечислены проверки, которые сценарий действительно делает), из EN удалён устаревший пункт об отсутствии `hive-exec` у метастора. Поведение и конфигурация не менялись.

### Исправлено

- **Сбои хранилища delegation-токенов (`TokenStoreException`) рвали TCP-соединения и вешали `CloseSession` в HiveServer2**: `FrontDoorSecurity` (`issueDelegationToken`, `renewDelegationToken`, `cancelDelegationToken`) и `LocalDelegationTokenStore.removeMasterKey` не перехватывали unchecked `DelegationTokenStore.TokenStoreException`, а `RoutingMetaStoreProxy` пробрасывал любой `RuntimeException` напрямую в `TThreadPoolServer`. При деградации ZooKeeper Thrift-сервер закрывал сокет без ответа (`Error occurred during processing of message`), из-за чего `RetryingMetaStoreClient` в HiveServer2 получал `TTransportException` и уходил в цикл реконнектов (до 24 × 5 с на каждый `cancel_delegation_token`), блокируя закрытие JDBC-сессий. Теперь операции delegation-токенов оборачивают `TokenStoreException` и `IOException` в `MetaException` (как `HiveMetaStore.HMSHandler`), а `RoutingMetaStoreProxy` заворачивает неожиданные `RuntimeException` в `MetaException` (без дублирования стектрейса в `WARN` + `ERROR`), пробрасывая без обёртки только `Error`.
- **Сценарий cross-dc не ловил регрессию пробника `/readyz`**, исправленного в `56018ac`: `docker stop` даёт быстрый отказ, а не зависшую пробу, поэтому окно 503 в сценарии не открывалось ни на старом, ни на новом коде. Новый шаг 4b ставит `stand-hms-apache` на `docker pause` и 20 секунд требует от `/readyz` 200. В cross-dc-конфигах каталоги объявлены как `catalogs=apache,hdp`, чтобы зависшую пробу `apache` ждали раньше пробы `hdp`. Измерено на Kerberos-стенде: сборка без проверки `isDone()` в `BackendProbeRunner` проваливает шаг 3 раза из 3, текущий код проходит 3 из 3.
- **Порядок каталогов менялся от рестарта к рестарту**: `ProxyConfig` хранил каталоги в `Map.copyOf`, а порядок обхода такой `Map` JDK перемешивает солью, выбираемой при каждом старте JVM (на JDK 17 `{hdp, apache}` из 8 запусков 5 раз шёл как `[apache, hdp]`, 3 раза как `[hdp, apache]`). По этому порядку прокси перебирает каталоги везде: бэкенды роутера, пробы доступности, fan-out, объединённые списки баз. Маршрут он менял в одном месте: имя без префикса, которое есть в двух каталогах с `merge-with-default`, уходило в каталог, проверенный первым, и после рестарта могло уйти в другой. Теперь порядок задаёт `catalogs=`: база уходит в каталог, объявленный раньше. Остальные места, где обходятся каталоги, на исход не влияют: дубликаты `unprefixed-databases` отклоняет валидация, префиксы баз сортируются по длине.
- **`/readyz` без фонового опроса снимал прокси с балансировщика при аварии только удалённого каталога**: пробы бэкендов ждались по очереди с общим дедлайном, и уже завершившаяся проба `default-catalog` помечалась `TimeoutException: readiness probe deadline exceeded`, если общий дедлайн выбрала зависшая проба другого бэкенда. Измерено на Kerberos-стенде с `hms-proxy-cross-dc-kerberos.properties`: пока остановлен только `stand-hms-apache` (`required-for-readiness=false`), `/readyz` около 25 секунд отвечал `503`. В фоновом опросе это было исправлено в `0334a4c`, а у `/readyz` оставалась своя копия кода. Теперь оба пути используют один `routing/BackendProbeRunner`: завершившаяся проба засчитывается по своему результату, а бэкенд с невернувшейся прошлой пробой повторно не пробуется (`previous probe still running`).
- **`run-partition-and-rename-smoke.sh` падал сразу после пересоздания стенда** с `SafeModeException` на первом `create_table`: сценарий не ждал выхода namenode из safemode. Теперь ждёт (`hdfs dfsadmin -safemode wait`, под Kerberos после `kinit` по keytab namenode), отказ `dfsadmin` завершает сценарий ошибкой.
- **Проверка `run-news-txn-smoke.sh` не могла упасть при повторном прогоне**: сценарий пересоздаёт таблицы, новая транзакционная таблица снова получает write id 1, и кэш результатов запросов Hive 3 отвечал на проверочный `select ... group by` строками прошлого прогона. Измерено на Kerberos-стенде: прогон, вставивший строку с хостом `other.example.org`, напечатал `news.yandex.ru` и прошёл. Сценарий выключает кэш (`set hive.query.results.cache.enabled=false`), а при неудаче печатает фактически полученную строку.
- **Проверки «объекта нет» в `run-partition-and-rename-smoke.sh` (четыре) и `run-merged-databases-smoke.sh` (одна) не могли упасть**: они имели вид `if run_cli ... 2>/dev/null; then fail; fi` и засчитывали как отсутствие объекта любой отказ, включая недоступный прокси. Измерено: на `--uri thrift://localhost:9999` прежняя форма проходила. Теперь они ждут `--expect-error NoSuchObjectException` и на том же адресе падают с `Connection refused`, а на существующей таблице — с `get_table succeeded`.
- **Проверка split-brain в `run-cross-dc-resilience-smoke.sh` не могла упасть**: она требовала только, чтобы `create_table` в остановленный каталог `apache` завершился ошибкой, а без защиты запись падает так же — на остановленном метасторе. Теперь сценарий требует `MetaException`, называющий каталог `apache` или его хост `hms-apache`, неизменный счётчик `hms_proxy_catalog_fallback_total` для `create_table` и `NoSuchObjectException` для этой таблицы на реплике `hdp`.
- **Шаг lenient startup в `run-cross-dc-resilience-smoke.sh` проверял запуск при работающем метасторе**: `WAIT_FOR_APACHE=false` не попадала в контейнер (её не было в `environment` сервиса `proxy`), а `docker compose up proxy` без `--no-deps` поднимал остановленный `stand-hms-apache` через `depends_on`. Переменная передаётся через `docker-compose.yml`, прокси пересоздаётся с `--no-deps`, и сценарий проверяет, что `stand-hms-apache` остаётся остановленным.
- **`run-merged-databases-smoke.sh` на Kerberos-стенде молча пропускал ожидание выхода HDFS из safemode**: `hdfs dfsadmin -safemode wait` без тикета завершается с кодом 255 (`AccessControlException: Client cannot authenticate via:[TOKEN, KERBEROS]`), а `|| true` это глотал. Сценарий делает `kinit` в namenode-контейнерах и завершается ошибкой при отказе.
- **Дубли ID панелей в Grafana dashboard**: панели `Default-Catalog Routing Rate` и `Ambiguous Routing Rate` делили ID `16` и `17` с панелями таймаутов получения сессии, а ряд `Apache Ranger Authorization` — ID `1010` с рядом `Impersonation Pool`. Они получили ID `45`, `46` и `1017`; ссылки на панель по ID (`viewPanel`) и правки JSON теперь попадают в одну панель. Там же исправлена раскладка: ряды от `Routing` и ниже занимали те же строки сетки, что панели ряда `Adaptive Timeout` (заголовок `Routing` стоял на `y=80`, его панели — на `y=64`), и порядок панелей при загрузке определяла Grafana. Координаты `y` пересчитаны подряд по рядам; размеры, колонки и содержимое панелей не менялись.

- **`smoke-stand/init-stand.sh` на свежем Kerberos-стенде**: скрипт не делал `kinit` в `stand-proxy` перед запуском Iceberg REST writer'а и в namenode-контейнерах перед `hdfs dfs`, поэтому на только что созданных контейнерах падал с `Cannot read from System.in`, а metadata-файл `smoke_iceberg_tbl_ap` молча не попадал в HDFS (отказ уходил в `/dev/null`), и REST-смоук отвечал `500 NotFoundException`. Теперь оба логина выполняются, а неудачная загрузка файла завершает скрипт с ошибкой.

- **Первый вызов после обрыва соединений бэкенда больше не падает из-за мёртвых сессий в пуле**: метастор, закрывший соединения (рестарт, обрыв на его стороне), оставлял в пулах прокси сессии, которые выглядели живыми. Чтение повторялось один раз, но повтор брал из пула следующую такую же сессию и падал с `Backend catalog '<name>' failed in method '<method>' with TTransportException`; запись после коммита про повтор записей не повторялась вовсе и падала на первой же мёртвой сессии. Теперь после транспортной ошибки (кроме таймаута чтения) прокси закрывает все простаивающие сессии пула, а перед вызовом, который нельзя повторить, проверяет вызовом `getStatus` сессию, простоявшую дольше `catalog.<name>.session-validate-after-idle-ms` (новый ключ, дефолт `5000`, `0` отключает). Не закрыт обрыв между проверкой и вызовом: такая запись по-прежнему возвращает ошибку и не повторяется. Новые метрики: `hms_proxy_backend_session_validations_total{catalog,pool,outcome}`, `hms_proxy_backend_calls_not_replayed_total{catalog,method,phase}`, причины `stale_idle` и `stale_probe` у `hms_proxy_impersonation_session_evictions_total`.

- **Фоновый опрос бэкендов (`routing.backend-state-polling`) отражает недоступный бэкенд**: отказ подключиться (`MetaException("Could not connect to meta store…")`, где клиент метастора теряет `TTransportException`-причину) раньше не считался сбоем связи — бэкенд оставался `connected=true`, circuit breaker сбой не учитывал, а `/readyz` показывал `backendConnectivity: true`. Теперь его распознаёт `ThriftFailureClassifier.isConnectFailure`. Кроме того, отменённая по дедлайну проба мёртвого бэкенда продолжала держать поток пула, и пробы живых бэкендов истекали в очереди (`probe deadline exceeded`), ложно показывая их недоступными; теперь, пока предыдущая проба бэкенда не вернулась, новая для него не запускается.

- **`smoke-stand/init-stand.sh` на Kerberos-профиле**: `smoke_txn_tbl` и `smoke_iceberg_tbl` создавались без Kerberos (beeline без принципала, REST writer без SPNEGO), а ошибка уходила в `/dev/null`. На свежем Kerberos-стенде таблиц не было, и notification-смоук падал с `Internal error processing add_write_notification_log`, а REST-смоук — на отсутствии `smoke_iceberg_tbl`. Теперь скрипт аутентифицируется, проверяет таблицы после создания и при неудаче завершается с ошибкой.

- **`ALTER TABLE ... PARTITION (...) RENAME TO PARTITION (...)` через Hortonworks front door больше не падает на HDP-бэкенде с `NullPointerException`**: `RenamePartitionHandler` переводил клиентский `catName` (`hive` или имя каталога прокси) во внутреннее имя, получал `null` и отправлял бэкенду `rename_partition_req` без каталога. HDP-метастор, в отличие от `alter_table_req`/`alter_partitions_req`, передаёт `catName` этого запроса дальше без подстановки дефолта и падает на нём. Теперь пустой каталог заменяется дефолтным каталогом бэкенда (`metastore.catalog.default` / `hive.metastore.catalog.default` из `catalog.<name>.conf.*`, иначе `hive`). Позиционный `rename_partition` от front door Apache не затронут.
- **SQL-смоук стенда: блоки exchange partition и external partition location впервые выполняются**: их SQL собирался строками с экранированными `\${...}`, и в beeline уходил литерал `${managed_hdp}` (`ParseException`) — оба блока, включённые по умолчанию, не проходили ни разу. Теперь каждый проверяет по паре маркеров-результатов (`assert_file_contains_result`): exchange — что строка доехала до целевой таблицы и исчезла из исходной; external partition — что строка, записанная через партицию, читается из файла под её собственной location, а `describe formatted ... partition` отдаёт ровно эту location (прежняя проверка требовала путь, оканчивающийся именем таблицы, и пройти не могла). Обе пары увидены красными на прокси с no-op `exchange_partitions` и с потерей location у `add_partitions_req`.
- **`smoke-stand/init-stand.sh` создаёт read-таблицы SQL-смоука** (`smoke_read_hdp` в `hdp__default`, `smoke_read_ap` в `apache__default`, имена переопределяются `HMS_SMOKE_HDP_READ_TABLE`/`HMS_SMOKE_APACHE_READ_TABLE`) — через прокси, каждую через front door своего метастора, поэтому шаг не зависит от того, какой каталог default, и работает под Kerberos. Раньше на свежем стенде прогон падал с `Table not found smoke_read_hdp`. Шапки `env/sql*.env` и `smoke-stand/README.md` описывают полный порядок запуска: `init-stand.sh` с хоста, копирование fat jar в контейнер (`HMS_SMOKE_FAT_JAR`), перезапуск обоих HiveServer2 после перезапуска HDFS.
- **View, созданный поверх таблицы другого каталога, снова читается**: при записи view (`federation.view-text-rewrite.mode=REWRITE`) ссылка на чужой каталог вроде `apache__default.t` интернализовалась в имя базы чужого бэкенда (`default.t`) и сохранялась в бэкенде каталога самого view без каталога. На чтении эта ссылка превращалась в базу каталога view (`hdp__default.t`), и `select` падал с `Table not found ... in definition of VIEW`. Так же теряли каталог форма `<backend catalog>.<db>.<table>` и Spark-параметры `view.default.database` / `view.catalogAndNamespace.part.N`. Дефект существовал с появления rewrite, а наружу вышел, когда rewrite включили по умолчанию (`798f3a6`). Теперь внутреннее имя получают только ссылки каталога самого view, ссылка в другой каталог хранится во внешнем виде и возвращается клиенту без изменений. Клиент, обращающийся к бэкенду напрямую, мимо прокси, такой view не прочитает — межкаталожная ссылка существует только в пространстве имён прокси. View, созданные с межкаталожной ссылкой до исправления, уже хранят неверную ссылку (каталог в ней потерян) и должны быть пересозданы.
- **`CREATE OR REPLACE VIEW` поверх существующего view через Hortonworks front door снова переписывает текст view**: замена существующего view приходит как `alter_table_req`, и мост Hortonworks (так же и Hive 4) передаёт его в маршрутизацию с `Table` из изолированного загрузчика клиента. Rewrite текста view такой объект не узнавал и молча пропускал, поэтому в бэкенд уходили внешние имена (`hdp__default.t`), которых там нет. Через прокси такой view читался, а напрямую из бэкенда — нет. Вместе с дефектом выше это давало чередование на повторных прогонах: создание портило межкаталожную ссылку, а замена уже существующего view её не трогала. Теперь у `Table` из изолированного загрузчика переписываются те же поля, что и у обычного: `viewOriginalText`, `viewExpandedText` и параметры view. Остальная структура не конвертируется, чтобы не потерять поля, которых нет в IDL 3.1.
- **Остановка прокси закрывает все компоненты, даже если один из них упал**: `RoutingMetaStoreProxy.close()` и `RoutingHandler.close()` закрывали компоненты подряд без защиты, поэтому исключение, например при очистке Ranger-плагина, оставляло незакрытыми synthetic-локи, контроллер бэкендов, обновлятор кэша баз и `UserGroupResolver` — а с ним пропадал сброс дискового кэша групп при остановке (`persist-on-shutdown`). Теперь каждый шаг выполняется, ошибки логируются, первая пробрасывается в конце (`util/ShutdownSequence`).
- **Остановка прокси больше не ждёт простаивающих клиентов**: libthrift 0.9.3 после выхода из accept-цикла ждёт до 60 с завершения всего пула рабочих потоков, а поток на простаивающем keep-alive соединении (HiveServer2 держит такое на каждую сессию) ждёт следующего запроса до `server.client-socket-timeout-ms`. Поэтому SIGTERM при подключённом HiveServer2 висел до `server.shutdown-timeout-seconds` (30 с), после чего JVM останавливалась без упорядоченного закрытия бэкендов, а `docker stop` с таймаутом по умолчанию убивал процесс по SIGKILL. Теперь остановка listener'а закрывает чтение на всех принятых соединениях (`shutdownInput`): простаивающий поток получает EOF и выходит сразу, а запрос в процессе выполнения дорабатывает и отдаёт ответ. Касается основного и дополнительных Thrift-листенеров.
- **Нет ERROR `InterruptedException received for ExpiredTokenRemover thread` при каждой остановке под Kerberos**: Hive логирует на уровне ERROR прерывание, которое шлёт его собственный `stopThreads()`. Поставляемый `log4j.properties` отбрасывает ровно это сообщение фильтром на аппендерах; остальные ошибки того же логгера видны как раньше. Со своей конфигурацией логирования это сообщение при остановке ожидаемо и безвредно.
- **Safe Reload честно сообщает, что не применилось**: перезагрузка конфигурации меняла только маршрутизатор каталогов, слой федерации и routing-слой, а правки остальных настроек (бэкенды и их пулы, `security.*`, Ranger, rate limits, `routing.*`, листенеры, новые каталоги) молча принимались и не действовали до рестарта. Теперь такие расхождения с запущенной конфигурацией перечисляются в WARN и в результате перезагрузки (`ConfigReloadScope`), а применимая часть по-прежнему применяется. README больше не называет перезагрузку атомарной и перечисляет, что применяется без рестарта.
- **Битый файл конфигурации больше не разбирается заново каждые 5 секунд**: после неудачной перезагрузки не обновлялось запомненное время изменения файла, поэтому фоновый опрос повторял разбор и писал ERROR на каждом интервале, пока файл не исправят.
- **`access-mode` после перезагрузки действует и на synthetic write-локи**: `LockHandler` держал конфигурацию со старта, поэтому каталог, переведённый перезагрузкой в `READ_ONLY` или `READ_WRITE_DB_WHITELIST`, отклонял `create_table` и прочие записи, но продолжал выдавать write-локи. Теперь `LockHandler` читает актуальную конфигурацию.
- **Кэши списков и метаданных баз и `get_config_value` больше не сбрасываются целиком при переполнении**: когда все записи живые, вытесняется наименее давно использованная (для `get_config_value` — ближайшая к истечению) вместо полной очистки, которая разом отправляла все горячие ключи в бэкенд.
- **Контекст запроса не остаётся на потоке пула при сбое метрик или audit**: `RoutingMetaStoreProxy` очищал `ThreadLocal` с id запроса и наблюдением после записи метрики и audit-лога, поэтому их исключение оставляло контекст следующему запросу этого потока.
- **Поиск баз при `merge-with-default` больше не копит память и не уводит запросы из-за сбоя бэкенда**: кэш промахов (`negativeResolutionCache` в `CatalogRouter`) никогда не очищался от истёкших записей, поэтому каждое новое несуществующее имя, запрошенное клиентом, оставалось в памяти навсегда. Кроме того, промахом считалась любая ошибка `get_database`, включая недоступность бэкенда: на 5 секунд имя переставало резолвиться в каталог, где база на самом деле есть, и запрос уходил в дефолтный каталог. Теперь кэш ограничен (`routing.merge-with-default.negative-cache-max-entries`, дефолт `10000`; TTL вынесен в `routing.merge-with-default.negative-cache-ttl-ms`, дефолт `5000`), истёкшие записи вытесняются, промах запоминается только при `NoSuchObjectException` от каждого бэкенда, а параллельные промахи по одному имени делят одну проверку вместо отдельной на каждый запрос.
- **Изолированный рантайм Hive 4 больше не удерживает свой classloader**: кэш сериализаторов `ThriftValueConverter` для чужого libthrift хранился в `WeakHashMap` по загрузчику, но каждое значение было экземпляром классов этого же загрузчика и держало ключ, поэтому загрузчик (и его metaspace) не освобождался вопреки комментарию. Кэш перенесён в `ClassValue` по классу структуры и уходит вместе с загрузчиком; сериализатор создаётся на вызов из закэшированных конструкторов.
- **Дисковый кэш групп ограничен по числу пользователей**: `GroupDiskCache` рос без предела (под `SIMPLE`-аутентификацией имя пользователя задаёт клиент через `set_ugi`). Новый ключ `security.group-disk-cache.max-entries` (дефолт `50000`): при переполнении вытесняется пользователь, обновлявшийся раньше всех, на старте загружаются самые свежие записи. Записи старше `entry-ttl-seconds` по-прежнему хранятся для serve-stale fallback.
- **Delegation token'ы бэкенда отзываются при закрытии impersonation-сессии**: под Kerberos прокси получал у бэкенда новый delegation token на каждое открытие impersonation-сессии (включая переоткрытие после транспортного сбоя и вытеснения), но никогда его не отзывал, и токены копились в token store бэкенд-HMS до истечения максимального срока жизни. Теперь токен отзывается через `cancel_delegation_token` после закрытия сессии, а также сразу, если сессию с токеном открыть не удалось. Отзыв идёт в отдельном фоновом потоке с ограниченной очередью, чтобы не добавлять ещё один сетевой таймаут к запросу, сессия которого только что упала; при закрытии каталога очередь дорабатывается до закрытия общего пула. Новая метрика `hms_proxy_backend_delegation_token_cancels_total{catalog,outcome}`.
- **Idle TTL impersonation-сессий применяются, даже если пользователь больше не приходит**: раньше `impersonation-session-idle-ttl-ms` и `impersonation-client-idle-ttl-ms` проверялись только при следующем вызове того же пользователя, поэтому сессии ушедшего пользователя не закрывались никогда. Теперь их закрывает фоновый поток `hms-proxy-impersonation-sweep-<catalog>`. Заодно просроченные сессии больше не закрываются под блокировкой пула пользователя.
- **Повтор вызова после потери ответа только для безопасных методов**:
  - Раньше любой `TTransportException` (включая таймаут чтения и сброс соединения уже после отправки запроса) приводил к однократному повтору на свежей сессии в общем и в impersonation-пуле. Для пишущих RPC (`create_table`, `add_partition`, `alter_table`, `open_txns`, `commit_txn`, `lock` и др.) это означало возможное двойное применение операции на бэкенде.
  - Теперь сессия по-прежнему выбрасывается, но вызов повторяется, только если он не меняет состояние метастора (`HmsOperationPolicy.replayableAfterLostReply`) или запрос заведомо не был отправлен (`TTransportException` типа `NOT_OPEN`). Иначе ошибка уходит клиенту, а решение о повторе остаётся за ним. Неизвестный прокси метод считается пишущим. Выдача, продление и отзыв delegation token, а также `shutdown`/`reinitialize` не повторяются никогда.
- **Smoke `--scenario all` больше не запускает Ranger-проверки на прокси без Ranger**: `run-real-installation-smoke.sh` автоматически включал Ranger-блок, как только в env заданы пользователи или базы Ranger, даже при явном `HMS_SMOKE_RANGER_ENABLED=false`. Из-за этого kerberos-смоук стенда (`smoke-stand/env/kerberos.env`, конфиг прокси без Ranger) всегда падал на `'alice' MUST NOT see 'finance'` и оставлял базы `sales`/`finance`. Теперь явно заданный флаг главнее автоопределения; без флага поведение прежнее, `--scenario ranger` работает как раньше.
- **Circuit breaker больше не считает ответы живого бэкенда сбоем связи**: `TApplicationException` типов `UNKNOWN_METHOD` и `INTERNAL_ERROR` (последним libthrift заворачивает любую ошибку методов без объявленных исключений, например `open_txns` или `show_locks`) раньше увеличивали счётчик сбоев, помечали бэкенд недоступным и могли открыть контур для исправного каталога. Теперь сбоем связи считаются только транспортные ошибки, таймауты и рассинхронизация протокола (классификация через `ThriftFailureClassifier`).

- **Синхронизация документации и исправление валидатора свойств конфигурации**:
  - **Регистрация свойств Apache Ranger в `ProxyConfigLoader`**: в списки известных статических и per-catalog ключей (`STATIC_KNOWN_KEYS`, `PER_CATALOG_KNOWN_SUFFIXES`) добавлены все поддерживаемые свойства Ranger (`ranger.roles.enabled`, `ranger.mask-unauthorized-as-not-found`, `ranger.client.*`, `ranger.ssl.*`, `ranger.policy.*`, `ranger.config-dir`, `ranger.audit.enabled` и их kebab/dot алиасы), предотвращая ложные ошибки неизвестных параметров при `config.strict-validation=true`.
  - **Синхронизация двуязычной документации (`README.md` / `README.en.md`)**:
    - В англоязычную документацию восстановлены пропущенные разделы `## Frontend profile and runtime jars` и `## ACID / txn / lock policy`, а устаревший фрагмент конфигурации заменен на актуальный пример смешанного окружения (`## Mixed configuration example: Hortonworks front + hdp backend + apache backend + Kerberos`).
    - В оба руководства добавлен раздел `### External Table and Partition Location Rewriting & Normalization` (`federation.external-table-location-rewrite.*`).
    - В таблицы Prometheus-метрик и описания добавлены `hms_proxy_cache_refreshes_total` и метрики распределенной инвалидации ZooKeeper (`hms_proxy_cache_invalidation_events_*`, `hms_proxy_cache_invalidation_errors_total`).
    - Добавлен пример конфигурации энергонезависимого дискового кэша групп `security.group-disk-cache.*` в раздел безопасности.
  - **Синхронизация smoke-документации (`SMOKE.md` / `SMOKE.en.md`, `smoke-stand/README.en.md`)**:
    - В англоязычное руководство стенда портирован раздел `## Table/Partition Rename and Partition Exchange (run-partition-and-rename-smoke.sh)`.
    - В чеклисты smoke-тестирования добавлен сценарий 18 `Проверка беспрефиксных баз данных и динамической перезагрузки конфига` (`--scenario unprefixed` / `smoke-stand/run-unprefixed-db-and-reload-smoke.sh`).
  - **Стилистическая редактура русскоязычной документации**:
    - Выполнена стилистическая вычитка руководств (`README.md`, `SMOKE.md`, `smoke-stand/README.md`, `COMPATIBILITY.md`, `FAILOVER.md`) с устранением канцеляризмов, страдательного залога и опечаток при строгом сохранении технических идентификаторов, параметров и инвариантов.

## [v1.3.0] - 2026-10-10

### Добавлено

- **Настройка маскировки недоступных объектов в Apache Ranger (`ranger.mask-unauthorized-as-not-found`)**:
  - Добавлен параметр конфигурации `ranger.mask-unauthorized-as-not-found` (глобальный и per-catalog `catalog.<name>.ranger.mask-unauthorized-as-not-found`) со значением по умолчанию `false`.
  - По умолчанию (`false`) при запрете доступа к базам данных и таблицам в Ranger прокси выбрасывает `MetaException` с явным префиксом `Access denied: ...`. Это устраняет вводящую в заблуждение ошибку Hive `Table not found` / `Database not found` (когда HiveServer2 ошибочно интерпретировал `NoSuchObjectException` как физическое отсутствие таблицы в БД) и возвращает клиентам понятный отказ в доступе.
  - При значении `true` сохраняется строгое поведение zero-information-disclosure: недоступные объекты выбрасывают `NoSuchObjectException`, маскируя факт их существования в системе.

- **Встроенный энергонезависимый дисковый кэш групп пользователей (`security.group-disk-cache.*`)**:
  - Реализован встроенный persistent-кэш групп на диске в формате JSON для мгновенного холодного старта (zero-latency cold start) и отказоустойчивости при сбоях Active Directory / LDAP.
  - Конфигурационные параметры: `security.group-disk-cache.enabled` (по умолчанию `false`), `security.group-disk-cache.path` (путь к JSON-файлу), `security.group-disk-cache.entry-ttl-seconds` (TTL записей, по умолчанию 86400 / 24ч), `security.group-disk-cache.persist-interval-seconds` (периодический сброс в фоновом потоке, по умолчанию 60с), `security.group-disk-cache.persist-on-shutdown` (атомарное сохранение при graceful shutdown, по умолчанию `true`).
  - **Мгновенный холодный старт**: предзагрузка записей с диска при старте прокси исключает блокирующие сетевые запросы к контроллерам домена и таймауты при первом подключении пользователей.
  - **Serve-stale fallback**: при временной недоступности или сетевых сбоях контроллеров AD/LDAP прокси прозрачно отдает последние известные группы пользователя из кэша вместо блокировки доступа.
  - **Атомарная запись**: безопасная перезапись файла через `.tmp` файл и `AtomicMove` (с fallback на `REPLACE_EXISTING`), исключающая повреждение кэша при аварийном завершении питания или процесса.
  - Полноценная интеграция в единый резолвер `UserGroupResolver` с поддержкой `ImpersonationResolver` и `SetUgiHandler`.
  - Метрики Prometheus для мониторинга: запросы (`hms_proxy_cache_requests_total{cache="group_disk",result="hit|miss"}`), сбросы на диск (`hms_proxy_cache_refreshes_total{cache="group_disk",status="success|error"}`) и число активных записей (`hms_proxy_cache_entries{cache="group_disk"}`).

- **Распределённая DDL-инвалидация кэшей метаданных через ZooKeeper (`routing.cache.distributed-invalidation.*`)**:
  - Реализован механизм межсерверной синхронизации инвалидации кэшей метаданных (`TableMetadataCache`, `PartitionMetadataCache`, `DatabaseMetadataCache`) для горизонтально масштабируемых кластеров `hms-proxy` за балансировщиком нагрузки.
  - Поддержка режимов `NONE` (локальная инвалидация в пределах одного JVM процесса) и `ZOOKEEPER` (`DistributedCacheInvalidationMode`).
  - При выполнении DDL-мутаций (`alter_table*`, `drop_table*`, `truncate_table*`, `drop_database`) на любом из инстансов прокси формируется и публикуется бинарное событие инвалидации (`CacheInvalidationEvent`) в ZooKeeper под znode `routing.cache.distributed-invalidation.base-path` (по умолчанию `/hms-proxy-cache-invalidation`).
  - Все реплики `hms-proxy` отслеживают события в реальном времени через Apache Curator `PathChildrenCache` и незамедлительно вычищают закэшированные записи для затронутых сущностей.
  - **Подавление эха**: исключение повторной обработки собственных событий на ноде-источнике на основе `instance-id`.
  - **Fail-Safe защита от split-brain**: автоматический полный сброс всех локальных кэшей метаданных при переходе состояния подключения к ZooKeeper в `LOST` или `SUSPENDED`, что предотвращает отдачу устаревших схем клиентам при изоляции ноды.
  - **Фоновая сборка устаревших событий**: периодическая очистка событий в ZooKeeper (`purge-interval-ms`) старше заданного retention-окна (`event-retention-ms`, по умолчанию 5 минут).
  - Автоматический fallback на адрес `synthetic-read-lock.store.zookeeper.connect-string` при ненастроенном `connect-string` для инвалидации.
  - Новые метрики Prometheus: `hms_proxy_cache_invalidation_events_published_total`, `hms_proxy_cache_invalidation_events_received_total` и `hms_proxy_cache_invalidation_errors_total`.

- **Маршрутизация и экстернализация табличных ограничений (Table Constraints Routing & Externalization)**:
  - Реализован специализированный обработчик `TableConstraintsHandler` для всех constraint-RPC Hive Metastore:
    `get_primary_keys` (`PrimaryKeysRequest`), `get_foreign_keys` (`ForeignKeysRequest`), `get_unique_constraints` (`UniqueConstraintsRequest`), `get_not_null_constraints` (`NotNullConstraintsRequest`), `get_default_constraints` (`DefaultConstraintsRequest`), `get_check_constraints` (`CheckConstraintsRequest`), `get_all_table_constraints` (`AllTableConstraintsRequest`).
  - Обеспечено извлечение целевой базы данных и каталога из запросов (включая двустороннее определение по `foreign_db_name` / `parent_db_name` в `ForeignKeysRequest`), интернализация имен схем при обращении к бэкенду и прозрачная экстернализация полей базы данных в ответах (`table_db`, `fktable_db`, `pktable_db`).
- **Оптимизация и fast-fail для служебного плейсхолдера Hive (`_dummy_database._dummy_table`)**:
  - В соответствии с архитектурным контрактом проекта (`AGENTS.md`) знание о служебных плейсхолдерах Hive изолировано исключительно в `HivePlaceholderNamespace`.
  - Запросы метаданных к плейсхолдеру (`get_table_req`, `get_table`, `get_database`) мгновенно завершаются на уровне прокси с `NoSuchObjectException` без сетевого обращения к бэкенду метастора.
  - В `RoutingMetaStoreProxy` добавлено тихое логирование (уровень `DEBUG` вместо `WARN` со стектрейсом в `client-error/proxy-error`) и подавление регистрации ошибки в метриках прокси.

- **Жесткий маппинг схем на удаленные каталоги (`catalog.<name>.unprefixed-databases`)**:
  - Позволяет экспонировать выбранные базы данных из удаленного каталога в объединенном пространстве имен напрямую без префикса каталога (например, `beemetrics` вместо `remote__beemetrics`).
  - При наличии одноименной базы данных в каталоге по умолчанию (`default-catalog`), схема из удаленного каталога автоматически вытесняет (shadowed) локальную базу в списках `get_all_databases` и `get_databases`.
  - Все операции чтения, записи и DDL (`get_database`, `get_table`, `get_partitions`, `create_table`, Iceberg REST write gate и блокировки) прозрачно маршрутизируются в указанный удаленный каталог.
  - Строгая валидация при загрузке: запрет wildcards (`*`, `%`, `?`), запрет настройки на `default-catalog` и проверка коллизий схем между удаленными каталогами.
- **Динамическая перезагрузка конфигурации без перезапуска сервиса (`ConfigReloadManager`)**:
  - Автоматическое отслеживание изменений файла конфигурации по таймеру (`config.reload.poll-interval-seconds`, по умолчанию 5 секунд; `0` для отключения).
  - Поддержка сигнала `SIGHUP` (`kill -HUP <pid>`) для мгновенной перечитки файла конфигурации.
  - Безопасная перезагрузка (Safe Reload): при синтаксических или валидационных ошибках в обновленном файле сервис не падает, а продолжает надежно работать на предыдущей конфигурации с подробным логированием ошибки.
  - Атомарное обновление подсистем на лету: переконфигурация `CatalogRouter`, `FederationLayer` и полная инвалидация кэшей метаданных (`DatabaseListCache`, `DatabaseMetadataCache`, `TableMetadataCache`, `PartitionMetadataCache`).
- **Smoke-тестирование беспрефиксных схем и динамической перезагрузки**:
  - Создан автономный сценарий `smoke-stand/run-unprefixed-db-and-reload-smoke.sh` для Docker-стенда, проверяющий маршрутизацию схем без префикса, вытеснение (shadowing) одноименных схем в `default-catalog`, DDL-операции, Safe Reload по сигналу `SIGHUP` при сбойной конфигурации и восстановление исходного состояния.
  - Добавлен сценарий `--scenario unprefixed` в раннер `scripts/run-real-installation-smoke.sh` (и автоматическое включение в `--scenario all` при наличии `HMS_SMOKE_UNPREFIXED_DB`).
  - Добавлены переменные `HMS_SMOKE_UNPREFIXED_*` в шаблоны `scripts/hms-real-installation-smoke.{simple,kerberos}.env.example`.

- **Валидация неизвестных параметров конфигурации и структурированное логирование при старте**:
  - **Обнаружение неизвестных свойств и опечаток (Unknown Configuration Properties Detection & Fail-Fast)**:
    - Реализован строгий трекинг обращений к свойствам в `PropertyReader` и выявление нераспознанных или ошибочных ключей в `ProxyConfigLoader`.
    - При наличии опечаток (например, `server.ports=9083` или `catalog.main.access_mode=READ_ONLY`) прокси выдает информативное сообщение с подсказкой наиболее вероятного правильного ключа на базе расстояния Левенштейна (*«Unrecognized configuration property: 'server.ports' (did you mean 'server.port'?)»*) и завершается с ошибкой на старте, предотвращая молчаливую деградацию настроек в значения по умолчанию.
    - Добавлен параметр `config.strict-validation` (по умолчанию `true`). При установке `false` прокси не падает на старте, а выводит предупреждение `WARN` со списком неизвестных ключей.
    - Обеспечена поддержка динамических и открытых префиксов Hadoop/Hive (`backend.conf.*`, `catalog.<name>.conf.*`, `security.front-door-conf.*`, `catalog.<name>.expose-table-patterns.*`, `rate-limit.source-cidr.*`).
    - Поддержаны алиасы `routing.cache.table-metadata.*` и `routing.cache.partition-metadata.*` наряду с `routing.table-metadata-cache.*` и `routing.partition-metadata-cache.*`, а также `catalog.<name>.standalone-metastore-jar` (для `catalog.<name>.backend-standalone-metastore-jar`) и `security.outbound-*` (`security.outbound-principal`, `security.outbound-keytab` для `security.client-*`).
  - **Структурированный вывод эффективной конфигурации (`ProxyConfigLogger`)**:
    - На уровне `INFO` при запуске формируется полный, древовидный отчет обо всех примененных настройках: основные и дополнительные слушатели, параметры безопасности, пулы потоков, таймауты сокетов и TCP keepalive, конфигурация каждого каталога (режимы доступа, фильтры баз/таблиц, пулы сессий, квоты, fallback), REST-каталог, HTTP management, resilience-подсистемы (кэши, adaptive timeouts, circuit breaker, background refresh), Rate Limiting, Ranger и DDL guard.
    - Безопасное маскирование чувствительных данных: значения параметров, содержащих `password`, `secret`, `credential`, `token`, `private` или `keytab-password` (включая HiveConf и front-door-conf), автоматически заменяются на `******`.
- **Локализация служебных и конфигурационных RPC метастора (Группа 1: Introspection & Validation)**:
  - **`getMetaConf(key)` и `setMetaConf(key, value)`**:
    - Обрабатываются локально на уровне прокси в `CompatibilityHandler` и `MetastoreCompatibility`.
    - `setMetaConf` сохраняет параметры в изолированной per-connection сессии клиента (`ClientRequestContext`), не мутируя разделяемые соединения в backend connection pool метастора и предотвращая ошибку `requires explicit namespace ownership` в multi-catalog окружениях.
    - Поддерживается строгая валидация типов значений через `MetastoreConf.ConfVars.validate(...)` и белые списки конфигурации metastore (`metaVars`).
    - `getMetaConf` считывает значение из сессии текущего соединения, либо из конфигурации каталога по умолчанию (`hiveConf`), либо дефолтное значение metastore, устраняя лишние сетевые вызовы к HMS.
  - **`partition_name_has_valid_characters(part_vals, throw_exception)`**:
    - Обрабатывается полностью локально в памяти через `MetaStoreUtils.partitionNameHasValidCharacters` / `validatePartitionNameCharacters` с поддержкой `whitelist.pattern` из конфигурации каталога по умолчанию.
  - **`get_metastore_db_uuid()`**:
    - Инициализируется один раз при первом обращении к `defaultBackend` (с детерминированным fallback на базе UUID прокси при сбое бэкенда) и кэшируется в `cachedDbUuid` (`AtomicReference`), мгновенно обслуживая последующие запросы Spark и других аналитических движков без сетевых задержек.
  - **`flushCache()`**:
    - Локально сбрасывает все внутренние кэши `hms-proxy`: `ConfigValueCache`, `DatabaseListCache`, `DatabaseMetadataCache`, `TableMetadataCache`, `PartitionMetadataCache`, а также отрицательный кэш `IcebergTablePointerGuard`.
    - Отправляет best-effort вызов `flushCache()` на бэкенд по умолчанию, не приводя к сбою клиента при недоступности бэкенда.
- **Пакет отказоустойчивости для cross-DC / WAN топологий (Cross-DC & WAN Resilience)**:
  - **Lenient Startup (`catalog.<name>.startup-mode=STRICT|LENIENT`)**:
    - Позволяет сервису hms-proxy успешно запускаться и обслуживать запросы даже при полной недоступности вторичных/удаленных каталогов метастора на момент старта.
    - Сессии к таким каталогам открываются лениво при поступлении первого запроса или при восстановлении сетевой связности.
    - Для дефолтного каталога (`routing.default-catalog`) гарантируется режим `STRICT` (недопустимость запуска без ключевого каталога).
  - **Гранулярная оценка готовности `/readyz` (`catalog.<name>.required-for-readiness`, `management.readyz.require-all-catalogs`)**:
    - Эндпоинт `/readyz` теперь дифференцирует каталоги: сбой вторичного каталога с `required-for-readiness=false` возвращает HTTP 200 `{"status":"ready"}`, предотвращая снятие локального прокси балансировщиком нагрузки (local LB).
    - В теле ответа `/readyz` для каждого бэкенда явно возвращается поле `"requiredForReadiness": true|false`, а агрегированное поле `"backendConnectivity"` учитывает только критичные для готовности каталоги.
    - Добавлен глобальный выключатель `management.readyz.require-all-catalogs=false`, позволяющий при необходимости игнорировать статус любых не-дефолтных каталогов в `/readyz`.
  - **Кэширование метаданных таблиц и разделов (Table & Partition Metadata Caches)**:
    - Реализованы потокобезопасные кэши `TableMetadataCache` (`routing.cache.table-metadata.*`) и `PartitionMetadataCache` (`routing.cache.partition-metadata.*`) для минимизации задержек через WAN-каналы.
    - Кэширование охватывает `get_table`, `get_partition*`, `get_part_specs*` с SingleFlight дедупликацией параллельных запросов (защита от cache stampede) и LRU-вытеснением.
    - Из кэша всегда возвращаются глубокие защитные копии (defensive copy через `ThriftReflectionCache.deepCopy`), исключающие порчу закэшированного состояния мутирующими операциями вызывающего кода.
    - Автоматическая инвалидация кэшей при выполнении DDL-операций (`alter_table*`, `drop_table*`, `truncate_table*`).
  - **Режим Serve-Stale-on-Error (`routing.cache.serve-stale-on-error`, `stale-grace-period-ms`)**:
    - При сбоях сетевого подключения к удаленному бэкенду (transport failure, timeout, broken pipe) кэш выдает устаревшие метаданные (stale) в течение настраиваемого интервала (`stale-grace-period-ms`, по умолчанию 5 минут), обеспечивая бесперебойность read-only запросов пользователей.
  - **WAN Concurrency Governor (`catalog.<name>.max-concurrent-calls`, `concurrency-timeout-ms`)**:
    - Защита каналов между ЦОД от перегрузки: ограничение числа одновременных in-flight вызовов к удаленному метастору на базе справедливых семафоров.
    - При превышении лимита вызовы ожидают свободный слот в очереди до `concurrency-timeout-ms`, после чего отклоняются с информативным `MetaException`.
  - **Catalog Shadow / Replica Fallback (`catalog.<name>.fallback-catalog`, `fallback-on-outage`)**:
    - Прозрачное автоматическое переключение read-only запросов на локальную теневую реплику (`fallback-catalog`) при обнаружении аварии основного удаленного каталога (открытый circuit breaker или ошибки сети/таймаутов).
    - Защита от расхождения данных: мутирующие методы (`mutating=true`) гарантированно не перенаправляются на fallback-каталог, предотвращая split-brain и скрытую запись в реплику.
    - Добавлена Prometheus-метрика `hms_proxy_catalog_fallback_total{primary_catalog,fallback_catalog,method}`.
  - **Сквозное smoke-тестирование Cross-DC на стенде (`smoke-stand/run-cross-dc-resilience-smoke.sh`)**:
    - Добавлен автоматизированный сценарий проверки на живом compose-стенде: валидация кэшей таблиц и разделов (hit/miss), автоматической DDL-инвалидации при `alter_table`, режима serve-stale-on-error при искусственной остановке удаленного метастора, гранулярного эндпоинта `/readyz` (HTTP 200 при сбое неблокирующего каталога), shadow fallback на локальную реплику с защитой от split-brain, а также lenient-старта при полностью выключенном вторичном бэкенде.
    - В CLI-утилиту `HmsMetastoreSmokeCli` добавлена операция `alter_table` для тестирования DDL-модификаций метаданных таблиц.
    - Добавлен конфигурационный профиль стенда `smoke-stand/proxy/hms-proxy-cross-dc.properties` и обновлен `entrypoint.sh` для поддержки опционального ожидания вторичных каталогов (`WAIT_FOR_APACHE`).

### Исправлено

- **Устранение ошибок листинга таблиц при запрете или скрытии баз данных (`NoSuchObjectException` в `get_all_tables`)**:
  - Ранее при попытке клиента запросить список таблиц (`get_all_tables`, `get_tables`, `get_tables_by_type`, `get_table_objects_by_name`, `get_materialized_views_for_rewriting`, `get_tables_req`, `get_tables_ext` и др.) в базе данных, к которой у пользователя нет прав доступа (Ranger/authorizer) или которая скрыта федеративным уровнем (`FederationLayer`), прокси выбрасывал `NoSuchObjectException`.
  - Так как Thrift IDL метастора не объявляет `NoSuchObjectException` для списочных методов таблиц (их Thrift-сигнатура содержит только `MetaException`), Apache Thrift оборачивал исключение в фатальный `TApplicationException: Internal error processing get_all_tables`, приводя к сбоям клиентов (DataGrip, Beeline, HiveServer2, BI-инструменты).
  - В `RoutingHandler`, `GetTablesReqHandler` и `GetTablesExtHandler` добавлена проверка доступности схемы через `RoutingSupport.isDatabaseAccessible`: если база недоступна или скрыта для текущего пользователя, прокси немедленно возвращает пустой список (`Collections.emptyList()` / пустой `GetTablesResult`), полностью воспроизводя эталонное поведение Apache Hive Metastore и предотвращая сбои клиентов.
- **Защита от ConcurrentModificationException в движке политик Ranger (`RangerMetadataAuthorizer`)**:
  - В Ranger SDK 2.5.0 фоновый поток `PolicyRefresher` обновляет внутренние коллекции политик и оценщиков (`RangerPolicyRepository`), что при конкурентной оценке прав клиентских потоков могло приводить к `ConcurrentModificationException` в `RangerPolicyEvaluator` / `RangerDefaultPolicyEvaluator.isMatch`.
  - В `RangerMetadataAuthorizer` оценка прав обернута в защищенный механизм `evaluateAccessWithRetry`: при возникновении `ConcurrentModificationException` выполняется короткая уступка кванта процессора (`Thread.yield()`) и однократный повтор проверки прав.
  - В случае повторного сбоя реализован безопасный fallback (`fail-open` для чтения с предупреждением `WARN` в логе), предотвращающий аварийное прерывание клиентских сессий и сбои Hive Thrift API.
- **Отключение опроса ролей Ranger и подавление логов для Ranger 1.x / HDP 3.1 (`ranger.roles.enabled`)**:
  - Устранен спам сотен сообщений `ERROR RangerAdminRESTClient: Error getting Roles; exception: ... response: 404` в час при работе со старыми версиями Apache Ranger (например, Ranger 1.x в HDP 3.1.0), в которых отсутствует REST API эндпоинт `/service/roles/download/{serviceName}`.
  - Добавлен конфигурационный флаг `ranger.roles.enabled` (глобальный) и `catalog.<name>.ranger.roles.enabled` (per-catalog), по умолчанию `true`. При установке `false` прокси инициализирует плагин с `NoOpRolesRangerAdminClient`, полностью исключая холостые HTTP-запросы за ролями и снижая сетевую нагрузку.
  - В `log4j.properties` уровень логирования для `org.apache.ranger.admin.client.RangerAdminRESTClient` повышен до `FATAL`, гарантируя чистоту логов даже при включенном опросе ролей со старыми версиями Ranger.
- **Отказоустойчивость сессий с Delegation Token и привязка сигнатуры токена (`metastore.token.signature`)**:
  - Устранена ошибка `Unable to open isolated backend metastore client for catalog <catalog> with delegation token for user '<user>'`, из-за которой Spark-приложения (`HiveDelegationTokenProvider`) и другие клиенты не могли получить токен метастора и падали при выполнении задач в YARN с `GSSException: No valid credentials provided (Failed to find any Kerberos tgt)`:
    1. **Автоматический fallback на прямое Kerberos-подключение в `BackendRuntime`**: При сбое открытия сессии с полученным delegation token (`sessionFactory.openImpersonating(..., delegationToken)`) прокси логирует предупреждение (`WARN`) и автоматически выполняет fallback на прямое Kerberos-соединение (по keytab прокси через `loginUserFromKeytabAndReturnUGI` с последующим `set_ugi(userName, groupNames)`), предотвращая сбои запросов пользователей при проблемах с SASL DIGEST-MD5 на бэкенде.
    2. **Поддержка сигнатуры сервиса токена (`metastore.token.signature` / `hive.metastore.token.signature`)**: В `IsolatedMetastoreClient` и `BackendInvocationSession` при декодировании токена из URL-строки добавлена корректная привязка имени сервиса токена к настроенной сигнатуре метастора (`token.setService(...)`). Это обеспечивает корректный поиск токена через `DelegationTokenSelector` в `HiveMetaStoreClient` и исключает ложное переключение клиента на Kerberos GSSAPI при наличии сигнатуры токена в конфигурации.

- **Авторизация по группам Active Directory / LDAP в Apache Ranger (AD/LDAP Group Resolution & Matching)**:
  - Исправлена проблема, из-за которой политики Apache Ranger на основе групп пользователей не применялись при аутентификации через Kerberos или при вызове `set_ugi`:
    1. **Серверный резолвинг групп при Kerberos-аутентификации**: В `ImpersonationResolver` для аутентифицированных клиентов (`remoteUser != null`) группы пользователя больше не остаются пустыми — они автоматически разрешаются через сервис сопоставления групп Hadoop (`UserGroupInformation.createRemoteUser(userName).getGroupNames()`).
    2. **Дорезолвивание групп при `set_ugi`**: В `SetUgiHandler` и `ImpersonationResolver` при получении вызова `set_ugi(user, [])` с пустым списком групп выполняется автоматическое дорезолвивание членства пользователя в группах через Hadoop UGI.
    3. **Нормализация регистра и Distinguished Name (DN) групп для Ranger**: Движок политик Apache Ranger чувствителен к регистру (case-sensitive) и обычно хранит имена групп в нижнем регистре (`sales`, `domain users`), тогда как Active Directory / LDAP возвращает группы в исходном регистре (MixedCase) либо в формате DN (`CN=Sales,OU=Groups,DC=example,DC=com`). В `RangerMetadataAuthorizer` добавлена нормализация групп (извлечение CN из DN и автоматическое добавление вариантов в нижнем регистре `toLowerCase(Locale.ROOT)`), благодаря чему политики сопоставляются надежно независимо от формата и регистра групп в Active Directory / LDAP.
    4. **Передача конфигурации сопоставления групп (`security.front-door-conf.*`)**: В `FrontDoorSecurity` обеспечена передача параметров front-door конфигурации (включая `hadoop.security.group.mapping`) в глобальный UGI-контекст процесса даже при `security.mode=NONE`.

- **Маршрутизация вызовов первичных и внешних ключей (`get_primary_keys`, `get_foreign_keys` и constraints)**:
  - Устранена ошибка `MetaException: Operation get_primary_keys requires explicit namespace ownership...`, возникавшая при запросах метаданных ограничений таблиц от HiveServer2 / Qlik для таблиц во вторичных федеративных каталогах.
  - Все методы ограничений целостности теперь маршрутизируются в целевой каталог таблицы, а возвращаемые структуры (`SQLPrimaryKey`, `SQLForeignKey` и др.) содержат корректно экстернализованные имена схем клиента.
- **Устранение шума в логах и ложных ошибок метрик для служебных запросов `_dummy_database._dummy_table`**:
  - Устранены десятки тысяч сообщений `WARN client-error/proxy-error` со стектрейсами `NoSuchObjectException` при обращениях HiveServer2 к служебному плейсхолдеру `_dummy_database._dummy_table`.
  - Запросы обрабатываются на уровне прокси, логируются в `DEBUG` и не искажают счётчики ошибок в мониторинге.

- **Нормализация dot-separated префиксов и имен схем в `CatalogRouter` для ODBC-клиентов (Qlik, Simba/Cloudera ODBC)**:
  - Исправлена маршрутизация запросов к удаленным каталогам при обращении ODBC-клиентов (в частности Qlik через Cloudera/Simba ODBC), когда HiveServer2 преобразует символы подчёркивания `_` в шаблонах и квалификаторах в точки `.` (`MetadataOperation.convertPattern`), приводя к именам вида `bt..acp.clc` или шаблонам `@hive#bt..acp.clc`.
  - В `CatalogRouter.normalizeExternalDbName` добавлена нормализация префиксов каталогов, разделённых двойной точкой (`<catalog>..`), в канонический вид (`<catalog>__`).
  - В `CatalogRouter.resolveDatabase` и `resolvePattern` добавлено распознавание dot-separated префиксов каталогов и обратное преобразование точек в подчёркивания во внутреннем имени базы данных бэкенда (`acp.clc` -> `acp_clc`) для точных имен (не содержащих подстановочных символов `*` и `%`).
  - Это предотвращает ошибочную маршрутизацию таких запросов в `defaultCatalog` (где база отсутствует) и устраняет ошибки `Database does not exist` при выполнении запросов метаданных.
- **Исправление Hive pattern matching в `CatalogRouter` для ODBC/JDBC-клиентов (Qlik, Simba ODBC)**:
  - Исправлена ошибка в `CatalogRouter.compileHivePattern`, из-за которой ODBC-клиенты (в частности Qlik через Simba ODBC) не видели список схем и таблиц, содержащих подчёркивания `_` в именах (например, `edo_reporting_dm`, `domain_edo_beedocs_dm`, `bt__crm`).
  - При обработке SQL LIKE запросов драйверов HiveServer2 (`MetadataOperation.convertPattern`) преобразует подчёркивание `_` (wildcard одного символа в SQL) в точку `.` (wildcard одного символа в regex). Ранее `compileHivePattern` экранировал символ `.` как литеральную точку `\.`, что приводило к удалению схем и таблиц на этапе пост-фильтрации `matchesHivePattern`.
  - Точка `.` в `compileHivePattern` теперь сохраняется как регулярный wildcard любого символа `.` (в точности как в нативном Hive Metastore `ObjectStore`), обеспечивая корректное сопоставление dot-separated паттернов с именами схем и таблиц.
- **Поддержка запросов Hive 4 с явным каталогом и устранение конфликтов пространств имен (Hive 4 Catalog Wrappers)**:
  - **`GetTableRequest` / `GetPartitionRequest` в `FederationLayer`**: устранена ложная ошибка конфликта каталогов (`Catalog 'hive' conflicts with namespace '...' owned by catalog '...'`), возникавшая при обращении клиентов Hive 4 к удаленным федеративным таблицам (например, `bt__sales.orders`), когда клиент HiveMetaStoreClient автоматически подставляет `catName = "hive"` (или значение `defaultCatalog`) во все request-структуры. Теперь дефолтный каталог клиента не конфликтует с квалифицированной схемой удаленного каталога.
  - **`GetDatabaseObjectsRequest` и `GetDatabaseRequest` в `Hive4FrontendBridge`**: добавлена поддержка явного `catalogName` в request-структурах Hive 4. Для удаленных каталогов имя схемы транслируется с префиксом каталога, а для дефолтного каталога/hive сохраняется корректный fanout.
  - **Лидирующие wildcard-маски с фреймингом каталогов в `CatalogRouter`**: в `backendDatabasePattern` исправлена утечка фрейминга `@hive#` при запросах с шаблонами, начинающимися с маски (например, `SHOW DATABASES LIKE '*sales*'`, приходящий как `@hive#*sales*`). Теперь паттерн корректно нормализуется до `*sales*` перед отправкой на удаленный метастор.
- **Трансляция паттернов баз данных при fanout-запросах для удаленных каталогов (get_databases / get_table_meta)**:
  - Устранена проблема, из-за которой запросы `SHOW DATABASES`, `SHOW DATABASES LIKE 'remote*'`, `SHOW DATABASES LIKE 'remote_%'` или фильтрация схем в JDBC/Beeline/DBeaver не возвращали схемы удаленных каталогов (в то время как Spark показывал их корректно).
  - Поддержан транспортный фрейминг каталогов Hive 3 (`@<catalog>#`, `@<catalog>#*`, `@<catalog>#!`, `@<catalog>#<pattern>`):
    - Добавлен метод `normalizeDatabasePattern` в `CatalogRouter`, корректно извлекающий чистый шаблон БД и нормализующий `@<catalog>#` (сигнализирующий запрос всех баз данных каталога в Hive 3) в `*`;
    - В `canMatchRemoteCatalogs` подключена нормализация Hive-фрейминга, благодаря чему вызовы `SHOW DATABASES` (передающие `get_databases("@hive#")`) теперь корректно инициируют fanout по всем подключенным каталогам;
    - В `backendDatabasePattern` для удаленных бэкендов при общих шаблонах (`*`, `@hive#`) гарантированно передается `*` без утечки локального Hive 3 фрейминга `@hive#` на удаленный метастор;
    - Для удаленного каталога отсекается префикс каталога (например, `titanium__sales*` транслируется в `sales*`);
    - Для префиксов с масками каталога (`titanium*`, `titanium_*`, `titanium%`) в удаленный метастор отправляется `*` (или соответствующий остаток), так как схемы на удаленном метасторе хранятся без префикса каталога;
    - Каталоги, которые заведомо не могут содержать схемы по заданному паттерну, исключаются из fanout, снижая сетевую нагрузку на бэкенды.
  - В `GetDatabasesHandler` и `GetTableMetaHandler` подключена трансляция backend-паттерна и финальная фильтрация результатов по нормализованному клиентскому шаблону через `CatalogRouter.matchesHivePattern` (поддержка `*`, `%`, `|`, `.*` и регистронезависимости).
- **Локальная обработка синтаксических RPC партиций без namespace (partition_name_to_spec / partition_name_to_vals)**:
  - Исправлена ошибка `MetaException("Operation partition_name_to_spec requires explicit namespace ownership for deterministic routing...")`, возникавшая в multi-catalog конфигурациях при вызовах макросов Apache Airflow вида `macros.hive.max_partition(metastore_conn_id="hive_metastore", schema="...", table="...", field="...")` или прямых клиентских вызовах синтаксического разбора партиций.
  - Методы `partition_name_to_spec` и `partition_name_to_vals` теперь обрабатываются локально в памяти JVM прокси через `Warehouse.makeSpecFromName` с нулевой задержкой и без расходования сетевых соединений к метастору, а также зарегистрированы в `AdminIntrospectionOps` с политикой `Policy.NAMESPACELESS_VALIDATION`.
- **Кэширование get_config_value и устранение таймаутов имперсонации**:
  - Устранена ошибка `Timed out waiting for impersonation session for user '...' in catalog '...' after 30000 ms` при массовых клиентских вызовах `get_config_value`. Запрос конфигурации метастора не зависит от пользователя, поэтому в `CompatibilityHandler` вызов `get_config_value` направляется через пул shared-сессий дефолтного каталога (`impersonation = null`), не занимая слоты в per-user пулах имперсонации.
  - Добавлен потокобезопасный in-memory кэш конфигурационных параметров `ConfigValueCache` с single-flight дедупликацией параллельных запросов за одним ключом и поддержкой negative caching (через sentinel) для отсутствующих на бэкенде параметров.
  - Настройки кэша управляются свойствами `routing.config-value-cache.ttl-ms` (или `ttl-seconds`, по умолчанию 1 час / 3 600 000 мс) и `routing.config-value-cache.max-entries` (по умолчанию 1000 записей). При `ttl-ms=0` кэширование отключается.
- **Переписывание путей партиций внешних таблиц (External Table Location Rewrite)**:
  - В `ExternalTableLocationRewriter` добавлена поддержка операций над партициями (`supports`: `add_partition*`, `alter_partition*`, `rename_partition*`).
  - Поддержана квалификация неквалифицированных локаций (`QUALIFY_UNQUALIFIED`) и переписывание клиентского `source-default-fs` на целевой `targetDefaultFs` каталога (`REWRITE_IF_SOURCE_DEFAULT_FS`) для объектов `Partition`, коллекций `List<Partition>`, а также request-объектов `AlterPartitionsRequest`, `AddPartitionsRequest`, `RenamePartitionRequest` (включая динамические классы из изолированных ClassLoader'ов).
  - В `AlterPartitionsReqHandler`, `AddPartitionsReqHandler` и `RenamePartitionHandler` подключен `ExternalTableLocationRewriter` перед отправкой запросов на бэкенд, а в `AlterPartitionsReqHandler` также реализована интернализация `dbName`, `catName`, `validWriteIdList` и имен баз данных вложенных партиций.
- **Маршрутизация и безопасность для exchange_partition, rename_partition и create_table_req**:
  - **`exchange_partition` и `exchange_partitions`**: реализован специализированный `ExchangePartitionHandler`, независимо разрешающий схемы `source_db` и `dest_db`, проверяющий их принадлежность одному каталогу (кросс-каталожный обмен отклоняется с `MetaException`), проверяющий права записи (READ_ONLY каталоги отклоняются), интернализующий обе схемы и инвалидирующий отрицательный кэш `IcebergTablePointerGuard` для обеих затронутых таблиц.
  - **`rename_partition` и `rename_partition_req`**: объединены в `RenamePartitionHandler` с проверкой недопустимости ACID-транзакций на не-дефолтных каталогах, трансформацией `validWriteIdList` и `catName`, интернализацией `new_part.dbName` и сбросом отрицательного кэша Iceberg.
  - **`create_table_req`**: в `CreateTableReqHandler` добавлен запрет создания транзакционных таблиц (`transactional=true`) на не-дефолтных каталогах, подключен `ExternalTableLocationRewriter` (с поддержкой изолированных классов Table), а также интернализация не только `fktable_db`, но и `pktable_db` с проверкой нахождения обеих таблиц внешнего ключа в одном каталоге.
  - **`get_all_table_constraints`**: в `GetAllTableConstraintsHandler` добавлена экстернализация родительской базы данных (`pktable_db`) для внешних ключей (`SQLForeignKey`).
  - **`drop_table`**: в `DropTableHandler` добавлена инвалидация кэша `IcebergTablePointerGuard` после успешного удаления таблицы.
  - **`ThriftReflectionCache.deepCopy`**: обеспечена безопасная работа с объектами из изолированных ClassLoader'ов при отсутствии системного интерфейса `TBase`.
- **Переименование и перенос таблиц между схемами (ALTER TABLE ... RENAME TO)**:
  - Исправлена ошибка, из-за которой операция переноса таблицы в другую схему (`ALTER TABLE {stg_db}.{table_name} RENAME TO {tgt_db}.{table_name}`) не перемещала таблицу, оставляя её в исходной схеме `stg_db`.
  - Ранее обработчик `alter_table_req` интернализовал запрос целиком с использованием пространства имен исходной таблицы (`sourceNamespace`), в результате чего `table.setDbName(...)` перезаписывал целевую базу данных значением исходной базы, превращая вызов в холостое переименование внутри одной схемы.
  - Реализован комплексный `AlterTableHandler`, поддерживающий `alter_table_req`, `alter_table`, `alter_table_with_environment_context` и `alter_table_with_cascade`. Обработчик независимо разрешает исходное (`sourceNamespace`) и целевое (`targetNamespace`) пространства имен, проверяет принадлежность к одному каталогу (кросс-каталожный перенос отклоняется с `InvalidOperationException`), проверяет права доступа, сохраняет интернализованную целевую схему в объекте таблицы и корректно координируется с `ExternalTableLocationRewriter` и `IcebergTablePointerGuard`.
- **Сохранение null-значения partNames при TRUNCATE TABLE**:
  - Исправлена подмена `partNames = null` на пустой список `List.of()` в `TruncateTableReqHandler`, `HortonworksFrontendBridge` и `Hive4FrontendBridge`. Ранее при выполнении `TRUNCATE TABLE` без секции `PARTITION (...)` (для непартиционированных таблиц или таблиц целиком) прокси передавал на бэкенд пустой список партиций `[]` вместо `null`. По спецификации Hive Metastore передача пустого списка означает выборку 0 партиций, из-за чего метастор возвращал успешный ответ (no-op), фактически не удаляя файлы данных из директории таблицы на HDFS.
- **Фильтрация таблиц политиками Ranger в get_table_meta**:
  - Добавлена проверка `support.metadataAuthorizer.isTableAllowed(...)` в `GetTableMetaHandler` для маршрутов `resolved`, `defaultNamespace` и `fanout`, предотвращая утечку метаданных запрещённых таблиц через RPC `get_table_meta`.
- **Обработка set_ugi при включенной имперсонации**:
  - В `SetUgiHandler` исключен вызов `fallback.invokeGlobal` на бэкенд при включенной имперсонации (`security.impersonation-enabled=true`). Защищённый бэкенд открывает соединение с delegation token и отклоняет вызовы `set_ugi`, что приводило к `UndeclaredThrowableException`. Теперь `SetUgiHandler` связывает UGI с клиентским соединением и корректно возвращает группы без сбоев.
- **Устранение гонки потоков в тесте метрик Iceberg REST**:
  - В тесте `recordsRestRequestMetricsAndListenerInfo` (`IcebergRestEndpointIntegrationTest`) добавлено ожидание обновления асинхронных метрик, записываемых в `finally`-блоке пула потоков HTTP-сервера, предотвращая ложные падения теста на высоконагруженных CI-раннерах GitHub Actions.
- **Выравнивание версии HDP в тестах и устранение ClassCastException**:
  - В тесте `alterTableRenamesTableAcrossSchemasWithHdpBackend` (`RoutingMetaStoreProxyNamespaceRoutingTest`) заменен ошибочно указанный профиль `HORTONWORKS_3_1_0_3_1_5_6150_1` на боевой `HORTONWORKS_3_1_0_3_1_0_78`, соответствующий переданному jar-артефакту `HDP_JAR` (`hive-standalone-metastore-3.1.0.3.1.0.0-78.jar`).
  - Устранен скрытый `ClassCastException` внутри `IcebergTablePointerGuard` при вызове `get_table`, вызванный созданием дублирующего `MetastoreApiClassLoader` в тестовом моке вместо использования classloader'а изолированного бэкенда.
- **Устранение таймаута загрузки fat.jar в релизах GitHub Actions**:
  - В workflow `_release-build.yml` шаг публикации релиза переведен со стороннего JS-action `softprops/action-gh-release@v2` на официальный `gh release` CLI.
  - Это устраняет ошибку `Headers Timeout Error` и зависание загрузки больших бинарных ассетов (`dist/*-fat.jar`, >130 МБ) в GitHub API на раннерах под управлением Node 24.

### Добавлено

- **Smoke-тестирование мутаций таблиц и партиций, обмена партициями и путей на стенде**:
  - Создан специализированный скрипт `smoke-stand/run-partition-and-rename-smoke.sh` для проверки переименования таблиц и партиций, обмена партициями (`EXCHANGE PARTITION`) и переписывания локаций внешних партиций (`ExternalTableLocationRewriter`) на Docker-стенде, включая негативные проверки строгой блокировки кросс-каталожных операций.
  - Расширен CLI-инструмент `HmsMetastoreSmokeCli` поддержкой прямых Thrift-операций `rename_table`, `exchange_partition`, `rename_partition`, `add_partition`, `alter_partition`, `get_partition` и флагов `--partition-keys`, `--expect-error`.
  - В SQL smoke-раннер `scripts/run-real-installation-smoke.sh` добавлены проверки `EXCHANGE PARTITION` и путей партиций внешних таблиц через Beeline (с флагами отключения `HMS_SMOKE_SQL_RUN_EXCHANGE_PARTITION` и `HMS_SMOKE_SQL_RUN_EXTERNAL_PARTITION`).
- **Покрытие боевой версии HDP 3.1.0.0-78 в тестах Thrift-сериализации и резолвера jar**:
  - В `FrontendBridgeThriftSerializationTest` добавлен тест `hortonworks78TruncateTableReqSerializesResponse` с константой `HDP_78_JAR`, проверяющий сквозной round-trip через бинарный протокол Thrift для боевого профиля `FrontendProfile.HORTONWORKS_3_1_0_3_1_0_78`.
  - В `MetastoreRuntimeJarResolverTest` добавлен unit-тест `backendJarResolverUsesHortonworksDefaultJar`, валидирующий разрешение пути по умолчанию для боевого бэкенд-профиля `MetastoreRuntimeProfile.HORTONWORKS_3_1_0_3_1_0_78`.
- **Автоматическое переписывание ссылок в представлениях (views) для Spark и федеративных каталогов**:
  - Включено автоматическое переписывание SQL-текста представлений по умолчанию (`federation.view-text-rewrite.mode=REWRITE`, `preserve-original-text=false`), что обеспечивает автоматическое добавление префикса каталога прокси (например, `hdp__inrs_dds.inwhs_transaction`) к таблицам при обращении клиентов к view через префикс каталога.
  - Поддержано переписывание как `viewExpandedText`, так и сохранённого `viewOriginalText`, предотвращая ошибки разрешения таблиц в Spark-приложениях (например, падение Spark на кластере Titanium при чтении view над таблицами удаленного HDP-бэкенда `ns-etl`).
  - Реализовано переписывание Spark-параметров представлений (`view.default.database` и `view.catalogAndNamespace.part.X`) в параметрах таблицы (`Table.parameters`), обеспечивая корректный контекст разрешения таблиц Spark Catalyst.
  - Расширено распознавание представлений (`isViewLike`): поддержан тип `VIEW` и таблицы с заполненным SQL-текстом без явного типа `VIRTUAL_VIEW`.
  - В `SqlReferenceScanner` добавлена поддержка квалификации неквалифицированных таблиц в table-позициях (`FROM table` -> `FROM catalog__db.table`) с корректным сохранением CTE-выражений из блока `WITH ... AS (...)`.
- **Поддержка пакетных операций, ограничений (constraints) и расширенных RPC Hive 4 и HDP**:
  - `get_table_objects_by_name_req`: поддержано пакетное чтение таблиц по списку имён через `GetTablesRequest` с интернализацией БД, фильтрацией exposure и экстернализацией таблиц в ответе `GetTablesResult`; метод поддержан на фронтендах Hive 4 и Hortonworks, а также на бэкендах Apache, Hortonworks и Hive 4.
  - `create_table_req`: сквозная маршрутизация создания таблиц через `CreateTableRequest` для Hive 4 и HDP 6150 с сохранением одновременных `EnvironmentContext` и всех табличных ограничений (primary keys, foreign keys, unique, not null, default, check constraints) с интернализацией БД; graceful fallback на `create_table_with_constraints` / `create_table_with_environment_context` для Apache 3.1.3.
  - `get_all_table_constraints`: получение всех табличных ограничений через `AllTableConstraintsRequest` -> `AllTableConstraintsResponse` нативно для Hive 4 и через fallback-агрегацию 6 legacy constraint RPC (`get_primary_keys`, `get_foreign_keys`, `get_unique_constraints`, `get_not_null_constraints`, `get_default_constraints`, `get_check_constraints`) для Apache 3.1.3 и HDP с экстернализацией БД во всех возвращаемых ограничениях.
  - `delete_column_statistics_req`: поддержано удаление статистики по колонкам таблиц и партиций через `DeleteColumnStatisticsRequest` с маршрутизацией на Hive 4 и fallback на `delete_table_column_statistics` / `delete_partition_column_statistics` для legacy бэкендов.
  - `get_max_allocated_table_write_id`: получение максимального выделенного write ID таблицы через `MaxAllocatedTableWriteIdRequest` -> `MaxAllocatedTableWriteIdResponse` для планирования транзакций Hive 4 с fallback на `maxWriteId=0` для non-Hive 4 бэкендов.
  - `append_partition_req`: поддержано добавление партиции по значениям или по строковому имени через `AppendPartitionRequest` на фронтенде Hive 4.
  - `drop_partition_req`: исправлена обработка удаления партиции по строковому `partName` (когда `partVals` пустой) на фронтенде Hive 4.
  - Исправлены сигнатуры удаления колоночной статистики на фронтенде Hive 4: `delete_table_column_statistics` (4 аргумента: `db, tbl, col, engine`) и `delete_partition_column_statistics` (5 аргументов: `db, tbl, part, col, engine`).
- **Сквозная оптимизация чтения таблиц и партиций Hive 4 и HDP**:
  - `get_table_req`: сохранение встроенной колоночной статистики (`Table.colStats`), флага валидности (`isStatsCompliant=true`), возможностей (`capabilities`) и `validWriteIdList` при маршрутизации на Hive 4 бэкенд с возвратом в вызывающий ClassLoader без потери полей; автоматический graceful fallback на форму `get_table_req` или позиционный `get_table` Apache 3.1.3 для legacy бэкендов.
  - Поддержаны структурные вызовы чтения партиций Hive 4:
    - `get_partition_req` (`GetPartitionRequest` -> `GetPartitionResponse`) с fallback на `get_partition`.
    - `get_partitions_req` (`PartitionsRequest` -> `PartitionsResponse`) с сохранением фильтров параметров (`includeParamKeyPattern`, `excludeParamKeyPattern`), `skipColumnSchemaForPartition`, `validWriteIdList` и fallback на `get_partitions`.
    - `get_partitions_by_names_req` (`GetPartitionsByNamesRequest` -> `GetPartitionsByNamesResult`) с сохранением `get_col_stats` и встроенной статистики в партициях (поддерживается в Hive 4 и HDP 6150) и fallback на `get_partitions_by_names`.
    - `get_partitions_by_filter_req` (`GetPartitionsByFilterRequest` -> `List<Partition>`) с сохранением `skipColumnSchemaForPartition`, `validWriteIdList` и fallback на `get_partitions_by_filter`.
  - В `IsolatedInvocationBridge` реализовано определение целевого ClassLoader возвращаемого значения (`resolveReturnClassLoader`), гарантирующее целостность Thrift-структур при вызовах между изолированными рантаймами.
- **Smoke-тест вставки в партиционированную транзакционную таблицу (`run-news-txn-smoke.sh`)**:
  - Добавлен smoke-скрипт `smoke-stand/run-news-txn-smoke.sh`, проверяющий сквозную вставку `INSERT INTO ... PARTITION (...) SELECT ... FROM ...` в транзакционную ACID ORC-таблицу из staging-источника через HiveServer2 на Docker-стенде.
- **Фоновое автообновление кэша баз данных (Background Cache Refresh)**:
  - Реализован координатор `DatabaseCacheRefresher`, выполняющий упреждающее периодическое автообновление кэшей `DatabaseListCache` и `DatabaseMetadataCache` (`get_database` / `get_database_req`), поддерживая их в горячем состоянии без задержек на опрос бэкендов.
  - Добавлено окно активности (`activity-window-ms`, по умолчанию 1 час): фоновое обновление активно опрашивает метасторы только пока к объектам есть клиентские обращения, и автоматически засыпает при отсутствии запросов.
  - Реализована отказоустойчивость: при сбоях бэкенда старые закэшированные записи не затираются, клиенты продолжают получать ответы, а ошибка фиксируется в метрике `result="failure"`.
  - Экспортированы метрики `hms_proxy_cache_refreshes_total{cache, catalog, result}`, добавлены панели мониторинга в Grafana Dashboard и smoke-сценарий `smoke-stand/run-database-cache-smoke.sh` на Docker-стенде.
- **Авторизация Apache Ranger и общий кэш метаданных**:
  - Интегрирован модуль авторизации Ranger (`ranger-plugins-common` 2.5.0) для проверки прав доступа пользователей к базам данных и таблицам непосредственно на уровне Thrift RPC прокси.
  - Добавлен глобальный разделяемый кэш метаданных (`shared-across-users=true` для баз данных и метаданных), позволяющий безопасно переиспользовать кэшированные объекты метастора между пользователями с фильтрацией выдачи политиками Ranger.
  - Поддержана аутентификация по Kerberos при работе с Ranger: добавлены генерация keytab-файлов пользователей (`admin`, `alice`, `bob`, `eve`, `charlie`, `david`) в KDC Docker-стенда, конфигурационный профиль `smoke-stand/proxy/hms-proxy-ranger-kerberos.properties` и керберизованный запуск Ranger smoke-тестов по умолчанию.
  - Реализован smoke-сценарий проверки политик Ranger в `scripts/run-real-installation-smoke.sh` (`--scenario ranger` и в `--scenario all`) с поддержкой как простой, так и Kerberos-аутентификации (`--keytab`, `--client-principal`).
  - Расширены проверки гранулярности политик на уровне таблиц: сокрытие запрещённых таблиц (`secret_orders`) внутри разрешённых баз (`sales`) в `get_all_tables`, `get_tables` с pattern, `get_table_meta` и строгий отказ с `NoSuchObjectException` при прямом вызове `get_table`.
  - Добавлена проверка групповых политик Ranger: проверка прав пользователей `charlie` (группа `sales`) и `david` (группа `finance`).
  - Добавлены модульные тесты в `RoutingMetaStoreProxyRangerTest` для валидации отказа доступа к таблицам внутри разрешённой БД и правил для групп.
  - Экспортированы метрики Ranger и кэша в Prometheus, добавлены панели мониторинга в Grafana dashboard.
- **Имперсонация пользователей в Kerberos через Delegation Tokens**:
  - Реализован механизм сквозной имперсонации: прокси автоматически получает delegation token (`get_delegation_token`) от защищённого HMS бэкенда и подключает клиентские сессии по протоколу SASL DIGEST-MD5 под `createProxyUser(user).doAs(...)`.
  - Все объекты в HDFS (каталоги баз данных, таблицы, партиции) создаются с владельцем, соответствующим реальному пользователю клиентского запроса, а не сервисному пользователю прокси.
- **Метрики памяти JVM**:
  - Добавлены метрики использования heap/non-heap памяти, пулов памяти JVM и прямых буферов (`jvm_memory_used_bytes`, `jvm_memory_committed_bytes`, `jvm_buffer_pool_used_bytes`).
  - В Grafana dashboard добавлена секция мониторинга использования ресурсов JVM.
- **Инструменты AST-индексации проекта**:
  - Добавлены инструменты `scripts/build-java-ast-index.sh` и `scripts/java-index-query.sh` на базе `ast-grep` для быстрого структурного поиска классов, методов и вызовов без перерасхода токенов контекста.
- **Документация по отказоустойчивости (`FAILOVER.md`)**:
  - Создано подробное руководство по поведению бэкендов при сбоях, таймаутах, деградированном чтении (degraded reads) и процедурам восстановления.

### Изменено

- **Ревизия качества русскоязычной документации и терминологии**:
  - Проведён полный аудит всех русскоязычных документов (`README.md`, `COMPATIBILITY.md`, `FAILOVER.md`, `SMOKE.md`, `smoke-stand/README.md`, `smoke-stand/TEST-MATRIX.md`, `capabilities.yaml`, `AGENTS.md`).
  - Устранены буквальные кальки с английского языка («внутренализуется» $\to$ «интернализуется», «говорят через...» $\to$ «использующие обёртки запросов...», «по design» $\to$ «на уровне архитектуры (by design)», «estate» $\to$ «инфраструктура»).
  - Заголовок раздела `## Три опоры` переименован в `## Три ключевых принципа`.
  - Устранены разговорные обороты и жаргонизмы («race'ят несколько metastore», «дренирует весь пул», «quiesce / квиесцировать», «залипание бэкенда», «гонять наборы», «дропнул»).
  - Исправлены грамматические и орфографические ошибки (несогласованность родов и падежей, восстановлена буква «ё»), устранено дублирование абзацев про `_dummy_database` в `README.md`.
  - Стиль обращения к читателю унифицирован к академическому и вежливому техническому стилю (устранены скачки на «ты»).
- **Смена основной локали документации**:
  - Русскоязычная документация переведена в основной статус без языкового суффикса (`README.md`, `CHANGELOG.md`, `COMPATIBILITY.md`, `FAILOVER.md`, `SMOKE.md`), а англоязычные версии получили суффикс `.en.md` (`README.en.md`, `CHANGELOG.en.md` и др.).
- **Документация по GUI-клиентам и шаблонам схем**:
  - В `README.md`, `SMOKE.md`, `smoke-stand/README.md` и `capabilities.yaml` документировано взаимодействие с DBeaver, Hue и DataGrip, трансляция шаблонов схем HiveServer2 и сценарий smoke-проверки `schema_pattern`.

### Исправлено

- **Устранение дефектов smoke-стенда и тестов транзакционного ACID-слоя**:
  - В Hortonworks HiveServer2 (`smoke-stand/hs2-hdp/entrypoint.sh`) включен автосбор статистики (`hive.stats.autogather=true`), ранее искусственно отключенный и маскировавший сбои `StatsTask` (`set_aggr_stats_for` / `update_table_column_statistics_req`).
  - В `smoke-stand/env/sql.env` и `smoke-stand/env/sql-apache.env` снято ограничение `HMS_SMOKE_TRANSACTIONAL_SQL_FRONT_DOORS=hdp`: после сохранения `writeId` и `validWriteIdList` в прокси транзакционные SQL-тесты со сбором статистики теперь штатно выполняются через оба front door (`apache` и `hdp`).
  - В `scripts/run-real-installation-smoke.sh` и `smoke-stand/run-news-txn-smoke.sh` добавлены проверки запросов `SELECT *` к не-ACID и ACID таблицам в сессиях с активным `DbTxnManager` (проверка обработки `get_valid_write_ids` с пустым списком таблиц), а также добавлены строгие проверки маркеров результатов транзакционных вставок (`txn_hdp_row_ok`, `txn_apache_row_ok`).
  - В утилите `HmsMetastoreSmokeCli` добавлен вызов `get_valid_write_ids` с пустым списком таблиц для проверки fallback-маршрутизации жизненного цикла транзакций.
  - В `smoke-stand/TEST-MATRIX.md` и `TEST-MATRIX.en.md` актуализировано описание строки C6.
- **Сохранение транзакционного контекста и pass-through расширенных Thrift-запросов HDP и Hive 4**:
  - Устранена потеря полей транзакционного состояния (`writeId`, `validWriteIdList`, `engine`) при передаче запросов через фронтенд-мосты `HortonworksFrontendBridge` и `Hive4FrontendBridge`:
    - `alter_table_req`: передача `writeId`, `validWriteIdList` и `environmentContext` в бэкенд с защитой указателей Iceberg через `IcebergTablePointerGuard` и fallback на `alter_table_with_environment_context` для чистых Apache 3.1.3 бэкендов.
    - `alter_partitions_req`: передача `writeId` и `validWriteIdList` с fallback на `alter_partitions_with_environment_context`.
    - `truncate_table_req`: сохранение `writeId` и `validWriteIdList` с fallback на `truncate_table`.
    - `rename_partition_req`: передача `validWriteIdList` с fallback на `rename_partition`.
    - `get_table_statistics_req` и `get_partitions_statistics_req`: интернализация квалифицированных имен в `validWriteIdList` и экстернализация возвращаемых результатов без даункаста объектов запроса к типам Apache 3.1.3.
    - `add_partitions_req`: маршрутизация с сохранением `validWriteIdList` и fallback на `add_partitions_req(AddPartitionsRequest)`.
    - `add_write_notification_log_in_batch`: пакетная запись лога уведомлений в бэкенды Hive 4 с интернализацией БД и проверкой прав доступа.
  - В `Hive4BackendAdapter` добавлен автоматический апгрейд сигнатур для позиционных методов с подстановкой аргумента по умолчанию `engine = "hive"`:
    - `delete_table_column_statistics(db, tbl, col)` -> `delete_table_column_statistics(db, tbl, col, "hive")`.
    - `delete_partition_column_statistics(db, tbl, part, col)` -> `delete_partition_column_statistics(db, tbl, part, col, "hive")`.
  - В `AddWriteNotificationLogHandler` разрешено использование рантайма `APACHE_4_1_0` наряду с Hortonworks.
  - Зарегистрированы операции `alter_table_req`, `alter_partitions_req`, `truncate_table_req`, `rename_partition_req`, `get_table_statistics_req`, `get_partitions_statistics_req`, `add_partitions_req`, `add_write_notification_log_in_batch` в политиках прав доступа `HmsOperationPolicy`.
- **Сохранение транзакционного состояния (`writeId`, `validWriteIdList`) при обновлении статистики таблиц (`set_aggr_stats_for`)**:
  - Исправлена ошибка `MetaException: Cannot change stats state for a transactional table without providing the transactional write state for verification (new write ID -1, valid write IDs null)` при выполнении `INSERT INTO <acid_table>` в HiveServer2 на этапе сбора статистики (`StatsTask`).
  - Ранее запросы `set_aggr_stats_for` и `update_table_column_statistics_req` в `HortonworksFrontendBridge` и `Hive4FrontendBridge` принудительно приводились к типу Apache Hive 3.1.3 `SetPartitionsStatsRequest`, в котором отсутствовали поля `writeId` (field 3) и `validWriteIdList` (field 4), добавленные в HDP 3.1.0 и Hive 4. Из-за этого поля отбрасывались Thrift при десериализации, и бэкенд получал неинициализированное состояние.
  - Реализован выделенный обработчик `SetAggrStatsForHandler` с вызовом `support.invokeBackendNamed(backend, "set_aggr_stats_for", routedRequest)` без потери специфичных для вендора полей запроса.
  - В `NamespaceInternalizer` добавлена трансляция составных имен таблиц в строке `validWriteIdList` (`<fullTableName>:<highWatermark>:<minOpenWriteId>:...`), корректно заменяющая клиентское имя базы на имя в бэкенд-метасторе.
  - В `HortonworksFrontendExtension` и `RoutingMetaStoreProxy` добавлен метод `set_aggr_stats_for(Object request)`, а в `BackendInvocationSession.invokeByName` для неизолированных рантаймов поддержана конвертация аргументов через `ThriftValueConverter`.
- **Маршрутизация `get_valid_write_ids` без namespace на дефолтный каталог**:
  - Исправлена ошибка `MetaException: Operation get_valid_write_ids requires explicit namespace ownership...` при выполнении запросов на чтение (`SELECT`) в сессиях с включенным транзакционным менеджером Hive ACID (`DbTxnManager`).
  - HiveServer2 для запросов `SELECT` вызывает `get_valid_write_ids` с пустым списком таблиц (`fullTableNames: []`). Для операции `get_valid_write_ids` настроен fallback на транзакционный бэкенд по умолчанию (`Policy.TXN_AND_LOCK_LIFECYCLE`): если в запросе отсутствуют таблицы, вызов безопасно перенаправляется на бэкенд дефолтного каталога, где функционирует `TxnHandler`, возвращая успешный ответ клиенту.
- **Каскад параметров фонового обновления кэша баз данных**:
  - Исправлен парсинг `activityWindowMs` и `intervalMs` в `LatencyRoutingConfigParser`: устранена потеря значений при целочисленном делении миллисекундных интервалов по умолчанию.
- **Стабильность smoke-скриптов стенда**:
  - В `smoke-stand/run-database-cache-smoke.sh` и `smoke-stand/run-ranger-shared-cache-smoke.sh` исправлена фильтрация вывода `get_database`, повышена отказоустойчивость суммирования Prometheus-метрик при пустом результате под `pipefail`, добавлен флаг `--force-recreate` при перезапуске контейнера прокси.

- **Маршрутизация шаблонов схем HiveServer2 / JDBC (DBeaver, Hue)**:
  - Исправлена ошибка отображения таблиц дефолтного и удалённых каталогов в навигаторе метаданных DBeaver, Hue и DataGrip:
    - HiveServer2 заменяет неэкранированные подчёркивания LIKE-паттерна в `getTables` на точки (`convertSchemaPattern`), превращая `dmp_raw` в `dmp.raw`. В `CatalogRouter.normalizeExternalDbName` устранено ложное отсечение первого сегмента для незарегистрированных префиксов каталогов (ранее `dmp.raw` ошибочно обрезалось до `raw`).
    - В `GetTableMetaHandler` и `GetDatabasesHandler` добавлена проверка `canMatchRemoteCatalogs(pattern)`: паттерны, адресованные исключительно дефолтному каталогу (например, `default`, `dmp.raw`), больше не уходят в долгий параллельный fanout по удалённым бэкендам, предотвращая задержки и таймауты (3+ секунды) при загрузке таблиц в DBeaver.
    - В `CatalogRouter.resolvePattern` поддержаны транслированные шаблоны префиксов каталогов (включая каталоги с подчёркиваниями в имени).
    - В `GetTableMetaHandler` реализована динамическая экстернализация таблиц по их фактическому имени базы данных (`result.getDbName()`), гарантирующая корректные имена баз при запросах по маскам вида `catalog..*`.
- **Устранение утечки контекста пользователя в Thrift**:
  - Привязка `UserGroupInformation` в методе `set_ugi` переведена на уровень сетевого транспорта соединения (`ClientRequestContext.setConnectionUgi`), что предотвращает утечки контекста аутентификации между рабочими потоками `TThreadPoolServer`.
- **Нормализация исключений Thrift RPC**:
  - Инфраструктурные исключения `TException` унифицированы и корректно маппятся на всех путях вызова бэкенд-адаптеров (как для прямого вызова, так и через рефлексию).

---

## [v1.2.1] - 2026-09-01

### Добавлено

- **Скользящее пакетное устаревание кэшей**:
  - Реализовано скользящее пакетное устаревание (sliding batch expiration) для кэшей списка баз данных и метаданных, предотвращающее одновременное истечение записей и лавинообразную нагрузку на бэкенды.
- **Синтетический ответ для `refresh_privileges`**:
  - Добавлена настройка `routing.refresh-privileges.synthetic-success` для быстрого и безопасного ответа на частые вызовы сброса привилегий от HiveServer2/Ranger без нагрузки на бэкенд.
  - Поддержан конфигурационный алиас `ttl-seconds` для настроек времени жизни кэшей.
- **Автоматизация Release Notes**:
  - Добавлена конфигурация `cliff.toml` и интеграция с `git-cliff` для генерации списков изменений релизов из git-истории.

### Оптимизация

- **Single-Flight Coalescing и ускорение Fanout**:
  - Реализовано объединение параллельных идентичных запросов метаданных (single-flight coalescing), исключающее дублирование запросов к бэкенду.
  - Ускорено параллельное выполнение fanout-запросов (`get_all_databases`) по зарегистрированным каталогам.

### Исправлено

- Исправлена маршрутизация RPC-вызова `refresh_privileges` и корректная обработка каталогов в режиме `READ_ONLY`.

---

## [v1.2.0] - 2026-08-05

## 2026-08-05

### Тесты и верификация

- **Полное покрытие операций пути данных (SQL Data Path)**:
  - Покрыты тестами на реальном стенде операции, перемещающие и изменяющие данные: `CTAS` (CREATE TABLE AS SELECT), `INSERT OVERWRITE`, `LOAD DATA` и смена типа таблицы `managed <-> external` (строка матрицы C12).
- **Покрытие `MSCK REPAIR TABLE`**:
  - Реализован smoke-сценарий проверки восстановления партиций с обходом каталогов в HDFS и их корректной регистрацией в метасторе через прокси.

## 2026-08-04

### Добавлено

- **Сборка образов бэкендов на Hadoop 3.1 и вендорском Hadoop**:
  - Образ Apache Metastore переведён на Hadoop 3.1; образ Hortonworks Metastore собирается на базе вендорского дистрибутива Hadoop.
  - Добавлен слот переопределения classpath `hms/override-{hdp,apache}` для подмены библиотек Hadoop впереди Maven-зависимостей, что устранило падения `TRUNCATE` из-за несовместимости `HdfsAdmin`.
- **Точные проверки очистки таблиц**:
  - Проверка `TRUNCATE` валидирует фактическое отсутствие данных в таблице, а не только отсутствие ошибок ответа RPC.
- **Корректные Iceberg-таблицы для линии Hive 3.1**:
  - В smoke-сценариях таблицы Iceberg для линии 3.1 создаются как `EXTERNAL TABLE`, исключая конфликты взаимных блокировок managed-таблиц под управлением `DbTxnManager`.

## 2026-08-03

### Тесты и верификация

- **Полноценная проверка SQL-слоя в Kerberos**:
  - Обе пары front door (Apache и Hortonworks) протестированы в защищённом Kerberos-окружении.
- **Парная раскладка front-door**:
  - Каждый front door тестируется со своим метастором в роли default-каталога, а также с удалённым каталогом.
  - Подтверждено сохранение Write ID транзакций при операциях через прокси (строка C6 матрицы).

## 2026-07-31

### Исправлено

- Одна-единственная запись больше не лишает Iceberg-таблицу, созданную Hive,
  читаемости для линии Hive 3.1. Iceberg на каждом коммите пишет один из двух
  storage descriptor'ов и выбирает «обычные файлы» — абстрактные
  `FileInputFormat`, `FileOutputFormat`, `LazySimpleSerDe` и без
  `storage_handler` — всякий раз, когда у коммитящего движка Hive-движок
  выключен, а сама таблица не задаёт `engine.hive.enabled`. Таблица, созданная
  через `STORED BY ICEBERG` в Hive 4, его не задаёт, поэтому одного коммита
  хватало, чтобы любой клиент 3.1 начал падать с `Cannot create an instance of
  InputFormat class org.apache.hadoop.mapred.FileInputFormat`. Таблица при этом
  оставалась корректной Iceberg-таблицей, и Hive 4 продолжал её читать — потому
  поломку и было легко не заметить. Закрывают её две настройки, по одной на
  каждый путь записи, обе включены по умолчанию:
  `rest-catalog.hive-engine-descriptor` заставляет собственные REST-коммиты
  прокси писать Hive-совместимый дескриптор, а
  `routing.iceberg-pointer-guard.hive-engine-descriptor` — pointer guard
  сохранять дескриптор, уже лежащий в записи метастора, когда пришедший по
  Thrift коммит (например, `INSERT` от Hive 3.1) обнулил бы его. Вторая нужна
  потому, что тот Iceberg работает внутри JVM клиента, куда конфигурация прокси
  не дотягивается. Guard дескриптор только сохраняет и никогда не навязывает:
  запись без `storage_handler` — это таблица, которой нечего терять, и её
  alter'ы проходят нетронутыми. Из записи берутся только три поля формата;
  колонки, location и всё остальное клиент по-прежнему меняет сам. Таблица,
  испорченная раньше, чинится сама на следующем коммите — миграция не нужна.
  Измерено на стенде на обоих профилях: interop-прогон `--origin hive4` с
  четырьмя участниками проходит целиком, 5 строк, все front door согласны.

### Изменено

- Interop-сценарий перестал постулировать ограничение, которого никогда не
  проверял. `run-iceberg-interop-smoke.sh` вычёркивал участников `hdp` и
  `apache` из каждого прогона с `--origin hive4`, ссылаясь на строку H12
  матрицы: та утверждала, что Iceberg-таблица, созданная Hive 4, не читается
  линией 3.1, потому что `STORED BY ICEBERG` оставляет абстрактный input format.
  Измерение вместо доверия показало, что записанная причина неверна дважды:
  такая таблица получает конкретный дескриптор и оба движка 3.1 её читают, а
  ломал её на самом деле собственный путь коммита прокси. Вычёркивание удалено,
  прогон гоняет всех четверых, и сценарий проверяет, что после append'а
  REST-участника дескриптор остался Hive-читаемым — счётчик строк рецидив не
  поймал бы, потому что испорченную таблицу Hive 4 читает как ни в чём не
  бывало. В матрице записано, чего это вычёркивание стоило: урок общий — пропуск
  никогда не должен подменять проверку.

## 2026-07-30

### Добавлено

- `rest-catalog.purge.mode` ограничивает то, что вправе удалить `DELETE
  .../tables/{tbl}?purgeRequested=true`: `ALLOW` (по умолчанию, нынешнее
  поведение — всё, на что указывают метаданные и манифесты таблицы),
  `ALLOWLIST` (только под префиксами `rest-catalog.purge.allowed-prefixes`) и
  `REFUSE` (`403` на любой purge; drop без параметра продолжает работать).
  Purge, который политика не разрешает, отклоняется до дропа таблицы, поэтому
  ничего не разрушено и клиент может повторить запрос без `purgeRequested`.
  `ALLOWLIST` проверяет границу дважды: location таблицы и её `metadata.json`
  до дропа, и каждый путь, удаляемый при обходе манифестов, — путь вне
  префиксов пропускается с записью в лог вместо удаления. Вторая проверка
  нужна потому, что в REST-протоколе манифесты пишет клиент: коммит может
  указать снапшот на файлы в чужом дереве, а таких путей предварительная
  проверка не видит. `allowed-prefixes` обязателен для `ALLOWLIST` и
  отвергается при других режимах; обе противоречивые комбинации роняют старт.
- `smoke-stand/run-iceberg-rowlevel-smoke.sh` покрывает row-level `DELETE` и
  `UPDATE` над Iceberg — единственную часть протокола, которую все остальные
  сценарии пропускают: они только дописывают и потому никогда не создают delete
  file. Hive 4 — единственный движок на стенде с нативным row-level DML —
  меняет v2-таблицу, созданную через REST front door, а остальные три front
  door затем обязаны прочитать то, что он оставил; прогон повторяется для
  каждого значения `write.delete.mode`/`write.update.mode`. Сценарий показал,
  что граница лежит на стороне **записи**, а не чтения: HiveServer2 3.1 с
  `iceberg-hive-runtime` 1.6.1 действительно применяет position delete files и
  корректно читает merge-on-read-результат, но создать его не может — `DELETE` и
  `UPDATE` отклоняются на этапе компиляции с `SemanticException [Error 10297]
  ... not transactional`, до появления плана, так что клиент 3.1 падает громко,
  а не пишет половину. Прокси в обе стороны релеит один и тот же `alter_table`;
  ни одно решение маршрутизации не отличается. Две страховки от вакуумного
  прохождения: каждая проверка чтения — полный row scan, а не `count(*)`
  (счётчик Hive умеет отдать из Iceberg-сводки, которую держит как статистику
  таблицы, вообще не открывая delete file), и режим проверяется по форме файлов
  таблицы — 1 delete file при `merge-on-read`, 0 при `copy-on-write`, — а не
  принимается на веру как настройка. Записано как H13-H20 в
  [smoke-stand/TEST-MATRIX.md](smoke-stand/TEST-MATRIX.md), зелёное на
  обоих профилях — plain и Kerberos. У стендового `IcebergRestWriter` появились
  `--properties` (создать таблицу с нужной format version и режимом записи) и
  команда `files` (число data- и delete-файлов в запланированном скане).
- `smoke-stand/run-iceberg-txn-contention-smoke.sh` измеряет, что делает
  multi-table `POST /v1/{prefix}/transactions/commit` под состязанием, — ведь
  клиент вправе прочитать «транзакция» как «всё или ничего». Состязание
  настоящее, а не подстроенное: конкурирующий писатель дописывает одну из двух
  таблиц через тот же front door, продвигая её ссылку `main`, и транзакция
  приходит со snapshot id, прочитанным до этого append'а, — именно то, что
  отправил бы проигравший гонку, поэтому играть с таймингами не нужно. Измерено:
  транзакция отклоняется с `409 CommitFailedException: Requirement failed: branch
  main has changed`, изменение не остаётся ни на одной из таблиц, строки
  конкурента целы — одинаково на профилях plain и Kerberos. Заканчивается прогон
  позитивным контролем: та же транзакция с
  актуальным snapshot id обязана быть принята и применена к обеим таблицам. Без
  этого контроля отказ выглядел бы столь же убедительно и при некорректном теле,
  и на таблице, недоступной для записи. Атомарным маршрут это **не** делает:
  адаптер Iceberg проверяет все требования заранее, а затем коммитит таблицы по
  одной без откатов, поэтому при сбое самого коммита, а не требования,
  предыдущие таблицы остаются закоммиченными, а ответ —
  `500 CommitStateUnknownException`. Обе половины записаны как I5 и I6 в
  тестовой матрице, а из списка пробелов там убран пункт «нет multi-table
  транзакций под состязанием».
- У изоляции писателей (I2, I3) появилась Kerberos-колонка: 5 и 8 конкурентных
  REST-писателей на бэкенде Hive 4, число строк в каждом прогоне равно числу
  писателей, отчитавшихся об успехе. README стенда больше не утверждает, что на
  8 писателях «стабильно» выходит 7 коммитов и 1 отказ: исчерпает ли кто-нибудь
  свои retry, меняется от прогона к прогону, и прогон, где закоммитили все 8,
  ровно так же корректен; сценарий проверяет инвариант по числу строк, а не
  наличие отказа.

### Исправлено

- Починка Iceberg pointer guard'а стала атомарной относительно конкурентного
  коммита. Чтение записи и применение alter'а были двумя вызовами, поэтому
  коммит, попавший между ними, всё ещё затирался — громко на Hive 4-бэкендах,
  где это ловит compare-and-swap, и молча на линии 3.1, которая эти ключи
  игнорирует. Теперь починка держит тот самый табличный лок, который берёт сам
  Iceberg (EXCLUSIVE, уровень таблицы, форма запроса из `MetastoreLock` —
  одинаковая в Iceberg 1.6.1 внутри HiveServer2 и 1.9.2 в прокси), на всё
  перечитывание, слияние и `alter_table` бэкенда. Лок запрашивается только когда
  починка действительно нужна: честный коммит Iceberg шлёт свой `alter_table`
  изнутри этого же лока, поэтому взятие лока до решения означало бы
  самоблокировку с обслуживаемым вызывающим; а `INSERT` самого Hive лока на
  целевую таблицу не берёт вовсе — это подтверждено логом стенда. Новые ключи:
  `routing.iceberg-pointer-guard.lock-enabled` (по умолчанию `true`) и
  `routing.iceberg-pointer-guard.lock-acquire-timeout-ms` (по умолчанию `10000`,
  `0` — одна попытка без ожидания). Не полученный лок никогда не отменяет
  запись: alter уходит починенным, но без защиты, и считается как
  `repair_lock_timeout`, — уронить обычную запись Hive из-за икоты таблицы локов
  метастора хуже. Non-default каталоги сознательно не блокируются: их писателей
  обслуживает synthetic lock shim, и за объект этого лока никто не борется.
  Измерено на Kerberos-стенде с 3.1-бэкендом в роли default-каталога
  (`run-iceberg-concurrency-smoke.sh --prefix hdp --writers 4 --sql-writers 2
  --sql-engine hdp --kerberos`): двенадцать прогонов до изменения потеряли одну
  закоммиченную строку, двенадцать после — ни одной, при этом `repair_locked`
  в каждом прогоне равнялся `repaired`, а таймаутов лока, отказов и повисших
  локов не было. На SQL-секциях B и C лок не берётся вообще — ни одна их таблица
  не Iceberg, — а на пути, где он берётся, три добавленных round trip
  укладываются в собственный разброс измерения между прогонами.
- Iceberg pointer guard теперь срабатывает на той форме `alter_table`, которую
  HiveServer2 действительно присылает. Раньше он решал, касается ли запрос
  Iceberg-таблицы, по наличию `metadata_location` в присланном `Table`;
  проверено по проводу: `alter_table_with_environment_context`, которым
  открывается `INSERT`, несёт ровно `{EXTERNAL, numFiles, numRows, totalSize,
  transient_lastDdlTime}` и ни одного Iceberg-ключа, поэтому guard выходил на
  первой же проверке и был no-op для той самой формы, которая теряет данные.
  Теперь Iceberg-ность определяется по записи самого метастора, и это
  подтверждено стендом: десять прогонов конкурентности через оба front door
  (`run-iceberg-concurrency-smoke.sh --prefix hive4 --writers 4 --sql-writers 2
  --sql-engine hdp --kerberos`) дали совпадение числа строк с числом успешных
  писателей при ненулевом счётчике `repaired` в каждом прогоне — доказательство,
  которого не было у предыдущих шести чистых прогонов.
- Починка теперь слияние, а не вшивание одного указателя. Метастор применяет
  параметры `alter_table` целиком, поэтому запрос стирал каждый Iceberg-ключ,
  который был в записи и отсутствовал в запросе: `table_type`,
  `storage_handler`, `previous_metadata_location` и набор
  `current-snapshot-*`, а не только `metadata_location`. Бэкенд теперь получает
  параметры записи с параметрами клиента поверх и оба указателя принудительно
  как в записи, так что всё, что клиент действительно менял, проходит, а ничего
  из молча опущенного не теряется. Честный Iceberg-коммит, опознаваемый по
  `previous_metadata_location`, равному текущему указателю, по-прежнему
  проходит без изменений.
- Guard читает запись через backend adapter, а не по «сырому» имени метода.
  Hive 4 убрал позиционный `get_table` из своего IDL, поэтому чтение по имени
  падало с `NoSuchMethodException` именно на той линии бэкендов, чей CAS
  (`expected_parameter_key`/`expected_parameter_value`) guard и использует; до
  исправления стенд показывал 13 событий `read_failed` и ни одной починки.

### Добавлено

- `routing.iceberg-pointer-guard.enabled` (по умолчанию `true`),
  `routing.iceberg-pointer-guard.table-cache-ttl-ms` (по умолчанию `30000`,
  `0` отключает кэш) и
  `routing.iceberg-pointer-guard.table-cache-max-entries` (по умолчанию
  `10000`) ограничивают цену определения Iceberg-ности по метастору — одного
  `get_table` на каждый `alter_table`. Имя, про которое метастор ответил, что
  это не Iceberg-таблица, запоминается на время TTL, поэтому обычные
  Hive-таблицы — где и сосредоточен объём `alter_table` — платят одно чтение и
  дальше ничего; Iceberg-таблицы не кэшируются никогда, их текущий указатель
  обязан читаться заново на каждом alter. `create_table` или `alter_table` с
  указателем сбрасывает запомненный ответ сразу.
- `hms_proxy_iceberg_pointer_guard_events_total{catalog,outcome}` считает
  решения guard'а — `repaired`, `forward_commit`, `not_iceberg`,
  `cache_suppressed`, `read_failed`. Всё, кроме `cache_suppressed`, стоило
  одного чтения бэкенда, поэтому по одной метрике видны и добавленные round
  trip, и hit rate кэша.

## 2026-07-28

### Добавлено

- Iceberg REST front door теперь поддерживает write-запросы к таблицам —
  create, commit (update), drop, rename, register — когда namespace запроса
  резолвится в `routing.default-catalog`. `RoutingMetaStoreClient` теперь
  реализует `createTable`, `dropTable`, `alter_table_with_environmentContext`
  и commit-lock RPC (`lock`, `checkLock`, `unlock`, `heartbeat`,
  `showLocks`) вместо того, чтобы кидать `UnsupportedOperationException` на
  все они; любой другой метод `IMetaStoreClient`, который для этого не
  нужен, по-прежнему не поддержан.
- Любой write-роут Iceberg REST отказывается с `403` (`ForbiddenException`),
  если его namespace резолвится в любой каталог, кроме дефолтного: только
  таблицы дефолтного каталога подкреплены реальным HMS-локом, а любой
  другой каталог обслуживается синтетическим lock shim, который выдаёт
  `EXCLUSIVE`-лок безусловно, без проверки конфликтов — commit, направленный
  туда, гонялся бы наперегонки с конкурентным writer'ом и молча терял
  апдейт. Новый `WriteRouteGate` проверяет **резолвленный** каталог, а не
  prefix из URL запроса, так что federated-имя `<catalog><separator><db>`,
  достигнутое через дефолтный prefix, отказывается точно так же, как прямой
  запрос к non-default prefix; gate покрывает каждый write-роут, который
  выставляет `RESTCatalogAdapter` (table и view CRUD, namespace CRUD,
  rename, multi-table transaction commit), а не только пять table-write
  роутов, которые эта фаза реально реализует.
- `GET /v1/config` и `GET /v1/{prefix}/config` теперь объявляют
  write/read-асимметрию между каталогами: в `endpoints` дефолтного каталога
  дополнительно к девяти read-роутам предыдущей фазы перечислены пять
  table-write роутов; у любого другого каталога — только девять read-роутов.
  Спецификация-совместимый клиент может обнаружить это ограничение через
  discovery, а не из проваленного запроса.
- `--scenario rest` в smoke-раннерах гоняет write round trip таблицы —
  create (проверка `200`), load (проверка, что вернулся `metadata-location`),
  drop (проверка `2xx`) — и два негативных случая: прямой create под
  non-default prefix и create под federated-именем этого prefix, достигнутым
  через дефолтный prefix, — оба с ожиданием `403`. Настраивается новой
  `HMS_SMOKE_REST_WRITE_TABLE`; пропускается, если не задана. Раннер также
  теперь проверяет write/read-асимметрию в config, описанную выше, — и для
  дефолтного каталога, и для настроенного второго каталога.
- `RoutingMetaStoreClient` теперь реализует `createDatabase`,
  `dropDatabase(String, boolean, boolean, boolean)` и `alterDatabase` вместо
  того, чтобы кидать `UnsupportedOperationException` — по-настоящему новое:
  до сих пор любой namespace-DDL роут Iceberg REST отвечал unsupported
  независимо от каталога. Имена транслируются через существующий
  `CatalogNameTranslation`, а payload `Database`, передаваемый в
  create/alter, транслируется на копии, а не мутацией объекта вызывающего.
- `GET /v1/config` и `GET /v1/{prefix}/config` теперь объявляют все
  обслуживаемые write-роуты: view CRUD/rename и namespace CRUD уже
  были достижимы через тот же общий dispatch-путь, которым пользуется write
  таблиц, и `WriteRouteGate` уже гейтил все тринадцать write-роутов — отставали
  только discovery и smoke. В `endpoints` дефолтного каталога теперь
  перечислены все тринадцать write-роутов (write таблиц, view и namespace
  DDL, transaction commit); у любого другого каталога по-прежнему только
  девять read-роутов.
- `--scenario rest` теперь также гоняет namespace DDL round trip
  (create/load/update-property/drop), view round trip (create/list/drop,
  с проверкой реального `metadata-location`) и multi-table
  transaction-commit round trip через
  `POST /v1/{prefix}/transactions/commit`, проверяя, что
  `metadata-location` таблицы реально изменился, а не доверяя одному
  только `204`. Все три настраиваются существующей
  `HMS_SMOKE_REST_WRITE_TABLE`.

### Исправлено

- Любая запись в HDFS изнутри JVM прокси падала с `NoSuchMethodError:
  FSOutputSummer.<init>` глубоко внутри `DFSOutputStream` — write таблицы
  оказался первым путём в прокси, который сам открывает output stream в
  HDFS; чтение идёт по другому, незатронутому classpath. `orc-core`
  (приходит транзитивно через `hive-standalone-metastore`) тянул устаревший
  `hadoop-hdfs:2.2.0` рядом с `hadoop-common:2.6.0` в другом месте дерева, и
  мавеновская медиация никогда их не сравнивала (это разные artifact ID).
  `pom.xml` теперь исключает этот транзитивный `hadoop-hdfs` и напрямую
  зависит от `hadoop-hdfs:2.6.0`, чтобы совпасть с `hadoop-common`.
- Диспетчер запросов Iceberg REST (`IcebergHttpHandler`) ловил только
  `Exception`, поэтому `NoSuchMethodError` (или любой другой
  `java.lang.Error`), ускользнувший из обработки запроса, улетал мимо обоих
  catch-блоков без единого ответа — JDK HTTP server логировал stack trace в
  stderr и бросал exchange, оставляя соединение клиента висеть бесконечно,
  без тайм-аута даже на стороне сервера. Catch-all теперь ловит `Throwable`,
  так что такие сбои маппятся в обычный error-ответ как любой другой сбой,
  ---

## [v1.1.0] - 2026-07-27

## 2026-07-27

### Добавлено

- Прямой HMS smoke CLI принимает `--second-db` / `--second-table` и дописывает в
  lock-запрос второй компонент. До сих пор он слал ровно один компонент на
  запрос и потому не мог породить ту форму, которая ломала любой кросс-каталожный
  запрос; раннер гоняет её новым шагом `cross-catalog lock` в `--scenario all` и
  `--scenario locks`. По умолчанию идёт с `--unlock false`: уцелевший лок
  настоящий и принадлежит транзакции, а такие метастор снимать через `unlock` не
  даёт.
- SQL-смоук прогоняется против каждого настроенного front door. Если задан
  `HMS_SMOKE_BEELINE_HDP_JDBC_URL`, весь набор повторяется против HiveServer2 на
  Hortonworks-listener; Apache- и Hortonworks-клиент не могут пользоваться одним
  и тем же, потому что Thrift не умеет договариваться о версии.
  `HMS_SMOKE_SQL_HDP_SESSION_INIT` несёт statements, которые этому проходу нужны
  первыми.
- Два join'а в SQL-сценарии проверяют путь локов, до которого не добраться
  запросом в одном namespace: `HMS_SMOKE_SQL_RUN_CROSS_CATALOG_JOIN` (по
  умолчанию `true`, только чтение) и `HMS_SMOKE_SQL_RUN_CROSS_DATABASE_JOIN` (по
  умолчанию `false`, так как создаёт базу).
- `--scenario rest` в smoke-раннерах гоняет Iceberg REST catalog front door
  curl'ом: discovery конфигурации, листинги namespace и таблиц, load таблицы
  (с проверкой, что вернулся `metadata-location`), невидимость обычных
  Hive-таблиц и чистые отказы на неизвестный prefix, неизвестную таблицу и
  write-роут. Настраивается через `HMS_SMOKE_REST_*`; в `--scenario all`
  пропускается, если `HMS_SMOKE_REST_URL` не задан. Локальный стенд включает
  listener в plain-профиле (host-порт 19183) и регистрирует минимальную
  Iceberg-таблицу для проверки load.
- Iceberg REST frontend теперь отдаёт каждый настроенный каталог под своим
  prefix, `/v1/<catalog>/...`, а не только под `routing.default-catalog`.
  `GET /v1/config?warehouse=<catalog>` возвращает `overrides.prefix=<catalog>`
  для warehouse discovery; неизвестный warehouse — это 400
  (`BadRequestException`), а неизвестный prefix по-прежнему 404
  (`NoSuchCatalogException`). Prefix дефолтного каталога сохраняет
  federated-представление из phase 1 (его собственные базы плюс базы всех
  остальных каталогов под именами `<catalog><separator><db>`) для
  совместимости; любой другой prefix — чистое, per-catalog представление, в
  которое эти federated-имена не просачиваются.
- Iceberg REST frontend теперь покрыт Prometheus-метриками:
  `hms_proxy_rest_requests_total{prefix,route,status}`,
  `hms_proxy_rest_request_duration_seconds{prefix,route}` и
  `hms_proxy_rest_listener_info{bind_host,port}`. `--scenario rest` в
  smoke-раннерах проверяет, что management-endpoint `/metrics` несёт первую и
  третью серии, если задан `HMS_SMOKE_REST_METRICS_URL`. В комплектный
  Grafana dashboard добавлен ряд Iceberg REST: stat'ы rate/error ratio/latency,
  квантили и разбивки по HTTP-статусу, catalog prefix и route.
- `GET /v1/config` теперь объявляет, в поле `endpoints`, которое добавил
  Iceberg 1.9.2, ровно девять read-роутов, которые обслуживает этот front
  door: list/load namespace + namespace-exists, list/load table +
  table-exists, list/load view + view-exists. Современные клиенты по нему
  понимают, что писать сюда не стоит; старые клиенты поле игнорируют. `GET
  /v1/{prefix}/config` теперь отвечает из собственного handler'а прокси с
  `overrides.prefix` для каталога, названного в пути, вместо того чтобы
  проваливаться в vendored adapter и объявлять вообще все роуты, включая
  write; неизвестный каталог здесь по-прежнему даёт 404. Config endpoint
  теперь отвечает только на `GET`, и в plain-форме (`/v1/config`), и в
  prefixed-форме (`/v1/{prefix}/config`); на любой другой метод отдаётся тот
  же 404, что и на неизвестный route.

### Исправлено

- Две проверки SQL-смоука проверяли не то, что нужно, и вскрыл это только второй
  клиент. Проверка view-rewrite сравнивала сырой текст, а `SHOW CREATE TABLE` на
  Hortonworks-овом HiveServer2 квотирует идентификаторы, в отличие от Apache;
  теперь бэктики убираются перед сравнением. Проверки кросс-каталожного join
  искали алиас колонки, который появиться не может: раннер запускает beeline с
  `--showHeader=false`; маркер перенесён в сами данные.
- Error-ответы Iceberg REST front door больше не несут server stack trace.
  Смапленный статус-код, `type` и `message` остаются на месте, пропадает
  только поле `stack`. Этот listener может быть доступен без аутентификации,
  так что trace утекал внутреннюю структуру пакетов, имена файлов и номера
  строк. Тело запроса, которое не удаётся распарсить, теперь отвечает 400
  (`BadRequestException`) вместо падения в 500; это касается любого роута,
  принимающего тело, а валидный metrics-репорт по-прежнему отвечает 204, как
  и раньше. `HEAD`-ответы больше не пишут тело: раньше каждый `HEAD`,
  завершившийся ошибкой, ловил `IOException: stream closed` внутри JDK HTTP
  server и писал в лог WARN с полным stack trace на каждый запрос — статус,
  который видел клиент, и так был верным, так что это был чистый шум в логе,
  и клиент, поллящий exists-check на отсутствующие объекты, заваливал лог.
  Тот же дефект починен на management-listener'е (`/healthz`, `/readyz`,
  `/metrics`), где он был незаметен, потому что у этого сервера нет
  catch-all-логгера.

### Изменено

- Iceberg REST front door перешёл с Iceberg `1.5.2` на `1.9.2`.
  `jackson-core` и `jackson-databind` теперь запинены на `2.18.3` в
  `dependencyManagement`. `1.9.2` собран под Jackson `2.18`, а Hive `3.1.3`
  тянет databind `2.12`; без пина дерево резолвило `core 2.18.3` рядом с
  `databind 2.12.0`, что сломало бы `TableMetadataParser` — путь, который
  читает `metadata.json`. Vendored `RESTCatalogAdapter` пересобран по
  upstream-тегу `1.9.2`; dispatch перешёл с удалённого overload
  `execute(...)` на `handleRequest(route, vars, body, responseType)`, а
  обработка ошибок — со схемы captured-callback на перехват исключений и их
  маппинг через `RESTCatalogAdapter.configureResponseFromException`.
- View routes (`GET .../views`, `GET .../views/{view}`) теперь возвращают
  реальные данные — пустой листинг
  `{"identifiers":[],"next-page-token":null}` вместо прежнего пустого `204`,
  потому что `HiveCatalog` стал `ViewCatalog`, начиная с Iceberg `1.7`.
  `NAMESPACE_EXISTS`/`TABLE_EXISTS`/`VIEW_EXISTS` теперь отвечают по REST-спеке
  под любым catalog prefix: `HEAD` на существующий namespace или таблицу
  возвращает `204`, а на несуществующий — `404`; handler форвардит любой route,
  который резолвит `Route.from(...)`, без allowlist, поэтому эти роуты
  заработали вместе с апгрейдом. `VIEW_EXISTS` обслуживается тем же
  безусловным dispatch и отвечает `404` на несуществующий view; кейс с
  существующим view (`204`) не проверялся, потому что на стенде нет ни одного
  view. Iceberg `1.5.2` вообще не имел `HEAD`-роутов,
  поэтому `HEAD` на существующую таблицу раньше возвращал `404`, а у клиентов
  вроде PyIceberg `table_exists()` возвращал `false` для таблиц, которые
  реально существовали; теперь это исправлено. Совместимость с клиентами не
  пострадала: REST endpoint — это wire
  protocol, поэтому версия Iceberg на стороне клиента не зависит от версии
  proxy, и таблица с `format-version: 2` по-прежнему загружается как v2
  (проверено на стенде: format-version 2, 21 поле метаданных). Валидация на
  стенде (`--scenario rest`, `--scenario all` и SQL-слой через оба
  HiveServer2) прошла успешно на обновлённом jar. Именно SQL-слой доказывает,
  что пин Jackson не сломал пути Hive. Листинги также получили настоящую
  пагинацию: `pageSize`/`pageToken` теперь учитываются, а в ответе может
  прийти `next-page-token` — Iceberg `1.5.2` этого вообще не поддерживал.

## 2026-07-26

### Исправлено

- Запрос, читающий несколько каталогов (`SELECT ... FROM a JOIN catalog2__db.b`),
  падал с `Error in acquiring locks`. Hive берёт лок на все таблицы выражения одним
  запросом, а proxy отклонял любой запрос, компоненты которого принадлежали больше
  чем одному namespace. Под тот же отказ попадал и join двух баз *одного* каталога,
  у которого backend был очевиден с самого начала. Теперь такой запрос расщепляется:
  компоненты одного каталога уходят в его metastore, каждый переписанный в свою
  backend-базу, а компоненты остальных каталогов из запроса к backend удаляются.
  Целью маршрутизации выбирается default catalog, если он присутствует: ему
  принадлежит TxnHandler и только его локи настоящие. Non-default каталоги
  обслуживает synthetic shim, который записывает локи, но никогда их не проверяет,
  поэтому отброшенный компонент теряет запись в журнале, а не гарантию. Запись в
  `READ_ONLY` каталог по-прежнему отклоняется независимо от того, пережил ли её
  компонент расщепление; каждое расщепление пишется в лог и считается новой метрикой
  `hms_proxy_lock_request_split_total{catalog}`.
- Режим `notification` прямого HMS smoke CLI на JDK 9+ не мог даже открыть
  соединение. `HiveMetaStoreClient` в Hortonworks-сборках standalone metastore
  собирает `URI[]` через `Arrays.asList(...).toArray()`, а тот начиная с JDK 9
  возвращает `Object[]`, и `resolveUris` падает с
  `ClassCastException: [Ljava.lang.Object; cannot be cast to [Ljava.net.URI;`.
  Эта ветка выполняется только при выборе URI по умолчанию (`RANDOM`), поэтому
  CLI теперь фиксирует `metastore.thrift.uri.selection=SEQUENTIAL` (по-прежнему
  переопределяется через `--conf`). Smoke-клиент всегда работает с одним URI, так
  что стратегия выбора для него ничего не значит.

### Добавлено

- Smoke-раннеры принимают `HMS_SMOKE_NOTIFICATION_URI`: он переопределяет
  `HMS_SMOKE_URI` только для сценария notification. `add_write_notification_log`
  есть лишь в Hortonworks-интерфейсе Thrift, а Thrift не умеет согласовывать
  версии, поэтому такая front door обычно слушает отдельный порт.

### Изменено

- Негативная половина notification-проверки больше не требует, чтобы клиент увидел
  сообщение `requires a Hortonworks backend runtime`. Hive IDL не объявляет
  исключений для `add_write_notification_log`, поэтому libthrift 0.9.3 подменяет
  любую серверную ошибку на `Internal error processing add_write_notification_log`
  — настоящий Hortonworks metastore теряет свои тексты ошибок точно так же.
  Раннер теперь проверяет факт отказа именно этого RPC и указывает на лог proxy,
  где причина по-прежнему названа.

## 2026-07-25

### Добавлено

- Synthetic lock shim теперь обслуживает и non-transactional write lock
  (`INSERT`, `UPDATE`, `DELETE`) для non-default каталогов, поэтому `INSERT` в
  non-ACID таблицу non-default каталога больше не падает с
  `Error in acquiring locks: No record of transaction txnid:NN could be found`.
  Hive открывает транзакцию в TxnHandler default-каталога, а lock маршрутизируется
  по namespace в другой metastore, где этой транзакции нет. Тип лока не
  ограничивается: при дефолтном `hive.txn.strict.locking.mode=true` Hive берёт на
  `INSERT` в non-ACID таблицу `EXCLUSIVE`. Компоненты с `isTransactional=true`
  по-прежнему уходят в backend. Как и для существующих `SELECT` и `NO_TXN` DDL
  случаев, эти локи выдаются без какой-либо проверки конфликтов: non-default
  каталог не даёт изоляции писателей. Access mode каталога при этом соблюдается —
  write lock для `READ_ONLY` каталога или для базы вне
  `catalog.<name>.write-db-whitelist` отклоняется.
- Lock request больше не маршрутизируются и не отклоняются по псевдоисточнику Hive
  `_dummy_database._dummy_table`. `INSERT ... VALUES` берёт lock на нём вместе с
  реальной целевой таблицей, поэтому такой запрос называл две базы и отклонялся как
  спанящий несколько namespace. Этой псевдотаблицы нет ни в одном metastore и
  блокировать на ней нечего, поэтому она пропускается при выборе namespace и при
  проверке пригодности для shim; запрос только с псевдоисточником по-прежнему идёт
  по пину в default catalog.

- Ограниченный жизненный цикл front-door клиентских сокетов. Принятые соединения
  теперь получают read timeout (`server.client-socket-timeout-ms`, по умолчанию
  `600000`, `0` отключает) и настраиваемый TCP keepalive (`server.tcp-keepalive`,
  `server.tcp-keepalive-idle-seconds`, `server.tcp-keepalive-interval-seconds`,
  `server.tcp-keepalive-count`). Раньше libthrift принимал сокеты с бесконечным
  read timeout и системными keepalive-таймерами, поэтому клиент, умерший без
  FIN/RST, держал worker-поток заблокированным, пока ОС не сдастся, — с медленным
  вымыванием `server.max-worker-threads`. Дополнительные frontend listener'ы
  наследуют значения primary и могут переопределить каждый ключ по отдельности.
- `server.shutdown-timeout-seconds` (по умолчанию `30`) ограничивает упорядоченную
  остановку по SIGTERM.

### Изменено

- `federation.view-text-rewrite.preserve-original-text` теперь по умолчанию `true`. При
  `mode=REWRITE` переписывается только `viewExpandedText`, пока свойство явно не выставлено в
  `false`, то есть клиентский `viewOriginalText` больше не мутируется по умолчанию.
- Из дефолтной конфигурации логирования убран `DailyRollingFileAppender`
  `logs/hms-proxy-daily.log`. У него не было лимита на число файлов и он рос неограниченно, а с
  тремя root appender'ами каждая строка сторонних библиотек писалась трижды. Теперь по умолчанию это
  stderr плюс ограниченный по размеру `logs/hms-proxy.log`.
- `/readyz` кэширует результаты backend- и Kerberos-probe на `management.readiness-cache-ms`
  (по умолчанию 2000) и обновляет их в режиме single-flight, поэтому частые scrape больше не
  порождают по раунду сетевых проверок на каждый запрос. В ответе появилось поле `probeAgeMs`;
  значение `0` возвращает probe на каждый запрос. Per-backend поля состояния по-прежнему рендерятся
  из актуального runtime state при каждом вызове.
- Задокументировано, что management endpoints не имеют аутентификации, а `/readyz` отдаёт
  Kerberos-принципалы и детали backend-ошибок, поэтому порт нужно выносить в изолированную сеть
  мониторинга.

### Исправлено

- Ответы front-door мостов больше не рвут клиентское соединение и не падают на
  сериализации. `Hive4FrontendBridge` собирал response wrapper для
  `get_partitions_by_filter_req`, `get_partition_names_req` и
  `drop_partition_req`, которые в Hive 4 типизированы как `List<Partition>`,
  `List<String>` и `boolean` — каждый вызов бросал исключение, доходившее до
  клиента как обрыв соединения. Теперь значение возвращается напрямую.
  `get_partitions_req`, `get_partitions_by_names_req` и `get_fields_req` (а
  также `get_partitions_by_names_req` в `HortonworksFrontendBridge`) клали
  Apache-объекты из parent classloader в изолированные response-структуры, что
  роняло сгенерированную write-схему с `ClassCastException`; элементы списков
  теперь сначала конвертируются в classloader фронтенда.
- `get_databases_req` возвращает структуры `Database` вместо простого списка
  имён, который раньше попадал в поле `List<Database>`. Имена по-прежнему
  берутся через `get_all_databases`/`get_databases`, после чего каждая база
  запрашивается через `get_database`.
- `get_partition_names_req` учитывает `expr` из запроса, а не игнорирует его.
  При непустом выражении мост вызывает `get_partitions_by_expr` (передавая
  `expr`, `defaultPartitionName` и `maxParts`) и восстанавливает имена
  партиций по partition keys таблицы; при пустом выражении сохраняется прежний
  путь через `get_partition_names`.
- Guard для transactional DDL (`guard.transactional-ddl.*`) теперь покрывает
  все RPC `create_table*` / `alter_table*` вместо фиксированного списка из трёх
  методов. В частности, под guard попали `create_table_with_environment_context` —
  RPC, который `HiveMetaStoreClient` 3.1.x реально отправляет для `createTable`
  и в который оба frontend-моста разворачивают свой `create_table_req`, — а
  также `create_table_with_constraints` и `alter_table_with_cascade`. Политики
  REJECT/REWRITE теперь применяются к основному пути создания таблиц.
- Классификация записей в реестре операций: `refresh_privileges` (bulk
  grant/revoke), `get_lock_materialization_rebuild` (берёт rebuild-lock),
  `check_lock` (делает heartbeat txn/lock в `TxnHandler`), `cm_recycle`,
  `map_schema_version_to_serde`, `put_file_metadata`, `clear_file_metadata` и
  `cache_file_metadata` теперь классифицируются как mutating writes, поэтому
  режимы доступа `READ_ONLY` и `READ_WRITE_DB_WHITELIST` их отклоняют. Удалена
  мёртвая запись реестра `rollback_txn` (такого RPC нет ни в одном
  поддерживаемом Iface; откат — это `abort_txn`).
- Identity клиента (`ClientRequestContext.remoteAddress`/`remoteUser`) теперь считывается
  внутри SASL-процессора, а не вокруг него. Hive'овский `TUGIAssumingProcessor` кладёт
  remote address и remote user текущего запроса в статические ThreadLocal уже внутри своего
  `process()` и никогда их не чистит, поэтому прежняя внешняя обёртка читала то, что оставило
  предыдущее соединение, обслуженное этим worker-потоком `TThreadPoolServer`. В результате
  первый RPC каждого нового соединения выполнялся с identity предыдущего клиента этого потока.
  Это влияло на решение `guard.transactional-ddl.client-addresses` (залипший разрешённый адрес
  обходил guard, залипший чужой адрес блокировал легитимного клиента), на учёт токенов
  rate-limit (`rate-limit.principal.*`, `rate-limit.source.*`, `rate-limit.source-cidrs.*`
  списывались из чужого bucket) и на поля `remoteAddress`/`authenticatedUser` в audit-логе.
  Impersonation на бэкенд затронута не была: пользователь берётся из UGI-контекста `doAs`,
  который SASL-процессор выставляет корректно.
- Rewrite текста вью (`federation.view-text-rewrite.mode=REWRITE`) стал контекстно-безопасным.
  Прежний regex матчил любую пару `x.y` в любом месте SQL, поэтому определение вью могли испортить
  алиас таблицы, совпавший с именем БД, значение с точкой внутри строкового литерала или
  комментария, а также cross-catalog ссылки вроде `other_cat.sales.t`, у которых молча пропадал
  catalog-префикс. Теперь лексический сканер пропускает строковые литералы, комментарии `--` и
  `/* */`, числа и идентификаторы в backquote, а переписывает только database-квалификатор ссылки,
  стоящей в table-позиции (`FROM`, `JOIN`, `INTO`, `TABLE`, `UPDATE`). Трёхчастные ссылки
  `catalog.db.table` сохраняют catalog-префикс: на выходе схлопывается только
  `<backend catalog>.<db>.<table>` в имя внешней БД. Всё, что нельзя разрешить однозначно,
  остаётся нетронутым и логируется на уровне `DEBUG`.
- Shutdown hook теперь дожидается полной упорядоченной остановки. Раньше он
  останавливал только primary listener и сразу завершался, из-за чего JVM успевала
  сделать halt до того, как main-поток закроет дополнительные frontend listener'ы,
  management listener, backend-ресурсы router'а и front-door security.
- `MetastoreThriftServer.stop()` больше не гоняется с `serve()`. Остановка, попавшая
  в окно до сброса внутреннего флага `stopped_` в libthrift, раньше либо пропускалась
  целиком (guard `isServing()`), либо затиралась, оставляя accept-цикл крутиться на
  закрытом сокете. Потоки дополнительных listener'ов стали daemon-потоками, поэтому
  авария при старте одного listener'а больше не может оставить зомби-JVM с занятыми
  портами.
- `MetastoreThriftServer.stop()` больше не закрывает общий `FrontDoorSecurity`.
  Остановка одного listener'а раньше глушила потоки delegation-token secret manager'а
  для всех остальных; теперь закрывает тот компонент, который его создал.

### Производительность

- Rewrite текста вью больше не обходит весь граф результата через рефлексию. Thrift-поля, из
  которых транзитивно достижим `Table`, кэшируются по классу, поэтому поддеревья без view-текста
  (партиции, storage descriptors, column statistics) пропускаются целиком: ответ `get_partitions` с
  тысячами партиций больше не стоит тысяч reflective-вызовов на запрос. Переписывание найденной
  ссылки тоже больше не компилирует новый `Pattern` на каждый матч.
- Комплектный дефолтный `log4j.properties` больше не выбрасывает вывод proxy молча. Logger пакета
  proxy стоял на `DEBUG` с `additivity=false` и без собственных appender'ов, поэтому каждая строка
  proxy — включая structured audit record — рендерилась и отправлялась в никуда. У audit logger
  теперь свой appender `logs/hms-proxy-audit.log` (rolling по 100MB, 10 backup, без префикса
  layout, чтобы файл оставался валидным JSON lines).
- Per-request debug tracing выключен по умолчанию. Пакет proxy теперь логируется на `INFO`, так что
  `DebugLogUtil` больше не рендерит все аргументы запроса и backend-ответы на каждый RPC. Чтобы
  вернуть прежнее поведение, поставь `log4j.logger.io.github.mmalykhin.hmsproxy=DEBUG`.
- Management HTTP listener обслуживает запросы из выделенного пула потоков (`management.threads`,
  по умолчанию 4) вместо единственного встроенного dispatcher-потока. Вызов `/readyz`, залипший на
  недоступном backend или KDC, больше не блокирует liveness-проверки `/healthz` и scrape
  `/metrics`.
- `DebugLogUtil` рендерит в единый буфер с общим лимитом, поэтому коллекция больших Thrift-объектов
  перестаёт материализоваться, как только исчерпан бюджет ~4000 символов, вместо того чтобы строить
  и обрезать каждый элемент целиком.

## 2026-05-26

### Добавлено

- Hive 4.1.x backend adapter. `APACHE_4_1_0` теперь принимается как backend
  runtime profile per-catalog (`catalog.<name>.runtime-profile=APACHE_4_1_0`),
  когда внешний HMS этого каталога уже работает на Hive 4. Новый
  `Hive4BackendAdapter` поднимает два positional read метода, удалённых в
  Hive 4 (`get_table`, `get_table_objects_by_name`), до их `*_req`
  эквивалентов и разворачивает ответ обратно в Apache 3.1.3 return type;
  всё остальное идёт через стандартный изолированный `IMetaStoreClient` и
  binary-compatible Thrift делегацию. `BackendRuntime` и
  `BackendInvocationSession` теперь активируют изолированный classloader
  для любого профиля, у которого новый `MetastoreRuntimeProfile#requiresIsolation()`
  возвращает true (Hortonworks 3.1.0.x или Hive 4.1.0).

## 2026-05-25

### Добавлено

- Несколько Thrift front-end listener'ов на разных портах через
  `additional-frontends.<name>.*`. Каждый дополнительный listener выставляет
  свой `frontend-profile` (и использует свой `standalone-metastore-jar` для
  не-`APACHE_3_1_3` профилей), но шарит общий `RoutingMetaStoreProxy`,
  federation, security, audit и Prometheus стек с primary listener'ом.
  Позволяет, например, поднять в одном JVM Apache 3.1.3 listener на 9083 и
  Hortonworks 3.1.0.x на 9084; клиенты должны коннектиться на нужный порт,
  потому что Thrift-протокол не имеет version-negotiation handshake.
  Валидация: уникальные имена listener'ов, уникальные `bindHost:port`,
  коллизия с primary портом отклоняется, jar required для не-Apache профилей.
- Hive 4.1.x front-door bridge (`compatibility.frontend-profile=APACHE_4_1_0`).
  Принимает Hive 4 Thrift-клиентов и обслуживает их против Apache 3.1.3 backend
  через изолированный classloader и динамический Proxy — симметрично уже
  существующему `HortonworksFrontendBridge`. Покрывает 199 методов, общих с
  Apache 3.1.3, через binary-compatible Thrift делегацию плюс explicit
  positional mapping для Hive 4-only `*_req` wrappers, которые большинство
  клиентов вызывают на read/стандартном DDL (`get_database_req`,
  `get_databases_req`, `get_table_req`, `get_partition*_req`, `get_fields_req`,
  `create_table_req`, `drop_table_req`, `alter_table_req`, `truncate_table_req`
  и т.п.). Truly Hive 4-only API (data connectors, scheduled queries, stored
  procedures, packages, ACID v2 extensions) отвечают
  `TApplicationException UNKNOWN_METHOD`.
- `hive-metastore/hive-standalone-metastore-common-4.1.0.jar` добавлен в
  bundle для isolated frontend runtime.
- `APACHE_4_1_0` enum value в `FrontendProfile` и `MetastoreRuntimeProfile`.
  Последний запрещает использовать себя как backend (`BackendAdapterFactory`
  throws) — Hive 4 поддержан только как front-door profile.
- Iceberg REST Catalog frontend (экспериментально, read-only). Параллельный
  HTTP listener, настраиваемый через `rest-catalog.*`, открывает подмножество
  Iceberg REST Catalog spec — `GET /v1/config`, list/load namespace, list/load
  table — поверх того же routing/federation pipeline, что и Thrift HMS front
  door, через in-process `IMetaStoreClient` proxy. Доступен только
  `routing.default-catalog` (multi-catalog REST — на следующую итерацию).
- SPNEGO/Kerberos защита REST endpoint'а. Listener использует отдельный
  principal `HTTP/<host>@REALM` (`rest-catalog.kerberos.principal` +
  `.keytab`); аутентифицированный principal пробрасывается в
  `ClientRequestContext.remoteUser`, чтобы audit log соответствовал
  пользователю. Требует `security.mode=KERBEROS` на front door.

### Тесты

- Добавлена test-dependency `hadoop-minikdc` для валидации SPNEGO handshake
  end-to-end внутри одного JVM (`SpnegoIntegrationTest`).

---

## [v1.0.1] - 2026-05-19

## 2026-05-19

### Изменено

- Изолированный backend classloader теперь переиспользуется между перезагрузками
  `BackendRuntime` для одной и той же пары profile + jar, а не пересоздаётся каждый раз.
  Снижает classloader churn (и соответствующее давление на metaspace), когда несколько
  каталогов делят один изолированный runtime, и сокращает latency reconnect/reload.

## 2026-05-03

### Добавлено

- Серия версий nightly-сборок повышена с `0.1.x` до `1.0.x`: jgitver теперь выпускает
  `hms-proxy-1.0.<distance>-<sha>.jar` вместо `0.1.<distance>-<sha>.jar`, соответствуя
  заданной release-серии после `v1.0.0`. Тегированные сборки не затронуты
  (`hms-proxy-1.0.0.jar` для `v1.0.0`).

### Изменено

- Пробы `/readyz` к бэкендам теперь выполняются на выделенном bounded executor, размер
  которого задаётся через `routing.backend-state-polling.max-parallelism`, под общим
  дедлайном, прокинутым в `probeConnectivity(timeoutMs)` — так что таймаут на самом сокете
  тоже учитывает probe-бюджет. Раньше при выключенном backend-state polling каждый запрос
  readiness фанаутил `checkConnectivity()` через общий `ForkJoinPool` и джойнил без
  таймаута, из-за чего медленный или зависший HMS превращал `/readyz` в источник нагрузки
  и истощал общий пул. Probe-executor останавливается вместе с management-сервером.

### Исправлено

- Параллельные fanout-воркеры больше не мутируют родительский `RequestObservation` через
  ThreadLocal-пропагацию. У каждого воркера теперь собственный одноразовый observation, а
  сигнал compat-fallback возвращается родителю через `FanoutTaskResult`, так что родительский
  observation обновляется только в потоке запроса (раньше compat-fallback пути из
  воркер-потоков могли гонять non-volatile state).

## 2026-05-02

### Изменено

- Prometheus-метрики теперь ограничивают cardinality лейблов. Лейбл `exception` у
  `hms_proxy_backend_failures_total` и `hms_proxy_synthetic_read_lock_store_failures_total`
  нормализуется по whitelist известных исключений; неизвестные классы складываются в
  `other`. Каждая метрика дополнительно имеет soft-cap в 5000 различных серий — после
  достижения порога новые комбинации лейблов направляются в единую серию `overflow`,
  а не растят внутреннюю карту и Prometheus output без границ.

- Adaptive socket timeout теперь троттлит reconnect backend, чтобы избежать reconnect storm
  при нестабильной latency. Hysteresis расширен с фиксированных 1 s до
  `max(2 s, 25 % от текущего применённого таймаута)`, плюс добавлен настраиваемый cooldown
  (`routing.adaptive-timeout.reconnect-cooldown-ms`, по умолчанию 30 s), блокирующий
  reconnect подряд. Раньше каждый reconnect сбрасывал кэш impersonation-клиентов и заставлял
  заново выполнять Kerberos login, что делало осцилляцию дорогой.

- **Impersonation:** для каждого пользователя теперь поднимается персональный borrow/return
  пул backend Thrift-сессий вместо одной общей сессии, сериализованной через один транспорт.
  Размер пула и idle TTL настраиваются per-catalog: `catalog.<name>.impersonation-pool-max-size`
  (дефолт `4`) и `catalog.<name>.impersonation-session-idle-ttl-ms` (дефолт `0` — никогда не
  закрывать idle). Borrow-таймаут ограничен `latency-budget-ms` каталога; transport-фейл
  отбрасывает только сбойную сессию и retry-once делается на свежей. Adaptive-timeout
  reconnect и LRU-вытеснение per-user закрывают все сессии затронутого пользователя.

- Borrow из shared backend session pool теперь fail-fast, а не ждёт бесконечно. Borrow-путь
  использует `tryAcquire` с границей `latencyBudgetMs` каталога (или 30 s по умолчанию);
  exhaustion логируется WARN и поднимается клиенту как `MetaException`. Те же bounded
  `tryAcquire` применены в `reconnectShared()` и `close()`, чтобы admin-операции не зависали
  на in-flight RPC, удерживающих permits.

- Backend health-polling теперь параллельный и ограниченный. Новый параметр
  `routing.backend-state-polling.max-parallelism` (дефолт: число каталогов) задаёт размер
  выделенного `ThreadPoolExecutor`, который сабмитит все пробы параллельно под общим
  дедлайном — вместо последовательных `Future.get` по каждому бэкенду. На 20 бэкендах с
  таймаутом 5 s цикл polling падает с примерно 100 s до примерно 5 s.

### Добавлено

- Два новых Prometheus счётчика отражают динамику adaptive timeout:
  `hms_proxy_adaptive_timeout_reconnect_total{catalog}` для применённых реконнектов и
  `hms_proxy_adaptive_timeout_reconnect_skipped_total{catalog,reason}` для событий,
  подавленных hysteresis или cooldown. В Grafana dashboard добавлены три новых панели —
  общий rate реконнектов, per-catalog timeseries и стек подавленных событий по reason.

- Новые Prometheus-метрики для per-user impersonation pool:
  `hms_proxy_impersonation_pool_users{catalog}` (распределённые пользователи, кэшированные
  сейчас), `hms_proxy_impersonation_pool_sessions{catalog,state=active|idle}` (сессии по
  состоянию), `hms_proxy_impersonation_session_acquire_timeouts_total{catalog}` (per-user
  borrow-таймауты) и
  `hms_proxy_impersonation_session_evictions_total{catalog,reason=idle|transport_failure|user_evicted|user_capacity}`.
  В Grafana dashboard добавлена секция "Impersonation Pool" с четырьмя панелями по этим
  метрикам.

- Новый Prometheus-счётчик
  `hms_proxy_backend_session_acquire_timeouts_total{catalog,operation}` для fail-fast
  событий на shared backend session pool. `operation=borrow` — обычная RPC-диспетчеризация;
  `operation=reconnect` — admin reconnect, который не смог quiesce пул. В Grafana dashboard
  добавлены соответствующие панели.

### Исправлено

- Значения `Gauge` теперь хранятся как `AtomicLong` (через `Double.doubleToRawLongBits`)
  вместо `DoubleAdder`, что даёт lock-free атомарный `set()`/read. Прежний путь через
  `DoubleAdder` использовал `add(-current); add(value)` под локом, и конкурентные читатели
  могли видеть частичное обновление между двумя add.
- Кэш рефлексии в `ThriftReflectionCache` переехал со статической `ConcurrentHashMap` по
  ключу `Class<?>` на `ClassValue`, чтобы записи были привязаны к жизненному циклу `Class`
  и освобождались при перезагрузке изолированного runtime. Предотвращает classloader-утечки
  при повторных reload изолированного runtime.
- `IsolatedInvocationBridge` и cross-classloader конвертация `TBase` теперь кэшируют
  поиски `Method` и `Constructor`, убирая повторные `getMethod`/`getConstructor` на горячих
  путях.

---

## [v1.0.0] - 2026-04-29

## 2026-04-29

### Добавлено

- Вывод логов в консоль теперь дополнительно пишется в два файловых appender'а:
  `logs/hms-proxy.log` (rolling по 50MB, 10 backup) и `logs/hms-proxy-daily.log` (с суффиксом
  даты). История логов переживает рестарт и доступна для оффлайн-анализа.

### Изменено

- Grafana dashboard переписан и теперь покрывает все 13 экспортируемых метрик, сгруппированных
  в шесть секций — Requests & Latency, Backend Operations, Routing, Rate Limiting, Metadata
  Filtering, Synthetic Read Locks. Добавлены панели для ранее не покрытых
  `hms_proxy_rate_limited_total`, `hms_proxy_filtered_objects_total` и
  `hms_proxy_synthetic_read_lock_store_info`.
- GitHub Actions release-воркфлоу перестроены вокруг переиспользуемого `_release-build.yml`.
  Ручной `Release` dispatch теперь только считает следующий `vX.Y.Z` и печатает инструкции для
  создания подписанного тега локально; push тега запускает `Tag Release`, который собирает и
  публикует релиз. Push в `main` создаёт rolling `nightly` prerelease вместо прежних per-commit
  `build-*` и дневных `nightly-*` релизов.

### Исправлено

- Версия Maven-артефакта на тегированном коммите теперь соответствует тегу (например,
  `hms-proxy-1.0.0.jar` для тега `v1.0.0`), а не snapshot-паттерну. jgitver-параметр
  `tagVersionPattern` был хардкоднут тем же выражением, что и для нетегированных коммитов;
  теперь он установлен в дефолтный `${v}`. Snapshot-сборки на нетегированных коммитах сохраняют
  прежнее имя `0.1.<distance>-<sha>`.

## 2026-04-28

### Исправлено

- Если management HTTP или metastore Thrift listener не может забиндить заданный `host:port`
  (например, порт уже занят), proxy теперь логирует явный ERROR с указанием, какой listener упал
  и по какой причине, перед тем как exception пробрасывается дальше, а не выдаёт один raw stack
  trace перед ненулевым exit'ом.

## 2026-04-20

### Изменено

- Per-catalog shared backend session и `synchronized` вокруг вызовов заменены на borrow/return пул
  размером `catalog.<name>.shared-session-pool-size` (default `1`). Non-impersonated вызовы к одному
  каталогу теперь идут параллельно до размера пула, а не сериализуются через единственный Thrift
  transport. **Внимание:** дефолт `1` сохраняет прежнее сериализованное поведение — чтобы реально
  получить параллелизм, нужно явно выставить `catalog.<name>.shared-session-pool-size` (например,
  `8` или `16`) на каталог. Большие значения держат больше idle Thrift-сессий к backend HMS
  (с пропорциональной стоимостью Kerberos, если включён) и удлиняют дренаж в `reconnectShared`.
- **Breaking:** `synthetic-read-lock.store.mode` теперь обязательно задавать явно — как в
  properties-конфиге, так и при программной сборке `ProxyConfig`. Прежний молчаливый default
  `IN_MEMORY` был небезопасен для multi-instance deployment — synthetic SELECT-локи на non-default
  каталогах терялись при рестарте proxy или failover через load balancer без сигнала на старте.
  Выбирайте `IN_MEMORY` для одиночного инстанса (стартовый `WARN` про потерю SELECT-локов
  по-прежнему пишется) или `ZOOKEEPER` для HA. Если сконфигурированы
  `synthetic-read-lock.store.zookeeper.*`, `ZOOKEEPER` выводится автоматически. Для in-process
  builder'ов добавлен хелпер `ProxyConfig.SyntheticReadLockStoreConfig.inMemory()`.
- Проведён крупный внутренний рефакторинг конфигурации и operation-policy: вложенные config-record
  вынесены в top-level типы, пакет `config` разложен на тематические подпакеты, а реестр HMS
  операций разбит на per-category contributors. Внешнее поведение не меняется, кроме явного
  требования настроить synthetic-read-lock store.

### Исправлено

- Однократный retry на транспортной ошибке теперь дискардит только ту сессию, которая упала, а не
  пересоздаёт весь shared connection.
- `TApplicationException` больше не считается backend transport failure, поэтому proxy не делает
  лишние retry к живому серверу при dispatch-level ошибках вроде unsupported HDP wrapper RPC.
- Убраны некритичные compile/test warnings и добавлена минимальная test logging configuration,
  чтобы в тестах не шумело сообщение `"No appenders could be found"`.

### Документация

- Добавлены рекомендации по тюнингу shared-session pool, включая необходимость явно задавать
  `catalog.<name>.shared-session-pool-size` для реального параллелизма и описание компромиссов по
  idle session, Kerberos-cost и времени дренажа при reconnect.

## 2026-04-19

### Изменено

- Усилены backend health probe и `/readyz`: probe теперь используют ephemeral sessions, `/readyz`
  проверяет backend'ы параллельно, а JSON escaping теперь полностью покрывает control characters.
- Routing и config internals разбиты на более мелкие компоненты: `RoutingMetaStoreHandler`
  переименован в `RoutingMetaStoreProxy`, `BackendCallDispatcher`, `RoutingHandler` и
  `ProxyConfigLoader` разложены на focused collaborators и parsers, а per-RPC metadata сведена в
  декларативные policy registry.
- Снижен package coupling между routing, config, backend, frontend, federation и utility слоями:
  общие типы перенесены в более подходящие пакеты, а routing теперь завязан на интерфейс
  `FederationOperations`.

### Исправлено

- Исправлен head-of-line blocking в parallel fanout: готовые futures теперь собираются в рамках
  общего deadline, а не через последовательное ожидание каждого backend.
- Backend health probe больше не меняют живые shared sessions и не выбрасывают impersonation
  clients при дрейфе probe timeout.
- Исправлены устаревшие ссылки в `capabilities.yaml` после переименования в
  `RoutingMetaStoreProxy`.

## 2026-04-18

### Добавлено

- Добавлены настройки deadline для per-request hedged-read fanout и backend-state probe, а также
  максимального размера и idle TTL для impersonation client cache.

### Изменено

- Ускорены hot path в routing: синхронизированный rate limiter заменён на lock-free GCRA, а
  Thrift reflection в namespace translation и table-name extraction теперь кэшируется.
- Routing, namespace translation и wiring handler'ов разбиты на более мелкие компоненты, чтобы
  уменьшить package coupling и упростить unit tests.

### Исправлено

- Parallel fanout и backend-state probe теперь жёстко ограничены по времени, чтобы зависшие
  backend'ы не блокировали запросы и не подвешивали single-thread poller.
- При timeout fanout теперь отменяются все pending futures, чтобы не истощать thread pool.
- Убран blocking reconnect I/O под `synchronized` в backend client path.
- Исправлена утечка `ThreadLocal` в `RoutingMetaStoreHandler`.
- В namespace translation добавлено обнаружение циклов, чтобы избежать бесконечной рекурсии на
  циклических графах Thrift-объектов.

## 2026-04-15

### Добавлено

- Добавлена best-effort очистка данных при удалении external table из файловой системы routed
  catalog, если опция включена.

### Документация

- Задокументированы конфигурация и поведение external table drop purge в обоих README и в example
  properties.

## 2026-04-14

### Добавлено

- Добавлен rewrite location для external table на routed catalog; если исходная filesystem явно не
  задана, по умолчанию используется filesystem default catalog.

### Изменено

- Разбор config mode сделан регистронезависимым, включая режимы view rewrite.

### Исправлено

- Исправлена обработка запросов статистики с union payload в view-definition compatibility layer.

## 2026-04-13

### Документация

- Расширены smoke guides и smoke-покрытие для view rewrite и UDF-сценариев, включая
  real-installation smoke script.

## 2026-04-07

### Добавлено

- Добавлены режимы transactional DDL guard `REWRITE_TO_NON_TRANSACTIONAL` и
  `REWRITE_MANAGED_TO_EXTERNAL`; существующие режимы переименованы в более явные варианты.

### Исправлено

- Убраны ложные SASL `ERROR`-логи от probe-соединений, которые открывают сокет, но не отправляют
  SASL payload.

## 2026-04-06

### Изменено

- Пакетированная сборка теперь кладёт runtime-зависимости в отдельный каталог `lib/`.

### Исправлено

- Исправлена совместимость Hortonworks frontend: исключения из HDP-only методов и payload
  `alter_partitions_req` теперь корректно переводятся через границу classloader'ов.
- Скорректирован routing ACID-операций: `allocate_table_write_ids` и `get_valid_write_ids`
  направляются в default backend, а создание transactional tables на non-default catalog теперь
  завершается понятным `MetaException`.

## 2026-04-05

### Изменено

- Обработка запросов перестроена в interceptor chain, который разделяет rate limiting, lock
  handling, compatibility adaptation и routing.

### Исправлено

- Исправлена потеря request context в parallel fanout tasks и убрана неограниченная fanout queue.

## 2026-04-04

### Добавлено

- Добавлен latency-aware routing backend'ов с per-catalog latency budget, adaptive timeout,
  circuit breaker с half-open retry, optional backend-state polling и degraded routing для safe
  read-only fanout RPC.
- Добавлена request overload protection на основе token-bucket rate limits для client principal,
  source IP, source CIDR pool, HMS method families, catalog и high-risk RPC classes.
- Добавлены отдельные защитные классы для `write`, `ddl`, `txn` и `lock` RPC.
- Добавлена Prometheus observability для throttled requests через
  `hms_proxy_rate_limited_total` и `status="throttled"` в `hms_proxy_requests_total`.

### Документация

- Задокументированы latency-aware routing knobs, per-catalog latency budget и расширенный payload
  `/readyz` в обоих README и в example properties.
- Задокументированы конфигурация overload protection и её operating model в обоих README и в
  example properties.

## 2026-04-03

### Добавлено

- Добавлен synthetic proxy read-lock shim для non-ACID `SELECT` на non-default catalog.
- Добавлено прямое smoke-покрытие для synthetic non-transactional `NO_TXN` lock сценариев,
  включая DB lock в стиле `CREATE TABLE` и partition lock в стиле rename/drop на non-default catalog.
- Добавлено хранение synthetic read-lock state в ZooKeeper, чтобы после падения одного proxy
  транзакции и lock lifecycle могли продолжаться через соседний instance.
- Добавлена observability для synthetic lock: Prometheus-метрики, gauge активных lock,
  счётчики handoff между proxy instance, счётчики store failures и панели Grafana.

### Изменено

- Persistent token-store RPC теперь обрабатываются локально в proxy, а не проксируются дальше.
- Backend lock failures теперь поднимаются клиенту как `MetaException`, чтобы поведение было
  прозрачнее и стабильнее.

### Исправлено

- Исправлена policy для namespace-less HMS routing.
- Исправлена обработка synthetic lock для non-transactional `NO_TXN` DDL lock на non-default
  catalog, включая `CREATE TABLE` и partition rename, которые Hive ведёт через txn/lock API.
- Front-door security теперь стартует раньше backend runtimes.
- Убран нежелательный UGI fallback до keytab login на front door.
- ZooKeeper SASL JAAS теперь настраивается до старта token manager.
- Исправлен ZooKeeper integration test: в средах без права bind локального порта embedded
  `TestingServer` теперь корректно пропускается, а не валит весь suite.

### Документация

- Задокументированы ZooKeeper token-store credentials, overrides, текущее поведение
  namespace-less routing и расширенные synthetic `NO_TXN` smoke-сценарии.

## 2026-04-02

### Добавлено

- Добавлены management HTTP endpoints для health, readiness и metrics.
- Добавлены Prometheus-метрики и стартовый Grafana dashboard.
- Добавлены structured audit log и Kerberos readiness checks.
- Добавлены per-catalog access modes.
- Добавлена поддержка Hortonworks `3.1.5` metastore runtime.
- Добавлен HDP passthrough для table extensions и materialized views.
- Добавлен compatibility layer для rewrite view definitions.
- Добавлен GitHub Actions CI.

### Изменено

- Compatibility и federation layers разделены, чтобы упростить routing и translation flow.
- Routing policy отвязан от compatibility bridge.
- Расширены compatibility fallback path для HDP-запросов.
- Добавлен cache для unsupported wrapper RPC на Hortonworks backend.
- В fat JAR выровнены Curator dependencies.

### Исправлено

- Включена Kerberos authentication для `ZooKeeperTokenStore`.
- Front-door ZooKeeper token store теперь использует keytab login user.
- Transactional DDL mode ограничен managed tables.

### Документация

- Расширена observability documentation.
- Добавлены compatibility и test matrices.
- Уточнена разница между proxyuser и ZooKeeper configuration.
- Обновлена общая документация по management и compatibility функциям.

## 2026-04-01

### Добавлено

- Добавлен manual HMS smoke client.
- Добавлен transactional DDL guard.

### Изменено

- Унифицированы конфигурация и поведение transactional DDL guard.
- Обобщена обработка HDP compatibility requests.
- Улучшены smoke tests и их покрытие.
- Добавлена `jgitver`-based versioning схема.

### Исправлено

- Исправлен набор routing edge cases в metastore path.

## 2026-03-31

### Добавлено

- Добавлен Hortonworks frontend compatibility bridge.
- Добавлены русская документация и двуязычные smoke guides.
- Добавлены vendored standalone metastore JAR для поддерживаемых runtime.

### Изменено

- Переработаны metastore runtimes и расширено покрытие Hortonworks bridge.
- Уточнена txn routing policy для multi-catalog режима.
- ACID lifecycle RPC прибиты к default catalog.
- Репозиторий реорганизован по модулям и пакетам.
- Исходники и тесты разнесены по package-based layout.
- Для части HDP сценариев добавлен fallback на Apache runtime.

### Исправлено

- Добавлен корректный `_HOST` Kerberos principal resolution.
- Исправлен isolated Hive class loading.
- Исправлены регрессии в HDP isolation после рефакторинга.
- Исправлен package для application main class.

## 2026-03-30

### Документация

- Уточнены требования к proxyuser для front-door delegation-token path.

## 2026-03-28

### Изменено

- Сужен compatibility routing, который отправлял часть запросов в default backend.

## 2026-03-27

### Добавлено

- Добавлена поддержка managed и ACID tables вместе с regression coverage.
- Добавлены shared backend `HiveConf` overrides.

### Изменено

- Сохранено backend catalog name при compatibility internalize.
- Default catalog names больше не префиксуются при namespace translation.

### Исправлено

- Внесён пакет исправлений для multi-catalog routing и compatibility path.

## 2026-03-26

### Добавлено

- Добавлено ZooKeeper-backed storage для token-related state.
- Добавлена настройка `routing.catalog-db-separator`.

### Изменено

- Логика impersonation разделена на более явные path, проведён сопутствующий рефакторинг.

### Исправлено

- Внесён большой пакет исправлений вокруг token storage, routing и request handling.

## 2026-03-25

### Добавлено

- Добавлен per-user cache для impersonation flows.
- Добавлена front-door delegation-token поддержка.
- Добавлены тесты для global-function handling.

### Исправлено

- Исправлены `get_all_functions()` и связанные global-function path.
- Исправлены keytab handling и ряд проблем в delegation-token / impersonation сценариях.

## 2026-03-23

### Добавлено

- Добавлена поддержка client keytab.
- Добавлена начальная поддержка impersonation.

### Исправлено

- Внесён первый пакет стабилизационных исправлений для authentication и request flow.

## 2026-03-19

### Изменено

- Добавлен debug logging и доработана logging configuration.
- Обновлён набор зависимостей для fat JAR сборки.

### Исправлено

- Исправлены проблемы logging configuration, найденные на раннем этапе упаковки.

## 2026-03-17

### Добавлено

- Добавлена сборка fat JAR через Maven Shade Plugin.

### Документация

- Расширен security section примерами Kerberos и non-Kerberos конфигурации.

### Исправлено

- Убрана лишняя runtime-зависимость от tools.

## 2026-03-16

### Исправлено

- Внесён ранний пакет стабилизационных исправлений после первичного bootstrap.

## 2026-03-12

### Добавлено

- Первичный bootstrap репозитория.
- Первый рабочий implementation commit.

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

