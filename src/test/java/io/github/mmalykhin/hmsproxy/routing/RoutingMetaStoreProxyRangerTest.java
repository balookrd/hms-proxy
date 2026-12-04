package io.github.mmalykhin.hmsproxy.routing;

import io.github.mmalykhin.hmsproxy.backend.ApacheBackendAdapter;
import io.github.mmalykhin.hmsproxy.backend.CatalogBackend;
import io.github.mmalykhin.hmsproxy.config.ProxyConfig;
import io.github.mmalykhin.hmsproxy.config.catalog.CatalogAccessMode;
import io.github.mmalykhin.hmsproxy.config.catalog.CatalogConfig;
import io.github.mmalykhin.hmsproxy.config.catalog.CatalogExposureMode;
import io.github.mmalykhin.hmsproxy.config.catalog.ExternalTableDropPurgeMode;
import io.github.mmalykhin.hmsproxy.config.catalog.ExternalTableLocationRewriteMode;
import io.github.mmalykhin.hmsproxy.config.catalog.ViewTextRewriteMode;
import io.github.mmalykhin.hmsproxy.config.compatibility.CompatibilityConfig;
import io.github.mmalykhin.hmsproxy.config.ddlguard.TransactionalDdlGuardConfig;
import io.github.mmalykhin.hmsproxy.config.ddlguard.TransactionalDdlGuardMode;
import io.github.mmalykhin.hmsproxy.config.federation.FederationConfig;
import io.github.mmalykhin.hmsproxy.config.management.ManagementConfig;
import io.github.mmalykhin.hmsproxy.config.ratelimit.RateLimitConfig;
import io.github.mmalykhin.hmsproxy.config.routing.AdaptiveTimeoutConfig;
import io.github.mmalykhin.hmsproxy.config.routing.BackendConfig;
import io.github.mmalykhin.hmsproxy.config.routing.BackendStatePollingConfig;
import io.github.mmalykhin.hmsproxy.config.routing.CircuitBreakerConfig;
import io.github.mmalykhin.hmsproxy.config.routing.DatabaseListCacheConfig;
import io.github.mmalykhin.hmsproxy.config.routing.DatabaseMetadataCacheConfig;
import io.github.mmalykhin.hmsproxy.config.routing.DegradedRoutingPolicy;
import io.github.mmalykhin.hmsproxy.config.routing.HedgedReadConfig;
import io.github.mmalykhin.hmsproxy.config.routing.IcebergPointerGuardConfig;
import io.github.mmalykhin.hmsproxy.config.routing.LatencyRoutingConfig;
import io.github.mmalykhin.hmsproxy.config.security.CatalogRangerConfig;
import io.github.mmalykhin.hmsproxy.config.security.RangerConfig;
import io.github.mmalykhin.hmsproxy.config.security.SecurityConfig;
import io.github.mmalykhin.hmsproxy.config.security.SecurityMode;
import io.github.mmalykhin.hmsproxy.config.server.FrontendProfile;
import io.github.mmalykhin.hmsproxy.config.server.MetastoreRuntimeProfile;
import io.github.mmalykhin.hmsproxy.config.server.ServerConfig;
import io.github.mmalykhin.hmsproxy.config.syntheticlock.SyntheticReadLockStoreConfig;
import io.github.mmalykhin.hmsproxy.federation.FederationLayer;
import io.github.mmalykhin.hmsproxy.observability.ProxyObservability;
import io.github.mmalykhin.hmsproxy.security.ClientRequestContext;
import io.github.mmalykhin.hmsproxy.security.ranger.MetadataAuthorizer;
import io.github.mmalykhin.hmsproxy.security.ranger.RangerMetadataAuthorizer;
import java.lang.reflect.Method;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.hadoop.hive.metastore.api.CreationMetadata;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.ForeignKeysRequest;
import org.apache.hadoop.hive.metastore.api.ForeignKeysResponse;
import org.apache.hadoop.hive.metastore.api.GetValidWriteIdsRequest;
import org.apache.hadoop.hive.metastore.api.GetValidWriteIdsResponse;
import org.apache.hadoop.hive.metastore.api.Materialization;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.PartitionEventType;
import org.apache.hadoop.hive.metastore.api.PartitionValuesRequest;
import org.apache.hadoop.hive.metastore.api.PartitionValuesResponse;
import org.apache.hadoop.hive.metastore.api.PartitionsByExprRequest;
import org.apache.hadoop.hive.metastore.api.PartitionsByExprResult;
import org.apache.hadoop.hive.metastore.api.PartitionsStatsRequest;
import org.apache.hadoop.hive.metastore.api.PrimaryKeysRequest;
import org.apache.hadoop.hive.metastore.api.PrimaryKeysResponse;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.TableStatsRequest;
import org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore;
import org.apache.ranger.plugin.model.RangerPolicy;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.service.RangerBasePlugin;
import org.apache.ranger.plugin.util.ServicePolicies;
import org.junit.Assert;
import org.junit.Test;
import static io.github.mmalykhin.hmsproxy.routing.RoutingMetaStoreProxyTestSupport.*;

public class RoutingMetaStoreProxyRangerTest {

  @Test
  public void testSharedCacheFilteredByRanger() throws Throwable {
    CatalogRangerConfig cat1Ranger = new CatalogRangerConfig(
        true, null, "c1_hive_svc", "hive", "hms-proxy", null, 30000L, 5000, 5000, null, null, null, false);
    RangerConfig ranger = new RangerConfig(
        true, cat1Ranger, Map.of("catalog1", cat1Ranger));

    CatalogConfig catalog1Config = new CatalogConfig(
        "catalog1", "c1", null, true, CatalogAccessMode.READ_WRITE, List.of(),
        CatalogExposureMode.ALLOW_ALL, List.of(), Map.of(), MetastoreRuntimeProfile.APACHE_3_1_3, null,
        Map.of("hive.metastore.uris", "thrift://one"), 5000L, 10, 60000L, 10, 10, 60000L, cat1Ranger);

    ProxyConfig config = new ProxyConfig(
        new ServerConfig("test", "127.0.0.1", 9083, 1, 4),
        new SecurityConfig(SecurityMode.NONE, null, null, null, null, true, Map.of()),
        ".",
        "catalog1",
        Map.of("catalog1", catalog1Config),
        new BackendConfig(Map.of()),
        new CompatibilityConfig(FrontendProfile.APACHE_3_1_3, null, null, false),
        new FederationConfig(false, ViewTextRewriteMode.DISABLED, false),
        new TransactionalDdlGuardConfig(TransactionalDdlGuardMode.DISABLED, List.of()),
        new ManagementConfig(false, "127.0.0.1", 10083),
        null,
        SyntheticReadLockStoreConfig.inMemory(),
        RateLimitConfig.disabled(),
        new LatencyRoutingConfig(
            new BackendStatePollingConfig(false, 10_000, 5_000L),
            new AdaptiveTimeoutConfig(false, 2_000L, 1_000L, 10_000L, 4.0d, 0.2d),
            new CircuitBreakerConfig(false, 1, 200L),
            new HedgedReadConfig(false, 1, 30_000L),
            DegradedRoutingPolicy.STRICT,
            new DatabaseListCacheConfig(60_000L, 100, true),
            new DatabaseMetadataCacheConfig(60_000L, 100, true)),
        IcebergPointerGuardConfig.defaults(),
        List.of(),
        ranger
    );

    AtomicInteger getAllDatabasesCalls = new AtomicInteger();
    AtomicInteger getDatabaseCalls = new AtomicInteger();
    AtomicInteger getAllTablesCalls = new AtomicInteger();

    CatalogBackend backend1 = newBackend(
        config,
        catalog1Config,
        new ApacheBackendAdapter(),
        newBackendRuntime(
            config,
            catalog1Config,
            newSession((proxy, method, args) -> {
              if ("get_all_databases".equals(method.getName())) {
                getAllDatabasesCalls.incrementAndGet();
                return List.of("sales", "finance", "hr");
              }
              if ("get_database".equals(method.getName())) {
                getDatabaseCalls.incrementAndGet();
                String dbName = (String) args[0];
                Database db = new Database();
                db.setName(dbName);
                db.setDescription(dbName + " description");
                return db;
              }
              if ("get_all_tables".equals(method.getName())) {
                getAllTablesCalls.incrementAndGet();
                return List.of("orders", "customers", "secret_reports");
              }
              if ("get_tables".equals(method.getName())) {
                return List.of("orders", "customers", "secret_reports");
              }
              if ("get_table".equals(method.getName())) {
                String dbName = (String) args[0];
                String tableName = (String) args[1];
                Table t = new Table();
                t.setDbName(dbName);
                t.setTableName(tableName);
                t.setOwner("owner");
                t.setTableType("MANAGED_TABLE");
                return t;
              }
              throw new UnsupportedOperationException(method.getName());
            })));

    LinkedHashMap<String, CatalogBackend> backends = new LinkedHashMap<>();
    backends.put("catalog1", backend1);
    ProxyObservability observability = new ProxyObservability(config);
    CatalogRouter router = new CatalogRouter(config, backends);

    ServicePolicies servicePolicies = buildServicePolicies("c1_hive_svc");
    MetadataAuthorizer customAuthorizer = new RangerMetadataAuthorizer(ranger, config.catalogs()) {
      @Override
      protected RangerBasePlugin createPlugin(String catalogName, CatalogRangerConfig config) {
        RangerBasePlugin plugin = super.createPlugin(catalogName, config);
        plugin.setPolicies(servicePolicies);
        return plugin;
      }
    };

    FederationLayer federationLayer = new FederationLayer(config, router);
    DatabaseListCache listCache = new DatabaseListCache(config.latencyRouting().databaseListCache());
    DatabaseMetadataCache metaCache = new DatabaseMetadataCache(config.latencyRouting().databaseMetadataCache(), listCache);
    RequestRateLimiter rateLimiter = new RequestRateLimiter(config, observability.metrics());
    AdmissionGate admissionGate = new AdmissionGate(new BackendRoutingController(config, router, observability), rateLimiter);
    BackendCallDispatcher dispatcher = new BackendCallDispatcher(
        new io.github.mmalykhin.hmsproxy.compatibility.CompatibilityLayer(config, null),
        admissionGate,
        observability,
        new FanoutExecutor(new BackendRoutingController(config, router, observability), router, admissionGate));

    RoutingHandler routingHandler = new RoutingHandler(
        config,
        router,
        federationLayer,
        new io.github.mmalykhin.hmsproxy.compatibility.CompatibilityLayer(config, null),
        observability,
        dispatcher,
        new ImpersonationResolver(config),
        listCache,
        metaCache,
        null,
        customAuthorizer);

    Method getAllDbsMethod = ThriftHiveMetastore.Iface.class.getMethod("get_all_databases");
    Method getDbMethod = ThriftHiveMetastore.Iface.class.getMethod("get_database", String.class);
    Method getAllTablesMethod = ThriftHiveMetastore.Iface.class.getMethod("get_all_tables", String.class);
    Method getTablesMethod = ThriftHiveMetastore.Iface.class.getMethod("get_tables", String.class, String.class);
    Method getTableMethod = ThriftHiveMetastore.Iface.class.getMethod("get_table", String.class, String.class);

    org.apache.hadoop.security.UserGroupInformation aliceUgi =
        org.apache.hadoop.security.UserGroupInformation.createRemoteUser("alice");
    org.apache.hadoop.security.UserGroupInformation bobUgi =
        org.apache.hadoop.security.UserGroupInformation.createRemoteUser("bob");

    // 1. Alice queries get_all_databases
    @SuppressWarnings("unchecked")
    List<String> aliceDbs = (List<String>) invokeAs(aliceUgi, routingHandler, getAllDbsMethod);
    Assert.assertEquals(1, getAllDatabasesCalls.get());
    Assert.assertEquals(List.of("sales"), aliceDbs);

    // 2. Bob queries get_all_databases -> shared cache hit! getAllDatabasesCalls remains 1
    @SuppressWarnings("unchecked")
    List<String> bobDbs = (List<String>) invokeAs(bobUgi, routingHandler, getAllDbsMethod);
    Assert.assertEquals(1, getAllDatabasesCalls.get());
    Assert.assertEquals(List.of("finance"), bobDbs);

    // 3. Alice queries get_database("sales") -> 1 backend call
    Database aliceSales = (Database) invokeAs(aliceUgi, routingHandler, getDbMethod, "sales");
    Assert.assertEquals("sales", aliceSales.getName());
    Assert.assertEquals(1, getDatabaseCalls.get());

    // 4. Bob queries get_database("sales") -> rejected by Ranger with MetaException, no extra backend call
    try {
      invokeAs(bobUgi, routingHandler, getDbMethod, "sales");
      Assert.fail("Bob should not have access to 'sales'");
    } catch (org.apache.hadoop.hive.metastore.api.MetaException expected) {
      Assert.assertTrue(expected.getMessage().contains("sales"));
      Assert.assertTrue(expected.getMessage().startsWith("Access denied:"));
    }
    Assert.assertEquals(1, getDatabaseCalls.get());

    // 5. Bob queries get_database("finance") -> loads finance, 2nd backend call
    Database bobFinance = (Database) invokeAs(bobUgi, routingHandler, getDbMethod, "finance");
    Assert.assertEquals("finance", bobFinance.getName());
    Assert.assertEquals(2, getDatabaseCalls.get());

    // 6. Alice queries get_all_tables("sales") -> filters to only allowed tables
    @SuppressWarnings("unchecked")
    List<String> aliceTables = (List<String>) invokeAs(aliceUgi, routingHandler, getAllTablesMethod, "sales");
    Assert.assertEquals(1, getAllTablesCalls.get());
    // Alice policy allows orders and customers, but not secret_reports
    Assert.assertEquals(List.of("orders", "customers"), aliceTables);

    // 7. Alice queries get_tables("sales", ".*") -> filters pattern results to only allowed tables
    @SuppressWarnings("unchecked")
    List<String> alicePatternTables = (List<String>) invokeAs(aliceUgi, routingHandler, getTablesMethod, "sales", ".*");
    Assert.assertEquals(List.of("orders", "customers"), alicePatternTables);

    // 8. Alice queries get_table for allowed table "orders" -> succeeds
    Table aliceOrderTable = (Table) invokeAs(aliceUgi, routingHandler, getTableMethod, "sales", "orders");
    Assert.assertEquals("orders", aliceOrderTable.getTableName());

    // 9. Alice queries get_table for forbidden table "secret_reports" in allowed db -> rejected by Ranger with MetaException
    try {
      invokeAs(aliceUgi, routingHandler, getTableMethod, "sales", "secret_reports");
      Assert.fail("Alice should not have access to 'secret_reports'");
    } catch (org.apache.hadoop.hive.metastore.api.MetaException expected) {
      Assert.assertTrue(expected.getMessage().contains("secret_reports"));
      Assert.assertTrue(expected.getMessage().startsWith("Access denied:"));
    }

    // 10. Bob queries get_table for "sales.orders" -> rejected by Ranger with MetaException
    try {
      invokeAs(bobUgi, routingHandler, getTableMethod, "sales", "orders");
      Assert.fail("Bob should not have access to 'sales.orders'");
    } catch (org.apache.hadoop.hive.metastore.api.MetaException expected) {
      Assert.assertTrue(expected.getMessage().contains("sales"));
      Assert.assertTrue(expected.getMessage().startsWith("Access denied:"));
    }

    // 10b. Bob queries get_all_tables for forbidden database "sales" -> returns empty list, no exception
    @SuppressWarnings("unchecked")
    List<String> bobTables = (List<String>) invokeAs(bobUgi, routingHandler, getAllTablesMethod, "sales");
    Assert.assertTrue(bobTables.isEmpty());

    // 11. Group-based authorization: Charlie (group sales) & David (group finance)
    org.apache.hadoop.security.UserGroupInformation charlieSalesUgi =
        org.apache.hadoop.security.UserGroupInformation.createUserForTesting("charlie", new String[]{"sales"});
    @SuppressWarnings("unchecked")
    List<String> charlieDbs = (List<String>) invokeAs(charlieSalesUgi, routingHandler, getAllDbsMethod);
    Assert.assertEquals(List.of("sales"), charlieDbs);

    Table charlieOrderTable = (Table) invokeAs(charlieSalesUgi, routingHandler, getTableMethod, "sales", "orders");
    Assert.assertEquals("orders", charlieOrderTable.getTableName());

    try {
      invokeAs(charlieSalesUgi, routingHandler, getDbMethod, "finance");
      Assert.fail("Charlie (sales group) should not have access to 'finance'");
    } catch (org.apache.hadoop.hive.metastore.api.MetaException expected) {
      Assert.assertTrue(expected.getMessage().contains("finance"));
      Assert.assertTrue(expected.getMessage().startsWith("Access denied:"));
    }

    org.apache.hadoop.security.UserGroupInformation davidFinanceUgi =
        org.apache.hadoop.security.UserGroupInformation.createUserForTesting("david", new String[]{"finance"});
    @SuppressWarnings("unchecked")
    List<String> davidDbs = (List<String>) invokeAs(davidFinanceUgi, routingHandler, getAllDbsMethod);
    Assert.assertEquals(List.of("finance"), davidDbs);

    // 12. Spark system reserved database 'global_temp' and Hive placeholder '_dummy_database'
    // must bypass Ranger access denial and throw NoSuchObjectException (not MetaException)
    // even when maskUnauthorizedAsNotFound = false.
    try {
      invokeAs(bobUgi, routingHandler, getDbMethod, "global_temp");
      Assert.fail("Expected NoSuchObjectException for global_temp");
    } catch (NoSuchObjectException expected) {
      Assert.assertTrue(expected.getMessage().contains("global_temp"));
    }

    try {
      invokeAs(bobUgi, routingHandler, getDbMethod, "_dummy_database");
      Assert.fail("Expected NoSuchObjectException for _dummy_database");
    } catch (NoSuchObjectException expected) {
      Assert.assertTrue(expected.getMessage().contains("_dummy_database"));
    }

    try {
      invokeAs(bobUgi, routingHandler, getTableMethod, "global_temp", "some_view");
      Assert.fail("Expected NoSuchObjectException for global_temp table");
    } catch (NoSuchObjectException expected) {
      Assert.assertTrue(expected.getMessage().contains("global_temp"));
    }

    try {
      invokeAs(bobUgi, routingHandler, getTableMethod, "_dummy_database", "_dummy_table");
      Assert.fail("Expected NoSuchObjectException for _dummy_database table");
    } catch (NoSuchObjectException expected) {
      Assert.assertTrue(expected.getMessage().contains("_dummy_database"));
    }

    String hdfsPath = "hdfs://titanium/warehouse/tablespace/external/hive/amdocs_arena_lz.db/csvlogs/tasks/";
    try {
      invokeAs(bobUgi, routingHandler, getTableMethod, "csv", hdfsPath);
      Assert.fail("Expected NoSuchObjectException for Spark path-based table csv.hdfs://...");
    } catch (NoSuchObjectException expected) {
      Assert.assertTrue(expected.getMessage().contains("csv"));
      Assert.assertTrue(expected.getMessage().contains(hdfsPath));
    }

    try {
      invokeAs(bobUgi, routingHandler, getDbMethod, "csv");
      Assert.fail("Expected NoSuchObjectException for get_database(csv)");
    } catch (NoSuchObjectException expected) {
      Assert.assertTrue(expected.getMessage().contains("csv"));
    }

    try {
      invokeAs(bobUgi, routingHandler, getDbMethod, "csv.\"" + hdfsPath + "\"");
      Assert.fail("Expected NoSuchObjectException for get_database(csv.\"hdfs://...\")");
    } catch (NoSuchObjectException expected) {
      Assert.assertTrue(expected.getMessage().contains("csv"));
    }

    try {
      invokeAs(bobUgi, routingHandler, getTableMethod, "default", "csv.\"" + hdfsPath + "\"");
      Assert.fail("Expected NoSuchObjectException for get_table(default, csv.\"hdfs://...\")");
    } catch (NoSuchObjectException expected) {
      Assert.assertTrue(expected.getMessage().contains("csv"));
    }

    try {
      invokeAs(bobUgi, routingHandler, getTableMethod, "csv", "\"" + hdfsPath + "\"");
      Assert.fail("Expected NoSuchObjectException for get_table(csv, \"hdfs://...\")");
    } catch (NoSuchObjectException expected) {
      Assert.assertTrue(expected.getMessage().contains("csv"));
    }

    customAuthorizer.close();
  }

  @Test
  public void testMaskUnauthorizedAsNotFound() throws Throwable {
    CatalogRangerConfig cat1Ranger = new CatalogRangerConfig(
        true, null, "c1_hive_svc", "hive", "hms-proxy", null, 30000L, 5000, 5000, null, null, null, false, true, true);
    RangerConfig ranger = new RangerConfig(
        true, cat1Ranger, Map.of("catalog1", cat1Ranger));

    CatalogConfig catalog1Config = new CatalogConfig(
        "catalog1", "c1", null, true, CatalogAccessMode.READ_WRITE, List.of(),
        CatalogExposureMode.ALLOW_ALL, List.of(), Map.of(), MetastoreRuntimeProfile.APACHE_3_1_3, null,
        Map.of("hive.metastore.uris", "thrift://one"), 5000L, 10, 60000L, 10, 10, 60000L, cat1Ranger);

    ProxyConfig config = new ProxyConfig(
        new ServerConfig("test", "127.0.0.1", 9083, 1, 4),
        new SecurityConfig(SecurityMode.NONE, null, null, null, null, true, Map.of()),
        ".",
        "catalog1",
        Map.of("catalog1", catalog1Config),
        new BackendConfig(Map.of()),
        new CompatibilityConfig(FrontendProfile.APACHE_3_1_3, null, null, false),
        new FederationConfig(false, ViewTextRewriteMode.DISABLED, false),
        new TransactionalDdlGuardConfig(TransactionalDdlGuardMode.DISABLED, List.of()),
        new ManagementConfig(false, "127.0.0.1", 10083),
        null,
        SyntheticReadLockStoreConfig.inMemory(),
        RateLimitConfig.disabled(),
        new LatencyRoutingConfig(
            new BackendStatePollingConfig(false, 10_000, 5_000L),
            new AdaptiveTimeoutConfig(false, 2_000L, 1_000L, 10_000L, 4.0d, 0.2d),
            new CircuitBreakerConfig(false, 1, 200L),
            new HedgedReadConfig(false, 1, 30_000L),
            DegradedRoutingPolicy.STRICT,
            new DatabaseListCacheConfig(60_000L, 100, true),
            new DatabaseMetadataCacheConfig(60_000L, 100, true)),
        IcebergPointerGuardConfig.defaults(),
        List.of(),
        ranger
    );

    CatalogBackend backend1 = newBackend(
        config,
        catalog1Config,
        new ApacheBackendAdapter(),
        newBackendRuntime(
            config,
            catalog1Config,
            newSession((proxy, method, args) -> {
              if ("get_database".equals(method.getName())) {
                Database db = new Database();
                db.setName((String) args[0]);
                return db;
              }
              if ("get_table".equals(method.getName())) {
                Table t = new Table();
                t.setDbName((String) args[0]);
                t.setTableName((String) args[1]);
                return t;
              }
              throw new UnsupportedOperationException(method.getName());
            })));

    LinkedHashMap<String, CatalogBackend> backends = new LinkedHashMap<>();
    backends.put("catalog1", backend1);
    ProxyObservability observability = new ProxyObservability(config);
    CatalogRouter router = new CatalogRouter(config, backends);

    ServicePolicies servicePolicies = buildServicePolicies("c1_hive_svc");
    MetadataAuthorizer customAuthorizer = new RangerMetadataAuthorizer(ranger, config.catalogs()) {
      @Override
      protected RangerBasePlugin createPlugin(String catalogName, CatalogRangerConfig config) {
        RangerBasePlugin plugin = super.createPlugin(catalogName, config);
        plugin.setPolicies(servicePolicies);
        return plugin;
      }
    };

    FederationLayer federationLayer = new FederationLayer(config, router);
    DatabaseListCache listCache = new DatabaseListCache(config.latencyRouting().databaseListCache());
    DatabaseMetadataCache metaCache = new DatabaseMetadataCache(config.latencyRouting().databaseMetadataCache(), listCache);
    RequestRateLimiter rateLimiter = new RequestRateLimiter(config, observability.metrics());
    AdmissionGate admissionGate = new AdmissionGate(new BackendRoutingController(config, router, observability), rateLimiter);
    BackendCallDispatcher dispatcher = new BackendCallDispatcher(
        new io.github.mmalykhin.hmsproxy.compatibility.CompatibilityLayer(config, null),
        admissionGate,
        observability,
        new FanoutExecutor(new BackendRoutingController(config, router, observability), router, admissionGate));

    RoutingHandler routingHandler = new RoutingHandler(
        config,
        router,
        federationLayer,
        new io.github.mmalykhin.hmsproxy.compatibility.CompatibilityLayer(config, null),
        observability,
        dispatcher,
        new ImpersonationResolver(config),
        listCache,
        metaCache,
        null,
        customAuthorizer);

    Method getDbMethod = ThriftHiveMetastore.Iface.class.getMethod("get_database", String.class);
    Method getTableMethod = ThriftHiveMetastore.Iface.class.getMethod("get_table", String.class, String.class);

    org.apache.hadoop.security.UserGroupInformation aliceUgi =
        org.apache.hadoop.security.UserGroupInformation.createRemoteUser("alice");
    org.apache.hadoop.security.UserGroupInformation bobUgi =
        org.apache.hadoop.security.UserGroupInformation.createRemoteUser("bob");

    // With maskUnauthorizedAsNotFound = true, unauthorized objects throw NoSuchObjectException
    try {
      invokeAs(bobUgi, routingHandler, getDbMethod, "sales");
      Assert.fail("Bob should not have access to 'sales'");
    } catch (NoSuchObjectException expected) {
      Assert.assertTrue(expected.getMessage().contains("sales"));
      Assert.assertTrue(expected.getMessage().contains("is not accessible"));
    }

    try {
      invokeAs(aliceUgi, routingHandler, getTableMethod, "sales", "secret_reports");
      Assert.fail("Alice should not have access to 'secret_reports'");
    } catch (NoSuchObjectException expected) {
      Assert.assertTrue(expected.getMessage().contains("secret_reports"));
      Assert.assertTrue(expected.getMessage().contains("is not accessible"));
    }

    try {
      invokeAs(bobUgi, routingHandler, getTableMethod, "sales", "orders");
      Assert.fail("Bob should not have access to 'sales.orders'");
    } catch (NoSuchObjectException expected) {
      Assert.assertTrue(expected.getMessage().contains("sales"));
      Assert.assertTrue(expected.getMessage().contains("is not accessible"));
    }

    customAuthorizer.close();
  }

  @Test
  public void testServicePrincipalBypassFailClosedAndAlternativeReadRpcEnforcement() throws Throwable {
    CatalogRangerConfig cat1Ranger = new CatalogRangerConfig(
        true, null, "c1_hive_svc", "hive", "hms-proxy", null, 30000L, 5000, 5000, null, null, null, false, false, false);
    RangerConfig ranger = new RangerConfig(
        true, cat1Ranger, Map.of("catalog1", cat1Ranger));

    CatalogConfig catalog1Config = new CatalogConfig(
        "catalog1", "c1", null, true, CatalogAccessMode.READ_WRITE, List.of(),
        CatalogExposureMode.ALLOW_ALL, List.of(), Map.of(), MetastoreRuntimeProfile.HORTONWORKS_3_1_0_3_1_0_78, null,
        Map.of("hive.metastore.uris", "thrift://one"), 5000L, 10, 60000L, 10, 10, 60000L, cat1Ranger);

    ProxyConfig config = new ProxyConfig(
        new ServerConfig("test", "127.0.0.1", 9083, 1, 4),
        new SecurityConfig(SecurityMode.KERBEROS, "hive/proxy@SMOKE.LOCAL", "/tmp/k.keytab", null, null, true, Map.of()),
        ".",
        "catalog1",
        Map.of("catalog1", catalog1Config),
        new BackendConfig(Map.of()),
        new CompatibilityConfig(FrontendProfile.APACHE_3_1_3, null, null, false),
        new FederationConfig(false, ViewTextRewriteMode.DISABLED, false),
        new TransactionalDdlGuardConfig(TransactionalDdlGuardMode.DISABLED, List.of()),
        new ManagementConfig(false, "127.0.0.1", 10083),
        null,
        SyntheticReadLockStoreConfig.inMemory(),
        RateLimitConfig.disabled(),
        new LatencyRoutingConfig(
            new BackendStatePollingConfig(false, 10_000, 5_000L),
            new AdaptiveTimeoutConfig(false, 2_000L, 1_000L, 10_000L, 4.0d, 0.2d),
            new CircuitBreakerConfig(false, 1, 200L),
            new HedgedReadConfig(false, 1, 30_000L),
            DegradedRoutingPolicy.STRICT,
            new DatabaseListCacheConfig(60_000L, 100, true),
            new DatabaseMetadataCacheConfig(60_000L, 100, true)),
        IcebergPointerGuardConfig.defaults(),
        List.of(),
        ranger
    );

    CatalogBackend backend1 = newBackend(
        config,
        catalog1Config,
        new ApacheBackendAdapter(),
        newBackendRuntime(
            config,
            catalog1Config,
            newSession((proxy, method, args) -> {
              if ("get_database".equals(method.getName())) {
                Database db = new Database();
                db.setName((String) args[0]);
                return db;
              }
              if ("get_table".equals(method.getName())) {
                Table t = new Table();
                t.setDbName((String) args[0]);
                t.setTableName((String) args[1]);
                return t;
              }
              if ("get_primary_keys".equals(method.getName())) {
                return new PrimaryKeysResponse(List.of());
              }
              if ("get_foreign_keys".equals(method.getName())) {
                return new ForeignKeysResponse(List.of());
              }
              if ("get_partitions_by_expr".equals(method.getName())) {
                return new PartitionsByExprResult(List.of(), false);
              }
              if ("get_partition_values".equals(method.getName())) {
                return new PartitionValuesResponse(List.of());
              }
              if ("get_valid_write_ids".equals(method.getName())) {
                return new GetValidWriteIdsResponse(List.of());
              }
              if ("get_materialization_invalidation_info".equals(method.getName())) {
                return new Materialization();
              }
              if ("isPartitionMarkedForEvent".equals(method.getName())) {
                return Boolean.FALSE;
              }
              throw new UnsupportedOperationException(method.getName());
            })));

    LinkedHashMap<String, CatalogBackend> backends = new LinkedHashMap<>();
    backends.put("catalog1", backend1);
    ProxyObservability observability = new ProxyObservability(config);
    CatalogRouter router = new CatalogRouter(config, backends);

    ServicePolicies servicePolicies = buildServicePolicies("c1_hive_svc");
    MetadataAuthorizer customAuthorizer = new RangerMetadataAuthorizer(ranger, config.catalogs()) {
      @Override
      protected RangerBasePlugin createPlugin(String catalogName, CatalogRangerConfig config) {
        RangerBasePlugin plugin = super.createPlugin(catalogName, config);
        plugin.setPolicies(servicePolicies);
        return plugin;
      }
    };

    FederationLayer federationLayer = new FederationLayer(config, router);
    DatabaseListCache listCache = new DatabaseListCache(config.latencyRouting().databaseListCache());
    DatabaseMetadataCache metaCache = new DatabaseMetadataCache(config.latencyRouting().databaseMetadataCache(), listCache);
    RequestRateLimiter rateLimiter = new RequestRateLimiter(config, observability.metrics());
    AdmissionGate admissionGate = new AdmissionGate(new BackendRoutingController(config, router, observability), rateLimiter);
    BackendCallDispatcher dispatcher = new BackendCallDispatcher(
        new io.github.mmalykhin.hmsproxy.compatibility.CompatibilityLayer(config, null),
        admissionGate,
        observability,
        new FanoutExecutor(new BackendRoutingController(config, router, observability), router, admissionGate));

    RoutingHandler routingHandler = new RoutingHandler(
        config,
        router,
        federationLayer,
        new io.github.mmalykhin.hmsproxy.compatibility.CompatibilityLayer(config, null),
        observability,
        dispatcher,
        new ImpersonationResolver(config),
        listCache,
        metaCache,
        null,
        customAuthorizer);

    String prevAuthUser = ClientRequestContext.authenticatedUser().orElse(null);
    String prevRemoteUser = ClientRequestContext.remoteUser().orElse(null);
    try {
      Method getDbMethod = ThriftHiveMetastore.Iface.class.getMethod("get_database", String.class);

      // 1. Missing authenticated user under Kerberos fails closed.
      ClientRequestContext.setAuthenticatedUser(null);
      ClientRequestContext.setRemoteUser(null);
      Assert.assertThrows(MetaException.class, () -> routingHandler.invoke(null, getDbMethod, new Object[]{"sales"}));

      // 2. Same-realm service principal bypasses Ranger.
      ClientRequestContext.setAuthenticatedUser("hive/hs2@SMOKE.LOCAL");
      Database mvDb = (Database) routingHandler.invoke(null, getDbMethod, new Object[]{"sales"});
      Assert.assertEquals("sales", mvDb.getName());

      // 3. Cross-realm service principal does NOT bypass Ranger and is denied.
      ClientRequestContext.setAuthenticatedUser("hive/evil@OTHER.REALM");
      Assert.assertThrows(MetaException.class, () -> routingHandler.invoke(null, getDbMethod, new Object[]{"sales"}));

      // 4. Bob (allowed only finance.reports) cannot bypass Ranger via alternative read RPCs (C3).
      ClientRequestContext.setAuthenticatedUser("bob@SMOKE.LOCAL");
      Assert.assertThrows(MetaException.class, () -> routingHandler.invoke(
          null,
          io.github.mmalykhin.hmsproxy.frontend.HortonworksFrontendExtension.class
              .getMethod("get_table_statistics_req", Object.class),
          new Object[]{new TableStatsRequest("sales", "orders", List.of("id"))}));

      Assert.assertThrows(MetaException.class, () -> routingHandler.invoke(
          null,
          io.github.mmalykhin.hmsproxy.frontend.HortonworksFrontendExtension.class
              .getMethod("get_partitions_statistics_req", Object.class),
          new Object[]{new PartitionsStatsRequest("sales", "orders", List.of("id"), List.of())}));

      Assert.assertThrows(MetaException.class, () -> routingHandler.invoke(
          null,
          ThriftHiveMetastore.Iface.class.getMethod("get_primary_keys", PrimaryKeysRequest.class),
          new Object[]{new PrimaryKeysRequest("sales", "orders")}));

      ForeignKeysRequest fkCrossDb = new ForeignKeysRequest("sales", "orders", "finance", "reports");
      Assert.assertThrows(MetaException.class, () -> routingHandler.invoke(
          null,
          ThriftHiveMetastore.Iface.class.getMethod("get_foreign_keys", ForeignKeysRequest.class),
          new Object[]{fkCrossDb}));

      Assert.assertThrows(MetaException.class, () -> routingHandler.invoke(
          null,
          io.github.mmalykhin.hmsproxy.frontend.HortonworksFrontendExtension.class
              .getMethod("get_all_table_constraints", Object.class),
          new Object[]{new PrimaryKeysRequest("sales", "orders")}));

      org.apache.hadoop.hive.metastore.api.LockRequest dummyWriteIdReq = new org.apache.hadoop.hive.metastore.api.LockRequest();
      Object maxWriteIdReq = new TableStatsRequest("sales", "orders", List.of());
      Assert.assertThrows(MetaException.class, () -> routingHandler.invoke(
          null,
          io.github.mmalykhin.hmsproxy.frontend.HortonworksFrontendExtension.class
              .getMethod("get_max_allocated_table_write_id", Object.class),
          new Object[]{maxWriteIdReq}));

      Assert.assertThrows(MetaException.class, () -> routingHandler.invoke(
          null,
          ThriftHiveMetastore.Iface.class.getMethod(
              "isPartitionMarkedForEvent", String.class, String.class, Map.class, PartitionEventType.class),
          new Object[]{"sales", "orders", Map.of("p", "1"), PartitionEventType.LOAD_DONE}));

      Assert.assertThrows(MetaException.class, () -> routingHandler.invoke(
          null,
          ThriftHiveMetastore.Iface.class.getMethod("get_valid_write_ids", GetValidWriteIdsRequest.class),
          new Object[]{new GetValidWriteIdsRequest(List.of("finance.reports", "sales.orders"), "1:1::")}));

      // Alice (allowed sales.orders & sales.customers, forbidden sales.secret_reports):
      ClientRequestContext.setAuthenticatedUser("alice@SMOKE.LOCAL");

      PartitionsByExprRequest exprReq = new PartitionsByExprRequest("sales", "secret_reports", java.nio.ByteBuffer.allocate(0));
      Assert.assertThrows(MetaException.class, () -> routingHandler.invoke(
          null,
          ThriftHiveMetastore.Iface.class.getMethod("get_partitions_by_expr", PartitionsByExprRequest.class),
          new Object[]{exprReq}));

      PartitionValuesRequest pvalReq = new PartitionValuesRequest("sales", "secret_reports", List.of());
      Assert.assertThrows(MetaException.class, () -> routingHandler.invoke(
          null,
          ThriftHiveMetastore.Iface.class.getMethod("get_partition_values", PartitionValuesRequest.class),
          new Object[]{pvalReq}));

      PartitionsStatsRequest aggrReq = new PartitionsStatsRequest("sales", "secret_reports", List.of("id"), List.of());
      Assert.assertThrows(MetaException.class, () -> routingHandler.invoke(
          null,
          ThriftHiveMetastore.Iface.class.getMethod("get_aggr_stats_for", PartitionsStatsRequest.class),
          new Object[]{aggrReq}));

      CreationMetadata cmForbiddenUsed = new CreationMetadata();
      cmForbiddenUsed.setDbName("sales");
      cmForbiddenUsed.setTblName("orders");
      cmForbiddenUsed.setTablesUsed(java.util.Set.of("sales.secret_reports"));
      Assert.assertThrows(MetaException.class, () -> routingHandler.invoke(
          null,
          ThriftHiveMetastore.Iface.class.getMethod(
              "get_materialization_invalidation_info", CreationMetadata.class, String.class),
          new Object[]{cmForbiddenUsed, "1:1::"}));

      // Positive check for authorized target on Alice
      PartitionValuesRequest allowedPval = new PartitionValuesRequest("sales", "orders", List.of());
      PartitionValuesResponse allowedResp = (PartitionValuesResponse) routingHandler.invoke(
          null,
          ThriftHiveMetastore.Iface.class.getMethod("get_partition_values", PartitionValuesRequest.class),
          new Object[]{allowedPval});
      Assert.assertNotNull(allowedResp);
    } finally {
      ClientRequestContext.restoreAuthenticatedUser(prevAuthUser);
      ClientRequestContext.restoreRemoteUser(prevRemoteUser);
      customAuthorizer.close();
    }
  }

  @Test
  public void testGetAllMaterializedViewObjectsForRewritingFilteredByRanger() throws Throwable {
    org.junit.Assume.assumeTrue(java.nio.file.Files.isReadable(HDP_6150_JAR));

    CatalogRangerConfig cat1Ranger = new CatalogRangerConfig(
        true, null, "c1_hive_svc", "hive", "hms-proxy", null, 30000L, 5000, 5000, null, null, null, false, false, false);
    RangerConfig ranger = new RangerConfig(
        true, cat1Ranger, Map.of("catalog1", cat1Ranger));

    CatalogConfig catalog1Config = new CatalogConfig(
        "catalog1", "c1", null, true, CatalogAccessMode.READ_WRITE, List.of(),
        CatalogExposureMode.ALLOW_ALL, List.of(), Map.of(),
        MetastoreRuntimeProfile.HORTONWORKS_3_1_0_3_1_5_6150_1, HDP_6150_JAR.toString(),
        Map.of("hive.metastore.uris", "thrift://one"), 5000L, 10, 60000L, 10, 10, 60000L, cat1Ranger);

    ProxyConfig config = ProxyConfig.builder()
        .server(new ServerConfig("test", "127.0.0.1", 9083, 1, 4))
        .security(new SecurityConfig(
            SecurityMode.KERBEROS, "hive/proxy@SMOKE.LOCAL", "/tmp/k.keytab", null, null, true, Map.of()))
        .catalogDbSeparator("__")
        .defaultCatalog("catalog1")
        .catalogs(Map.of("catalog1", catalog1Config))
        .compatibility(new CompatibilityConfig(
            FrontendProfile.HORTONWORKS_3_1_0_3_1_5_6150_1, HDP_6150_JAR.toString(), HDP_6150_JAR.toString(), false))
        .syntheticReadLockStore(SyntheticReadLockStoreConfig.inMemory())
        .ranger(ranger)
        .build();

    CatalogBackend hdpBackend = newIsolatedHortonworksBackend(
        config,
        catalog1Config,
        HDP_6150_JAR,
        MetastoreRuntimeProfile.HORTONWORKS_3_1_0_3_1_5_6150_1,
        (proxy, method, args) -> {
          if ("get_all_materialized_view_objects_for_rewriting".equals(method.getName())) {
            ClassLoader cl = proxy.getClass().getClassLoader();
            Class<?> tblClass = Class.forName("org.apache.hadoop.hive.metastore.api.Table", true, cl);
            Object allowedMv = tblClass.getConstructor().newInstance();
            tblClass.getMethod("setDbName", String.class).invoke(allowedMv, "finance");
            tblClass.getMethod("setTableName", String.class).invoke(allowedMv, "reports");
            Object forbiddenMv = tblClass.getConstructor().newInstance();
            tblClass.getMethod("setDbName", String.class).invoke(forbiddenMv, "sales");
            tblClass.getMethod("setTableName", String.class).invoke(forbiddenMv, "secret_reports");
            return List.of(allowedMv, forbiddenMv);
          }
          if ("getVersion".equals(method.getName())) {
            return "3.1.0.3.1.5.6150-1";
          }
          throw new UnsupportedOperationException(method.getName());
        });

    LinkedHashMap<String, CatalogBackend> backends = new LinkedHashMap<>();
    backends.put("catalog1", hdpBackend);
    ProxyObservability observability = new ProxyObservability(config);
    CatalogRouter router = new CatalogRouter(config, backends);

    ServicePolicies servicePolicies = buildServicePolicies("c1_hive_svc");
    MetadataAuthorizer customAuthorizer = new RangerMetadataAuthorizer(ranger, config.catalogs()) {
      @Override
      protected RangerBasePlugin createPlugin(String catalogName, CatalogRangerConfig cfg) {
        RangerBasePlugin plugin = super.createPlugin(catalogName, cfg);
        plugin.setPolicies(servicePolicies);
        return plugin;
      }
    };

    FederationLayer federationLayer = new FederationLayer(config, router);
    DatabaseListCache listCache = new DatabaseListCache(config.latencyRouting().databaseListCache());
    DatabaseMetadataCache metaCache = new DatabaseMetadataCache(config.latencyRouting().databaseMetadataCache(), listCache);
    RequestRateLimiter rateLimiter = new RequestRateLimiter(config, observability.metrics());
    AdmissionGate admissionGate = new AdmissionGate(new BackendRoutingController(config, router, observability), rateLimiter);
    BackendCallDispatcher dispatcher = new BackendCallDispatcher(
        new io.github.mmalykhin.hmsproxy.compatibility.CompatibilityLayer(config, null),
        admissionGate,
        observability,
        new FanoutExecutor(new BackendRoutingController(config, router, observability), router, admissionGate));

    RoutingHandler routingHandler = new RoutingHandler(
        config,
        router,
        federationLayer,
        new io.github.mmalykhin.hmsproxy.compatibility.CompatibilityLayer(config, null),
        observability,
        dispatcher,
        new ImpersonationResolver(config),
        listCache,
        metaCache,
        null,
        customAuthorizer);

    String prevAuthUser = ClientRequestContext.authenticatedUser().orElse(null);
    String prevRemoteUser = ClientRequestContext.remoteUser().orElse(null);
    try {
      ClientRequestContext.setAuthenticatedUser("bob@SMOKE.LOCAL");
      @SuppressWarnings("unchecked")
      List<Object> mvs = (List<Object>) routingHandler.invoke(
          null,
          io.github.mmalykhin.hmsproxy.frontend.HortonworksFrontendExtension.class
              .getMethod("getAllMaterializedViewObjectsForRewriting"),
          new Object[0]);
      Assert.assertEquals(1, mvs.size());
      Object mv = mvs.get(0);
      Assert.assertEquals("reports", mv.getClass().getMethod("getTableName").invoke(mv));
    } finally {
      ClientRequestContext.restoreAuthenticatedUser(prevAuthUser);
      ClientRequestContext.restoreRemoteUser(prevRemoteUser);
      customAuthorizer.close();
    }
  }

  private static Object invokeAs(
      org.apache.hadoop.security.UserGroupInformation ugi,
      RoutingHandler routingHandler,
      Method method,
      Object... args
  ) throws Throwable {
    try {
      return ugi.doAs((java.security.PrivilegedExceptionAction<Object>) () -> {
        try {
          return routingHandler.invoke(null, method, args);
        } catch (Throwable t) {
          if (t instanceof Exception e) {
            throw e;
          }
          throw new RuntimeException(t);
        }
      });
    } catch (java.lang.reflect.UndeclaredThrowableException ute) {
      throw ute.getUndeclaredThrowable();
    }
  }

  private ServicePolicies buildServicePolicies(String serviceName) {
    ServicePolicies sp = new ServicePolicies();
    sp.setServiceName(serviceName);
    sp.setServiceId(1L);

    RangerServiceDef sd = new RangerServiceDef();
    sd.setName("hive");
    sd.setId(1L);

    RangerServiceDef.RangerResourceDef dbRes = new RangerServiceDef.RangerResourceDef();
    dbRes.setItemId(1L);
    dbRes.setName("database");
    dbRes.setLevel(10);

    RangerServiceDef.RangerResourceDef tblRes = new RangerServiceDef.RangerResourceDef();
    tblRes.setItemId(2L);
    tblRes.setName("table");
    tblRes.setLevel(20);
    tblRes.setParent("database");

    sd.setResources(List.of(dbRes, tblRes));

    RangerServiceDef.RangerAccessTypeDef selectAcc = new RangerServiceDef.RangerAccessTypeDef(1L, "select", "select", null, null);
    RangerServiceDef.RangerAccessTypeDef readAcc = new RangerServiceDef.RangerAccessTypeDef(2L, "read", "read", null, null);
    RangerServiceDef.RangerAccessTypeDef useAcc = new RangerServiceDef.RangerAccessTypeDef(3L, "use", "use", null, null);

    sd.setAccessTypes(List.of(selectAcc, readAcc, useAcc));
    sp.setServiceDef(sd);

    // Policy 1: alice -> database: sales, table: orders, customers
    RangerPolicy p1 = new RangerPolicy();
    p1.setId(1L);
    p1.setService(serviceName);
    p1.setName("sales_policy");
    p1.setResources(Map.of(
        "database", new RangerPolicy.RangerPolicyResource("sales"),
        "table", new RangerPolicy.RangerPolicyResource(List.of("orders", "customers"), false, false)
    ));
    RangerPolicy.RangerPolicyItem item1 = new RangerPolicy.RangerPolicyItem();
    item1.setUsers(List.of("alice"));
    item1.setGroups(List.of("sales"));
    item1.setAccesses(List.of(new RangerPolicy.RangerPolicyItemAccess("select", true)));
    p1.setPolicyItems(List.of(item1));

    // Policy 2: bob -> database: finance, table: *
    RangerPolicy p2 = new RangerPolicy();
    p2.setId(2L);
    p2.setService(serviceName);
    p2.setName("finance_policy");
    p2.setResources(Map.of(
        "database", new RangerPolicy.RangerPolicyResource("finance"),
        "table", new RangerPolicy.RangerPolicyResource("*")
    ));
    RangerPolicy.RangerPolicyItem item2 = new RangerPolicy.RangerPolicyItem();
    item2.setUsers(List.of("bob"));
    item2.setGroups(List.of("finance"));
    item2.setAccesses(List.of(new RangerPolicy.RangerPolicyItemAccess("select", true)));
    p2.setPolicyItems(List.of(item2));

    sp.setPolicies(List.of(p1, p2));
    return sp;
  }

  @Test
  public void testFormatGroupsPreviewTruncatesLongLists() {
    Assert.assertEquals("[]", RoutingSupport.formatGroupsPreview(null));
    Assert.assertEquals("[]", RoutingSupport.formatGroupsPreview(List.of()));
    Assert.assertEquals("[sales, finance]", RoutingSupport.formatGroupsPreview(List.of("sales", "finance")));

    List<String> manyGroups = new java.util.ArrayList<>();
    for (int i = 1; i <= 25; i++) {
      manyGroups.add("g" + i);
    }
    String preview = RoutingSupport.formatGroupsPreview(manyGroups);
    Assert.assertTrue(preview.startsWith("[g1, g2,"));
    Assert.assertTrue(preview.contains("g20]"));
    Assert.assertFalse(preview.contains("g21"));
    Assert.assertTrue(preview.endsWith("(+5 more)"));
  }
}
