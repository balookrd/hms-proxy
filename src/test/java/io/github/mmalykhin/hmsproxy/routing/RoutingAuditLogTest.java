package io.github.mmalykhin.hmsproxy.routing;

import io.github.mmalykhin.hmsproxy.backend.ApacheBackendAdapter;
import io.github.mmalykhin.hmsproxy.backend.CatalogBackend;
import io.github.mmalykhin.hmsproxy.config.ProxyConfig;
import io.github.mmalykhin.hmsproxy.config.catalog.CatalogAccessMode;
import io.github.mmalykhin.hmsproxy.config.catalog.CatalogConfig;
import io.github.mmalykhin.hmsproxy.config.catalog.CatalogExposureMode;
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
import io.github.mmalykhin.hmsproxy.security.ImpersonationContext;
import io.github.mmalykhin.hmsproxy.security.ranger.AuthorizationDecision;
import io.github.mmalykhin.hmsproxy.security.ranger.MetadataAuthorizer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.hadoop.hive.metastore.api.GetTableRequest;
import org.apache.hadoop.hive.metastore.api.GetTableResult;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore;
import org.apache.log4j.AppenderSkeleton;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import org.apache.log4j.spi.LoggingEvent;
import org.junit.Assert;
import org.junit.Test;

import static io.github.mmalykhin.hmsproxy.routing.RoutingMetaStoreProxyTestSupport.newBackend;
import static io.github.mmalykhin.hmsproxy.routing.RoutingMetaStoreProxyTestSupport.newBackendRuntime;
import static io.github.mmalykhin.hmsproxy.routing.RoutingMetaStoreProxyTestSupport.newSession;

public class RoutingAuditLogTest {

  private static final class CapturingAppender extends AppenderSkeleton {
    final List<String> messages = new CopyOnWriteArrayList<>();

    @Override
    protected void append(LoggingEvent event) {
      messages.add(String.valueOf(event.getRenderedMessage()));
    }

    @Override
    public void close() {
    }

    @Override
    public boolean requiresLayout() {
      return false;
    }

    String lastMessage() {
      Assert.assertFalse("Expected at least one captured log message", messages.isEmpty());
      return messages.get(messages.size() - 1);
    }
  }

  @Test
  public void auditLogIncludesPolicyIdAccessResultObjectAndErrorDetails() throws Throwable {
    CatalogRangerConfig rangerCfg = new CatalogRangerConfig(
        true, null, "hdp_hive", "hive", "hms-proxy", null, 30000L, 5000, 5000,
        null, null, null, false, false);
    RangerConfig ranger = new RangerConfig(true, rangerCfg, Map.of("hdp", rangerCfg));
    CatalogConfig hdpConfig = new CatalogConfig(
        "hdp", "hdp", null, true, CatalogAccessMode.READ_WRITE, List.of(),
        CatalogExposureMode.ALLOW_ALL, List.of(), Map.of(), MetastoreRuntimeProfile.APACHE_3_1_3, null,
        Map.of("hive.metastore.uris", "thrift://one"), 5000L, 10, 60000L, 10, 10, 60000L, rangerCfg);

    ProxyConfig config = new ProxyConfig(
        new ServerConfig("test", "127.0.0.1", 9083, 1, 4),
        new SecurityConfig(SecurityMode.NONE, "hive/hms-proxy.example.com@EXAMPLE.COM", null, null, null, true, Map.of()),
        ".",
        "hdp",
        Map.of("hdp", hdpConfig),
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

    CatalogBackend backend = newBackend(
        config,
        hdpConfig,
        new ApacheBackendAdapter(),
        newBackendRuntime(
            config,
            hdpConfig,
            newSession((proxy, method, args) -> {
              if ("get_table_req".equals(method.getName())) {
                GetTableRequest req = (GetTableRequest) args[0];
                if ("missing_tbl".equals(req.getTblName())) {
                  throw new NoSuchObjectException("hdp.hr_dm.missing_tbl table not found");
                }
                Table table = new Table();
                table.setDbName(req.getDbName());
                table.setTableName(req.getTblName());
                return new GetTableResult(table);
              }
              return null;
            })));

    MetadataAuthorizer stubAuthorizer = new MetadataAuthorizer() {
      @Override
      public boolean isDatabaseAllowed(String catalogName, String backendDbName, ImpersonationContext impersonation) {
        return checkDatabaseAccess(catalogName, backendDbName, impersonation).allowed();
      }

      @Override
      public AuthorizationDecision checkDatabaseAccess(
          String catalogName, String backendDbName, ImpersonationContext impersonation) {
        return AuthorizationDecision.allow(10L);
      }

      @Override
      public List<String> filterDatabases(
          String catalogName, List<String> backendDbNames, ImpersonationContext impersonation) {
        return new ArrayList<>(backendDbNames);
      }

      @Override
      public boolean isTableAllowed(
          String catalogName, String backendDbName, String tableName, ImpersonationContext impersonation) {
        return checkTableAccess(catalogName, backendDbName, tableName, impersonation).allowed();
      }

      @Override
      public AuthorizationDecision checkTableAccess(
          String catalogName, String backendDbName, String tableName, ImpersonationContext impersonation) {
        if ("allowed_tbl".equals(tableName) || "missing_tbl".equals(tableName)) {
          return AuthorizationDecision.allow(42L);
        }
        if ("explicit_deny_tbl".equals(tableName)) {
          return AuthorizationDecision.deny(99L);
        }
        return AuthorizationDecision.deny();
      }

      @Override
      public List<String> filterTables(
          String catalogName, String backendDbName, List<String> tableNames, ImpersonationContext impersonation) {
        return new ArrayList<>(tableNames);
      }

      @Override
      public void close() {
      }
    };

    CatalogRouter router = new CatalogRouter(config, Map.of("hdp", backend));
    FederationLayer federation = new FederationLayer(config, router);
    ProxyObservability observability = new ProxyObservability(config);
    DatabaseListCache listCache = new DatabaseListCache(config.latencyRouting().databaseListCache());
    DatabaseMetadataCache metaCache = new DatabaseMetadataCache(config.latencyRouting().databaseMetadataCache(), listCache);
    BackendRoutingController routingController = new BackendRoutingController(config, router, observability);
    RequestRateLimiter rateLimiter = new RequestRateLimiter(config, observability.metrics());
    AdmissionGate admissionGate = new AdmissionGate(routingController, rateLimiter);
    BackendCallDispatcher dispatcher = new BackendCallDispatcher(
        new io.github.mmalykhin.hmsproxy.compatibility.CompatibilityLayer(config, null),
        admissionGate,
        observability,
        new FanoutExecutor(routingController, router, admissionGate));
    RoutingHandler routingHandler = new RoutingHandler(
        config,
        router,
        federation,
        new io.github.mmalykhin.hmsproxy.compatibility.CompatibilityLayer(config, null),
        observability,
        dispatcher,
        new ImpersonationResolver(config),
        listCache,
        metaCache,
        null,
        stubAuthorizer);
    RoutingMetaStoreProxy proxyHandler = new RoutingMetaStoreProxy(
        observability,
        new SyntheticReadLockManager(config, observability.metrics()),
        routingController,
        null,
        routingHandler,
        null,
        routingHandler);
    ThriftHiveMetastore.Iface proxy = RoutingMetaStoreProxy.newProxy(ThriftHiveMetastore.Iface.class, proxyHandler);

    Logger auditLogger = Logger.getLogger("io.github.mmalykhin.hmsproxy.audit");
    Logger supportLogger = Logger.getLogger(RoutingSupport.class);
    Level prevAuditLevel = auditLogger.getLevel();
    Level prevSupportLevel = supportLogger.getLevel();
    CapturingAppender auditAppender = new CapturingAppender();
    CapturingAppender supportAppender = new CapturingAppender();
    auditLogger.setLevel(Level.INFO);
    supportLogger.setLevel(Level.WARN);
    auditLogger.addAppender(auditAppender);
    supportLogger.addAppender(supportAppender);

    try {
      // 1. Allowed + ok
      withClientContext("alice@EXAMPLE.COM", "KERBEROS", "10.31.160.155", () ->
          proxy.get_table_req(new GetTableRequest("hr_dm", "allowed_tbl")));
      String okAudit = auditAppender.lastMessage();
      Assert.assertTrue("okAudit=" + okAudit, okAudit.contains("\"database\":\"hr_dm\""));
      Assert.assertTrue("okAudit=" + okAudit, okAudit.contains("\"table\":\"allowed_tbl\""));
      Assert.assertTrue("okAudit=" + okAudit, okAudit.contains("\"status\":\"ok\""));
      Assert.assertTrue("okAudit=" + okAudit, okAudit.contains("\"accessResult\":\"allowed\""));
      Assert.assertTrue("okAudit=" + okAudit, okAudit.contains("\"rangerPolicyId\":42"));
      Assert.assertFalse("okAudit=" + okAudit, okAudit.contains("\"error\":"));

      // 2. Allowed by policy 42 + backend NoSuchObjectException -> status=error, accessResult=allowed, rangerPolicyId=42
      withClientContext("alice@EXAMPLE.COM", "KERBEROS", "10.31.160.155", () -> {
        try {
          proxy.get_table_req(new GetTableRequest("hr_dm", "missing_tbl"));
          Assert.fail("Expected NoSuchObjectException");
        } catch (NoSuchObjectException expected) {
          // expected
        }
      });
      String allowedErrAudit = auditAppender.lastMessage();
      Assert.assertTrue("allowedErrAudit=" + allowedErrAudit, allowedErrAudit.contains("\"database\":\"hr_dm\""));
      Assert.assertTrue("allowedErrAudit=" + allowedErrAudit, allowedErrAudit.contains("\"table\":\"missing_tbl\""));
      Assert.assertTrue("allowedErrAudit=" + allowedErrAudit, allowedErrAudit.contains("\"status\":\"error\""));
      Assert.assertTrue("allowedErrAudit=" + allowedErrAudit, allowedErrAudit.contains("\"accessResult\":\"allowed\""));
      Assert.assertTrue("allowedErrAudit=" + allowedErrAudit, allowedErrAudit.contains("\"rangerPolicyId\":42"));
      Assert.assertTrue("allowedErrAudit=" + allowedErrAudit,
          allowedErrAudit.contains("\"error\":\"NoSuchObjectException: hdp.hr_dm.missing_tbl table not found\""));

      // 3. Default deny (db allowed by policy 10, table denied with no policy -> must clear rangerPolicyId to null!)
      supportAppender.messages.clear();
      withClientContext("tech_hrmass_bgd_ms@EXAMPLE.COM", "KERBEROS", "10.31.160.155", () -> {
        try {
          proxy.get_table_req(new GetTableRequest("hr_dm", "default_deny_tbl"));
          Assert.fail("Expected MetaException access denied");
        } catch (MetaException expected) {
          // expected
        }
      });
      String defaultDenyAudit = auditAppender.lastMessage();
      Assert.assertTrue("defaultDenyAudit=" + defaultDenyAudit, defaultDenyAudit.contains("\"database\":\"hr_dm\""));
      Assert.assertTrue("defaultDenyAudit=" + defaultDenyAudit, defaultDenyAudit.contains("\"table\":\"default_deny_tbl\""));
      Assert.assertTrue("defaultDenyAudit=" + defaultDenyAudit, defaultDenyAudit.contains("\"status\":\"error\""));
      Assert.assertTrue("defaultDenyAudit=" + defaultDenyAudit, defaultDenyAudit.contains("\"accessResult\":\"denied\""));
      Assert.assertTrue("defaultDenyAudit=" + defaultDenyAudit, defaultDenyAudit.contains("\"rangerPolicyId\":null"));
      Assert.assertTrue("defaultDenyAudit=" + defaultDenyAudit,
          defaultDenyAudit.contains("\"error\":\"MetaException: Access denied:"));

      String defaultDenyWarn = supportAppender.lastMessage();
      Assert.assertTrue("defaultDenyWarn=" + defaultDenyWarn, defaultDenyWarn.contains("requestId="));
      Assert.assertTrue("defaultDenyWarn=" + defaultDenyWarn, defaultDenyWarn.contains("policyId=none"));

      // 4. Explicit deny policy 99
      supportAppender.messages.clear();
      withClientContext("eve@EXAMPLE.COM", "KERBEROS", "10.31.160.155", () -> {
        try {
          proxy.get_table_req(new GetTableRequest("hr_dm", "explicit_deny_tbl"));
          Assert.fail("Expected MetaException access denied");
        } catch (MetaException expected) {
          // expected
        }
      });
      String explicitDenyAudit = auditAppender.lastMessage();
      Assert.assertTrue("explicitDenyAudit=" + explicitDenyAudit, explicitDenyAudit.contains("\"accessResult\":\"denied\""));
      Assert.assertTrue("explicitDenyAudit=" + explicitDenyAudit, explicitDenyAudit.contains("\"rangerPolicyId\":99"));
      String explicitDenyWarn = supportAppender.lastMessage();
      Assert.assertTrue("explicitDenyWarn=" + explicitDenyWarn, explicitDenyWarn.contains("requestId="));
      Assert.assertTrue("explicitDenyWarn=" + explicitDenyWarn, explicitDenyWarn.contains("policyId=99"));

      // 5. Service principal bypass
      withClientContext("hive/hms-proxy.example.com@EXAMPLE.COM", "KERBEROS", "10.31.160.155", () ->
          proxy.get_table_req(new GetTableRequest("hr_dm", "default_deny_tbl")));
      String bypassAudit = auditAppender.lastMessage();
      Assert.assertTrue("bypassAudit=" + bypassAudit, bypassAudit.contains("\"status\":\"ok\""));
      Assert.assertTrue("bypassAudit=" + bypassAudit, bypassAudit.contains("\"accessResult\":\"bypass\""));
      Assert.assertTrue("bypassAudit=" + bypassAudit, bypassAudit.contains("\"rangerPolicyId\":null"));
    } finally {
      auditLogger.removeAppender(auditAppender);
      supportLogger.removeAppender(supportAppender);
      auditLogger.setLevel(prevAuditLevel);
      supportLogger.setLevel(prevSupportLevel);
      proxyHandler.close();
    }
  }

  @Test
  public void requestObservationTruncatesLongErrorsAndHandlesDecisionTransitions() {
    RequestObservation obs = new RequestObservation("get_table_req");
    obs.recordAccessDecision(AuthorizationDecision.notEvaluatedAllow());
    Assert.assertNull(obs.accessResult());
    Assert.assertNull(obs.rangerPolicyId());

    obs.recordAccessDecision(AuthorizationDecision.allow(10L));
    Assert.assertEquals("allowed", obs.accessResult());
    Assert.assertEquals(Long.valueOf(10L), obs.rangerPolicyId());

    obs.recordAccessDecision(AuthorizationDecision.deny());
    Assert.assertEquals("denied", obs.accessResult());
    Assert.assertNull(obs.rangerPolicyId());

    obs.recordAccessBypass();
    Assert.assertEquals("bypass", obs.accessResult());
    Assert.assertNull(obs.rangerPolicyId());

    String longMsg = "x".repeat(600);
    obs.recordError(new MetaException(longMsg));
    Assert.assertNotNull(obs.error());
    Assert.assertEquals(512, obs.error().length());
    Assert.assertTrue(obs.error().startsWith("MetaException: "));
    Assert.assertTrue(obs.error().endsWith("..."));
  }

  @FunctionalInterface
  private interface ThrowingRunnable {
    void run() throws Throwable;
  }

  private static void withClientContext(
      String authenticatedUser,
      String authMechanism,
      String remoteAddress,
      ThrowingRunnable action
  ) throws Throwable {
    ClientRequestContext.Snapshot prev = ClientRequestContext.install(
        new ClientRequestContext.Snapshot(
            remoteAddress, authenticatedUser, authenticatedUser, authMechanism, null, null, Map.of()));
    try {
      action.run();
    } finally {
      ClientRequestContext.restore(prev);
    }
  }
}
