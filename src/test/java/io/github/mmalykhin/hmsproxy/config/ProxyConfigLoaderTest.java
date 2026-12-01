package io.github.mmalykhin.hmsproxy.config;

import io.github.mmalykhin.hmsproxy.config.server.MetastoreRuntimeProfile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.Assert;
import org.junit.Test;

import io.github.mmalykhin.hmsproxy.config.catalog.CatalogExposureMode;
import io.github.mmalykhin.hmsproxy.config.catalog.ExternalTableDropPurgeMode;
import io.github.mmalykhin.hmsproxy.config.catalog.ExternalTableLocationRewriteMode;
import io.github.mmalykhin.hmsproxy.config.catalog.ViewTextRewriteMode;
import io.github.mmalykhin.hmsproxy.config.ddlguard.TransactionalDdlGuardMode;
import io.github.mmalykhin.hmsproxy.config.management.ManagementConfig;
import io.github.mmalykhin.hmsproxy.config.catalog.CatalogAccessMode;
import io.github.mmalykhin.hmsproxy.config.routing.DegradedRoutingPolicy;
import io.github.mmalykhin.hmsproxy.config.server.ClientSocketConfig;
import io.github.mmalykhin.hmsproxy.config.server.FrontendProfile;
import io.github.mmalykhin.hmsproxy.config.routing.ConfigValueCacheConfig;
import io.github.mmalykhin.hmsproxy.config.syntheticlock.SyntheticReadLockStoreMode;
public class ProxyConfigLoaderTest {
  @Test
  public void loadsCatalogsAndDefaultRouting() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          server.port=9088
          catalogs=catalog1,catalog2
          routing.default-catalog=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog2.conf.hive.metastore.uris=thrift://hms2:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(9088, config.server().port());
      Assert.assertEquals(".", config.catalogDbSeparator());
      Assert.assertEquals("catalog1", config.defaultCatalog());
      Assert.assertEquals(2, config.catalogs().size());
      Assert.assertEquals("thrift://hms2:9083",
          config.catalogs().get("catalog2").hiveConf().get("hive.metastore.uris"));
      Assert.assertNull(config.catalogs().get("catalog1").runtimeProfile());
      Assert.assertFalse(config.management().enabled());
      Assert.assertEquals(10088, config.management().port());
      Assert.assertEquals(SyntheticReadLockStoreMode.IN_MEMORY, config.syntheticReadLockStore().mode());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsUnsetSyntheticReadLockStoreMode() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);
      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for unset synthetic-read-lock.store.mode");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("synthetic-read-lock.store.mode"));
        Assert.assertTrue(e.getMessage().contains("IN_MEMORY"));
        Assert.assertTrue(e.getMessage().contains("ZOOKEEPER"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void inferSyntheticReadLockZooKeeperModeFromZooKeeperSettings() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          synthetic-read-lock.store.zookeeper.connect-string=zk1:2181
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(
          SyntheticReadLockStoreMode.ZOOKEEPER,
          config.syntheticReadLockStore().mode());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsSyntheticReadLockZooKeeperConfiguration() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          synthetic-read-lock.store.mode=zookeeper
          synthetic-read-lock.store.zookeeper.connect-string=zk1:2181,zk2:2181
          synthetic-read-lock.store.zookeeper.znode=/hms-proxy-synthetic-read-locks
          synthetic-read-lock.store.zookeeper.connection-timeout-ms=21000
          synthetic-read-lock.store.zookeeper.session-timeout-ms=91000
          synthetic-read-lock.store.zookeeper.base-sleep-ms=750
          synthetic-read-lock.store.zookeeper.max-retries=5
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(SyntheticReadLockStoreMode.ZOOKEEPER, config.syntheticReadLockStore().mode());
      Assert.assertEquals(
          "zk1:2181,zk2:2181",
          config.syntheticReadLockStore().zooKeeper().connectString());
      Assert.assertEquals(
          "/hms-proxy-synthetic-read-locks",
          config.syntheticReadLockStore().zooKeeper().znode());
      Assert.assertEquals(21000, config.syntheticReadLockStore().zooKeeper().connectionTimeoutMs());
      Assert.assertEquals(91000, config.syntheticReadLockStore().zooKeeper().sessionTimeoutMs());
      Assert.assertEquals(750, config.syntheticReadLockStore().zooKeeper().baseSleepMs());
      Assert.assertEquals(5, config.syntheticReadLockStore().zooKeeper().maxRetries());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void enablesManagementListenerWhenPortIsConfigured() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          server.bind-host=127.0.0.2
          catalogs=catalog1
          management.port=19083
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertTrue(config.management().enabled());
      Assert.assertEquals("127.0.0.1", config.management().bindHost());
      Assert.assertEquals(19083, config.management().port());
      Assert.assertEquals(ManagementConfig.DEFAULT_THREADS, config.management().threads());
      Assert.assertEquals(
          ManagementConfig.DEFAULT_READINESS_CACHE_MS, config.management().readinessCacheMs());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsManagementExecutionTuning() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          management.port=19083
          management.threads=8
          management.readiness-cache-ms=0
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(8, config.management().threads());
      Assert.assertEquals(0L, config.management().readinessCacheMs());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsNonPositiveManagementThreads() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          management.port=19083
          management.threads=0
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for management.threads=0");
      } catch (IllegalArgumentException expected) {
        Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("management.threads"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsGlobalBackendHiveConfAndMergesCatalogOverrides() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1,catalog2
          routing.default-catalog=catalog1
          backend.conf.hive.metastore.uris=thrift://shared:9083
          backend.conf.hive.metastore.client.socket.timeout=45s
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog2.conf.hive.metastore.connect.retries=7
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals("thrift://shared:9083", config.backend().hiveConf().get("hive.metastore.uris"));
      Assert.assertEquals("45s", config.backend().hiveConf().get("hive.metastore.client.socket.timeout"));
      Assert.assertEquals("thrift://hms1:9083",
          config.catalogs().get("catalog1").hiveConf().get("hive.metastore.uris"));
      Assert.assertEquals("thrift://shared:9083",
          config.catalogs().get("catalog2").hiveConf().get("hive.metastore.uris"));
      Assert.assertEquals("45s",
          config.catalogs().get("catalog2").hiveConf().get("hive.metastore.client.socket.timeout"));
      Assert.assertEquals("7",
          config.catalogs().get("catalog2").hiveConf().get("hive.metastore.connect.retries"));
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsExternalTableDropPurgeConfiguration() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          federation.external-table-drop-purge.mode=BEST_EFFORT
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(
          ExternalTableDropPurgeMode.BEST_EFFORT,
          config.federation().externalTableDropPurgeMode());
      Assert.assertTrue(config.federation().externalTableDropPurgeEnabled());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsTransactionalDdlGuardConfiguration() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          guard.transactional-ddl.mode=REJECT_TRANSACTIONAL
          guard.transactional-ddl.client-addresses=10.10.0.0/16,192.168.1.20
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertTrue(config.transactionalDdlGuard().enabled());
      Assert.assertEquals(TransactionalDdlGuardMode.REJECT_TRANSACTIONAL, config.transactionalDdlGuard().mode());
      Assert.assertEquals(List.of("10.10.0.0/16", "192.168.1.20"),
          config.transactionalDdlGuard().clientAddressRules());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void allowsTransactionalDdlGuardWithoutClientAddresses() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          guard.transactional-ddl.mode=REJECT_TRANSACTIONAL
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertTrue(config.transactionalDdlGuard().enabled());
      Assert.assertEquals(TransactionalDdlGuardMode.REJECT_TRANSACTIONAL, config.transactionalDdlGuard().mode());
      Assert.assertEquals(List.of(), config.transactionalDdlGuard().clientAddressRules());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsTransactionalDdlRewriteConfiguration() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          guard.transactional-ddl.mode=REWRITE_TRANSACTIONAL_TO_EXTERNAL
          guard.transactional-ddl.client-addresses=10.10.0.0/16
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(TransactionalDdlGuardMode.REWRITE_TRANSACTIONAL_TO_EXTERNAL, config.transactionalDdlGuard().mode());
      Assert.assertEquals(List.of("10.10.0.0/16"), config.transactionalDdlGuard().clientAddressRules());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsViewTextRewriteConfiguration() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          federation.view-text-rewrite.mode=REWRITE
          federation.view-text-rewrite.preserve-original-text=true
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(ViewTextRewriteMode.REWRITE, config.federation().viewTextRewriteMode());
      Assert.assertTrue(config.federation().preserveOriginalViewText());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void viewTextRewriteEnabledAndRewritesOriginalTextByDefault() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(ViewTextRewriteMode.REWRITE, config.federation().viewTextRewriteMode());
      Assert.assertFalse(config.federation().preserveOriginalViewText());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsExternalTableLocationRewriteConfiguration() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          federation.external-table-location-rewrite.mode=REWRITE_IF_SOURCE_DEFAULT_FS
          federation.external-table-location-rewrite.source-default-fs=hdfs://ns-frontend
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(
          ExternalTableLocationRewriteMode.REWRITE_IF_SOURCE_DEFAULT_FS,
          config.federation().externalTableLocationRewriteMode());
      Assert.assertEquals(
          "hdfs://ns-frontend",
          config.federation().externalTableLocationRewriteSourceDefaultFs());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsExternalTableLocationRewriteSourceDefaultFsFromDefaultCatalog() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1,catalog2
          routing.default-catalog=catalog2
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog2.conf.hive.metastore.uris=thrift://hms2:9083
          catalog.catalog2.conf.fs.defaultFS=hdfs://ns-default
          federation.external-table-location-rewrite.mode=REWRITE_IF_SOURCE_DEFAULT_FS
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(
          ExternalTableLocationRewriteMode.REWRITE_IF_SOURCE_DEFAULT_FS,
          config.federation().externalTableLocationRewriteMode());
      Assert.assertEquals(
          "hdfs://ns-default",
          config.federation().externalTableLocationRewriteSourceDefaultFs());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsCatalogExposureConfiguration() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog1.expose-mode=deny_by_default
          catalog.catalog1.expose-db-patterns=sales,finance_.*
          catalog.catalog1.expose-table-patterns.sales=orders_.*,events
          catalog.catalog1.expose-table-patterns.finance_.*=audit_.*
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(CatalogExposureMode.DENY_BY_DEFAULT, config.catalogs().get("catalog1").exposeMode());
      Assert.assertEquals(List.of("sales", "finance_.*"), config.catalogs().get("catalog1").exposeDbPatterns());
      Assert.assertEquals(
          List.of("orders_.*", "events"),
          config.catalogs().get("catalog1").exposeTablePatterns().get("sales"));
      Assert.assertEquals(
          List.of("audit_.*"),
          config.catalogs().get("catalog1").exposeTablePatterns().get("finance_.*"));
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsRateLimitConfiguration() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1,catalog2
          routing.default-catalog=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog2.conf.hive.metastore.uris=thrift://hms2:9083
          rate-limit.principal.requests-per-second=40
          rate-limit.principal.burst=80
          rate-limit.source.requests-per-second=25
          rate-limit.source-cidr.corp.cidrs=10.10.0.0/16,10.20.0.0/16
          rate-limit.source-cidr.corp.requests-per-second=100
          rate-limit.source-cidr.corp.burst=120
          rate-limit.method-family.metadata_read.requests-per-second=300
          rate-limit.catalog.catalog1.requests-per-second=200
          rate-limit.catalog.catalog2.requests-per-second=150
          rate-limit.catalog.catalog2.burst=300
          rate-limit.rpc-class.txn.requests-per-second=35
          rate-limit.rpc-class.lock.requests-per-second=50
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertTrue(config.rateLimit().enabled());
      Assert.assertEquals(40, config.rateLimit().principal().requestsPerSecond());
      Assert.assertEquals(80, config.rateLimit().principal().burst());
      Assert.assertEquals(25, config.rateLimit().source().requestsPerSecond());
      Assert.assertEquals(25, config.rateLimit().source().burst());
      Assert.assertEquals(
          List.of("10.10.0.0/16", "10.20.0.0/16"),
          config.rateLimit().sourceCidrs().get("corp").cidrRules());
      Assert.assertEquals(100, config.rateLimit().sourceCidrs().get("corp").policy().requestsPerSecond());
      Assert.assertEquals(300, config.rateLimit().methodFamilies().get("metadata_read").requestsPerSecond());
      Assert.assertEquals(200, config.rateLimit().catalogs().get("catalog1").requestsPerSecond());
      Assert.assertEquals(300, config.rateLimit().catalogs().get("catalog2").burst());
      Assert.assertEquals(35, config.rateLimit().rpcClasses().get("txn").requestsPerSecond());
      Assert.assertEquals(50, config.rateLimit().rpcClasses().get("lock").requestsPerSecond());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsUnknownRateLimitCatalog() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          rate-limit.catalog.catalog2.requests-per-second=50
          """);
      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for unknown rate-limit catalog");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("rate-limit.catalog"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsInvalidViewTextRewriteMode() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          federation.view-text-rewrite.mode=unexpected
          """);
      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for invalid view text rewrite mode");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("federation.view-text-rewrite.mode"));
        Assert.assertTrue(e.getMessage().contains("REWRITE"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsMissingSourceDefaultFsForExternalLocationRewrite() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          federation.external-table-location-rewrite.mode=REWRITE_IF_SOURCE_DEFAULT_FS
          """);
      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for missing source default FS");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("catalog.catalog1.conf.fs.defaultFS"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsInvalidCatalogExposureRegex() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog1.expose-db-patterns=[
          """);
      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for invalid expose-db-patterns regex");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("expose-db-patterns"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsInvalidTransactionalDdlMode() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          guard.transactional-ddl.mode=unexpected
          """);
      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for invalid transactional DDL mode");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("guard.transactional-ddl.mode"));
        Assert.assertTrue(e.getMessage().contains("REJECT_TRANSACTIONAL"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsInvalidTransactionalDdlClientAddressRule() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          guard.transactional-ddl.mode=REJECT_TRANSACTIONAL
          guard.transactional-ddl.client-addresses=10.10.0.0/99
          """);
      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for invalid client address rule");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("client address rule"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsMissingRequiredProperty() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, "server.port=9083\n");
      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for missing 'catalogs'");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("catalogs"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsInvalidPort() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          server.port=99999
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);
      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for invalid port");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("server.port"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsInvalidThreadPoolConfiguration() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          server.min-worker-threads=100
          server.max-worker-threads=10
          """);
      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for min > max threads");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("max-worker-threads"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsMissingDefaultCatalogWithMultipleCatalogs() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1,catalog2
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog2.conf.hive.metastore.uris=thrift://hms2:9083
          """);
      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for missing routing.default-catalog");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("routing.default-catalog"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsMissingMetastoreUris() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.description=My catalog
          """);
      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for missing hive.metastore.uris");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("hive.metastore.uris"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void allowsGlobalBackendMetastoreUrisWithoutPerCatalogUris() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          backend.conf.hive.metastore.uris=thrift://shared:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals("thrift://shared:9083",
          config.catalogs().get("catalog1").hiveConf().get("hive.metastore.uris"));
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void defaultsToSingleCatalogWhenNoDefaultCatalogSet() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=only
          catalog.only.conf.hive.metastore.uris=thrift://hms:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals("only", config.defaultCatalog());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void defaultsClientCredentialsToServerCredentialsForKerberizedBackends() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    Path keytab = Files.createTempFile("hms-proxy", ".keytab");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          security.mode=KERBEROS
          security.server-principal=hive/_HOST@EXAMPLE.COM
          security.keytab=%s
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog1.conf.hive.metastore.sasl.enabled=true
          """.formatted(keytab));

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals("hive/_HOST@EXAMPLE.COM", config.security().clientPrincipal());
      Assert.assertEquals(keytab.toString(), config.security().clientKeytab());
      Assert.assertEquals("hive/_HOST@EXAMPLE.COM", config.security().outboundPrincipal());
      Assert.assertEquals(keytab.toString(), config.security().outboundKeytab());
    } finally {
      Files.deleteIfExists(file);
      Files.deleteIfExists(keytab);
    }
  }

  @Test
  public void allowsDedicatedBackendKeytabWhenFrontDoorIsSimple() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    Path clientKeytab = Files.createTempFile("hms-proxy-client", ".keytab");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          security.mode=NONE
          security.client-principal=hive-metastore/_HOST@EXAMPLE.COM
          security.client-keytab=%s
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog1.conf.hive.metastore.sasl.enabled=true
          """.formatted(clientKeytab));

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals("hive-metastore/_HOST@EXAMPLE.COM", config.security().outboundPrincipal());
      Assert.assertEquals(clientKeytab.toString(), config.security().outboundKeytab());
    } finally {
      Files.deleteIfExists(file);
      Files.deleteIfExists(clientKeytab);
    }
  }

  @Test
  public void rejectsMissingClientKeytabForKerberizedBackend() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          security.mode=NONE
          security.client-principal=hive-metastore/_HOST@EXAMPLE.COM
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog1.conf.hive.metastore.sasl.enabled=true
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for missing security.client-keytab");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("security.client-keytab"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsImpersonationFlag() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    Path keytab = Files.createTempFile("hms-proxy", ".keytab");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          security.mode=KERBEROS
          security.server-principal=hive/_HOST@EXAMPLE.COM
          security.keytab=%s
          security.impersonation-enabled=true
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """.formatted(keytab));

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertTrue(config.security().impersonationEnabled());
      Assert.assertTrue(config.catalogs().get("catalog1").impersonationEnabled());
      Assert.assertTrue(config.security().frontDoorConf().isEmpty());
    } finally {
      Files.deleteIfExists(file);
      Files.deleteIfExists(keytab);
    }
  }

  @Test
  public void loadsFrontDoorHiveConfOverrides() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          security.mode=KERBEROS
          security.server-principal=hive/_HOST@EXAMPLE.COM
          security.keytab=/tmp/ignored-in-this-test.keytab
          security.front-door-conf.hive.cluster.delegation.token.store.class=org.apache.hadoop.hive.metastore.security.ZooKeeperTokenStore
          security.front-door-conf.hive.cluster.delegation.token.store.zookeeper.connectString=zk1:2181,zk2:2181
          security.front-door-conf.hive.cluster.delegation.token.store.zookeeper.znode=/hms-proxy-delegation-tokens
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for unreadable keytab");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("security.keytab"));
      }

      Path keytab = Files.createTempFile("hms-proxy", ".keytab");
      try {
        Files.writeString(file, """
            synthetic-read-lock.store.mode=IN_MEMORY
            security.mode=KERBEROS
            security.server-principal=hive/_HOST@EXAMPLE.COM
            security.keytab=%s
            security.front-door-conf.hive.cluster.delegation.token.store.class=org.apache.hadoop.hive.metastore.security.ZooKeeperTokenStore
            security.front-door-conf.hive.cluster.delegation.token.store.zookeeper.connectString=zk1:2181,zk2:2181
            security.front-door-conf.hive.cluster.delegation.token.store.zookeeper.znode=/hms-proxy-delegation-tokens
            catalogs=catalog1
            catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
            """.formatted(keytab));

        ProxyConfig config = ProxyConfigLoader.load(file);

        Assert.assertEquals(
            "org.apache.hadoop.hive.metastore.security.ZooKeeperTokenStore",
            config.security().frontDoorConf().get("hive.cluster.delegation.token.store.class"));
        Assert.assertEquals(
            "zk1:2181,zk2:2181",
            config.security().frontDoorConf().get(
                "hive.cluster.delegation.token.store.zookeeper.connectString"));
        Assert.assertEquals(
            "/hms-proxy-delegation-tokens",
            config.security().frontDoorConf().get(
                "hive.cluster.delegation.token.store.zookeeper.znode"));
      } finally {
        Files.deleteIfExists(keytab);
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void allowsImpersonationWithoutKerberosFrontDoor() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          security.mode=NONE
          security.impersonation-enabled=true
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);
      Assert.assertTrue(config.security().impersonationEnabled());
      Assert.assertTrue(config.catalogs().get("catalog1").impersonationEnabled());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void catalogLevelImpersonationOverrideCanDisableSingleBackend() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    Path keytab = Files.createTempFile("hms-proxy", ".keytab");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          security.mode=KERBEROS
          security.server-principal=hive/_HOST@EXAMPLE.COM
          security.keytab=%s
          security.impersonation-enabled=true
          catalogs=catalog1,catalog2
          routing.default-catalog=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog2.impersonation-enabled=false
          catalog.catalog2.conf.hive.metastore.uris=thrift://hms2:9083
          """.formatted(keytab));

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertTrue(config.catalogs().get("catalog1").impersonationEnabled());
      Assert.assertFalse(config.catalogs().get("catalog2").impersonationEnabled());
    } finally {
      Files.deleteIfExists(file);
      Files.deleteIfExists(keytab);
    }
  }

  @Test
  public void catalogLevelImpersonationOverrideCanEnableSingleBackend() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    Path keytab = Files.createTempFile("hms-proxy", ".keytab");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          security.mode=KERBEROS
          security.server-principal=hive/_HOST@EXAMPLE.COM
          security.keytab=%s
          security.impersonation-enabled=false
          catalogs=catalog1,catalog2
          routing.default-catalog=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog2.impersonation-enabled=true
          catalog.catalog2.conf.hive.metastore.uris=thrift://hms2:9083
          """.formatted(keytab));

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertFalse(config.catalogs().get("catalog1").impersonationEnabled());
      Assert.assertTrue(config.catalogs().get("catalog2").impersonationEnabled());
    } finally {
      Files.deleteIfExists(file);
      Files.deleteIfExists(keytab);
    }
  }

  @Test
  public void allowsCatalogLevelImpersonationWithoutKerberosFrontDoor() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          security.mode=NONE
          security.impersonation-enabled=false
          catalogs=catalog1
          catalog.catalog1.impersonation-enabled=true
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);
      Assert.assertFalse(config.security().impersonationEnabled());
      Assert.assertTrue(config.catalogs().get("catalog1").impersonationEnabled());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsCustomCatalogDbSeparator() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          routing.catalog-db-separator=__
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals("__", config.catalogDbSeparator());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsBlankCatalogDbSeparator() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          routing.catalog-db-separator=
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for blank routing.catalog-db-separator");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("routing.catalog-db-separator"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsFederationFlagForPreservingBackendCatalogName() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          federation.preserve-backend-catalog-name=true
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertTrue(config.federation().preserveBackendCatalogName());
      Assert.assertTrue(config.compatibility().preserveBackendCatalogName());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsFrontendCompatibilityProfile() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          compatibility.frontend-profile=HORTONWORKS_3_1_0_3_1_0_78
          compatibility.frontend-standalone-metastore-jar=/tmp/hdp-standalone-metastore.jar
          compatibility.backend-standalone-metastore-jar=/tmp/backend-standalone-metastore.jar
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(
          FrontendProfile.HORTONWORKS_3_1_0_3_1_0_78,
          config.compatibility().frontendProfile());
      Assert.assertEquals(
          "/tmp/hdp-standalone-metastore.jar",
          config.compatibility().frontendStandaloneMetastoreJar());
      Assert.assertEquals(
          "/tmp/backend-standalone-metastore.jar",
          config.compatibility().backendStandaloneMetastoreJar());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsNewerFrontendCompatibilityProfile() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          compatibility.frontend-profile=HORTONWORKS_3_1_0_3_1_5_6150_1
          compatibility.frontend-standalone-metastore-jar=/tmp/hdp-6150-standalone-metastore.jar
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(
          FrontendProfile.HORTONWORKS_3_1_0_3_1_5_6150_1,
          config.compatibility().frontendProfile());
      Assert.assertEquals(
          "/tmp/hdp-6150-standalone-metastore.jar",
          config.compatibility().frontendStandaloneMetastoreJar());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsPerCatalogBackendRuntimeOverrides() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=hdp,apache
          routing.default-catalog=hdp
          compatibility.backend-standalone-metastore-jar=/tmp/global-backend.jar
          catalog.hdp.runtime-profile=HORTONWORKS_3_1_0_3_1_0_78
          catalog.hdp.backend-standalone-metastore-jar=/tmp/hdp-backend.jar
          catalog.hdp.conf.hive.metastore.uris=thrift://hdp:9083
          catalog.apache.runtime-profile=APACHE_3_1_3
          catalog.apache.conf.hive.metastore.uris=thrift://apache:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(
          MetastoreRuntimeProfile.HORTONWORKS_3_1_0_3_1_0_78,
          config.catalogs().get("hdp").runtimeProfile());
      Assert.assertEquals(
          "/tmp/hdp-backend.jar",
          config.catalogs().get("hdp").backendStandaloneMetastoreJar());
      Assert.assertEquals(
          MetastoreRuntimeProfile.APACHE_3_1_3,
          config.catalogs().get("apache").runtimeProfile());
      Assert.assertNull(config.catalogs().get("apache").backendStandaloneMetastoreJar());
      Assert.assertEquals(
          "/tmp/global-backend.jar",
          config.compatibility().backendStandaloneMetastoreJar());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsPerCatalogAccessModeAndWriteDbWhitelist() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.access-mode=READ_WRITE_DB_WHITELIST
          catalog.catalog1.write-db-whitelist=sales,analytics
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(
          CatalogAccessMode.READ_WRITE_DB_WHITELIST,
          config.catalogs().get("catalog1").accessMode());
      Assert.assertEquals(List.of("sales", "analytics"), config.catalogs().get("catalog1").writeDbWhitelist());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void defaultsCatalogAccessModeToReadWrite() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(CatalogAccessMode.READ_WRITE, config.catalogs().get("catalog1").accessMode());
      Assert.assertEquals(List.of(), config.catalogs().get("catalog1").writeDbWhitelist());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsInvalidCatalogAccessMode() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.access-mode=unexpected
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for invalid catalog access mode");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("catalog.catalog1.access-mode"));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("READ_WRITE_DB_WHITELIST"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsLatencyRoutingConfiguration() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1,catalog2
          routing.default-catalog=catalog1
          routing.backend-state-polling.enabled=true
          routing.backend-state-polling.interval-ms=7500
          routing.adaptive-timeout.enabled=true
          routing.adaptive-timeout.initial-ms=4000
          routing.adaptive-timeout.min-ms=1200
          routing.adaptive-timeout.max-ms=25000
          routing.adaptive-timeout.multiplier=3.5
          routing.adaptive-timeout.alpha=0.4
          routing.adaptive-timeout.reconnect-cooldown-ms=45000
          routing.circuit-breaker.enabled=true
          routing.circuit-breaker.failure-threshold=5
          routing.circuit-breaker.open-state-ms=45000
          routing.hedged-read.enabled=true
          routing.hedged-read.max-parallelism=4
          routing.hedged-read.fanout-timeout-ms=12000
          routing.database-list-cache.ttl-ms=2000
          routing.database-list-cache.max-entries=25
          routing.degraded-routing-policy=safe_fanout_reads
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog1.latency-budget-ms=850
          catalog.catalog2.conf.hive.metastore.uris=thrift://hms2:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertTrue(config.latencyRouting().backendStatePolling().enabled());
      Assert.assertEquals(7500, config.latencyRouting().backendStatePolling().intervalMs());
      Assert.assertTrue(config.latencyRouting().adaptiveTimeout().enabled());
      Assert.assertEquals(4000L, config.latencyRouting().adaptiveTimeout().initialTimeoutMs());
      Assert.assertEquals(1200L, config.latencyRouting().adaptiveTimeout().minTimeoutMs());
      Assert.assertEquals(25000L, config.latencyRouting().adaptiveTimeout().maxTimeoutMs());
      Assert.assertEquals(3.5d, config.latencyRouting().adaptiveTimeout().multiplier(), 0.0001d);
      Assert.assertEquals(0.4d, config.latencyRouting().adaptiveTimeout().alpha(), 0.0001d);
      Assert.assertEquals(45000L, config.latencyRouting().adaptiveTimeout().reconnectCooldownMs());
      Assert.assertTrue(config.latencyRouting().circuitBreaker().enabled());
      Assert.assertEquals(5, config.latencyRouting().circuitBreaker().failureThreshold());
      Assert.assertEquals(45000L, config.latencyRouting().circuitBreaker().openStateMs());
      Assert.assertTrue(config.latencyRouting().hedgedRead().enabled());
      Assert.assertEquals(2, config.latencyRouting().hedgedRead().maxParallelism());
      Assert.assertEquals(12000L, config.latencyRouting().hedgedRead().fanoutTimeoutMs());
      Assert.assertEquals(2000L, config.latencyRouting().databaseListCache().ttlMs());
      Assert.assertEquals(25, config.latencyRouting().databaseListCache().maxEntries());
      Assert.assertEquals(
          DegradedRoutingPolicy.SAFE_FANOUT_READS,
          config.latencyRouting().degradedRoutingPolicy());
      Assert.assertEquals(850L, config.catalogs().get("catalog1").latencyBudgetMs());
      Assert.assertEquals(0L, config.catalogs().get("catalog2").latencyBudgetMs());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void databaseCacheBackgroundRefreshSettingsCanBeConfiguredGloballyAndPerCache() throws Exception {
    Path file = Files.createTempFile("hms-proxy-bg-refresh", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=c1
          catalog.c1.conf.hive.metastore.uris=thrift://hms1:9083
          routing.database-cache.background-refresh.enabled=true
          routing.database-cache.background-refresh.interval-ms=45000
          routing.database-cache.background-refresh.activity-window-ms=1800000
          routing.database-metadata-cache.background-refresh.interval-ms=30000
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      // List cache inherits global
      var listRefresh = config.latencyRouting().databaseListCache().backgroundRefresh();
      Assert.assertTrue(listRefresh.enabled());
      Assert.assertEquals(45_000L, listRefresh.intervalMs());
      Assert.assertEquals(1_800_000L, listRefresh.activityWindowMs());

      // Metadata cache overrides interval-ms
      var metaRefresh = config.latencyRouting().databaseMetadataCache().backgroundRefresh();
      Assert.assertTrue(metaRefresh.enabled());
      Assert.assertEquals(30_000L, metaRefresh.intervalMs());
      Assert.assertEquals(1_800_000L, metaRefresh.activityWindowMs());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void frontDoorSocketSettingsDefaultToBoundedLifetime() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      ClientSocketConfig clientSocket = config.server().clientSocket();
      Assert.assertEquals(600_000, clientSocket.clientTimeoutMs());
      Assert.assertTrue(clientSocket.clientTimeoutEnabled());
      Assert.assertTrue(clientSocket.tcpKeepAlive());
      Assert.assertEquals(120, clientSocket.keepAliveIdleSeconds());
      Assert.assertEquals(30, clientSocket.keepAliveIntervalSeconds());
      Assert.assertEquals(4, clientSocket.keepAliveCount());
      Assert.assertEquals(240, clientSocket.keepAliveDetectionSeconds());
      Assert.assertEquals(30, config.server().shutdownTimeoutSeconds());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void frontDoorSocketSettingsAreConfigurable() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          server.client-socket-timeout-ms=0
          server.tcp-keepalive=false
          server.tcp-keepalive-idle-seconds=60
          server.tcp-keepalive-interval-seconds=15
          server.tcp-keepalive-count=6
          server.shutdown-timeout-seconds=45
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      ClientSocketConfig clientSocket = config.server().clientSocket();
      Assert.assertEquals(0, clientSocket.clientTimeoutMs());
      Assert.assertFalse(clientSocket.clientTimeoutEnabled());
      Assert.assertFalse(clientSocket.tcpKeepAlive());
      Assert.assertEquals(60, clientSocket.keepAliveIdleSeconds());
      Assert.assertEquals(15, clientSocket.keepAliveIntervalSeconds());
      Assert.assertEquals(6, clientSocket.keepAliveCount());
      Assert.assertEquals(45, config.server().shutdownTimeoutSeconds());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsNegativeClientSocketTimeout() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          server.client-socket-timeout-ms=-1
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);
      try {
        ProxyConfigLoader.load(file);
        Assert.fail("expected IllegalArgumentException for negative client socket timeout");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(),
            e.getMessage().contains("server.client-socket-timeout-ms must be >= 0"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void acceptsBooleanFlagsInAnyCase() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          routing.hedged-read.enabled=TRUE
          federation.preserve-backend-catalog-name=False
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertTrue(config.latencyRouting().hedgedRead().enabled());
      Assert.assertFalse(config.federation().preserveBackendCatalogName());
    } finally {
      Files.deleteIfExists(file);
    }
  }
  @Test
  public void acceptsLowerCaseEnumValuesEverywhere() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=in_memory
          security.mode=none
          compatibility.frontend-profile=apache_3_1_3
          additional-frontends=extra
          additional-frontends.extra.port=9084
          additional-frontends.extra.frontend-profile=apache_3_1_3
          catalogs=catalog1
          catalog.catalog1.runtime-profile=apache_3_1_3
          catalog.catalog1.access-mode=read_only
          catalog.catalog1.expose-mode=allow_all
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(SyntheticReadLockStoreMode.IN_MEMORY, config.syntheticReadLockStore().mode());
      Assert.assertEquals(FrontendProfile.APACHE_3_1_3, config.compatibility().frontendProfile());
      Assert.assertEquals(
          FrontendProfile.APACHE_3_1_3, config.additionalFrontends().get(0).frontendProfile());
      Assert.assertEquals(
          MetastoreRuntimeProfile.APACHE_3_1_3, config.catalogs().get("catalog1").runtimeProfile());
      Assert.assertEquals(CatalogAccessMode.READ_ONLY, config.catalogs().get("catalog1").accessMode());
      Assert.assertEquals(
          CatalogExposureMode.ALLOW_ALL, config.catalogs().get("catalog1").exposeMode());
    } finally {
      Files.deleteIfExists(file);
    }
  }
  @Test
  public void globalImpersonationFlagDefaultsPerCatalogFlag() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    Path keytab = Files.createTempFile("hms-proxy", ".keytab");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          security.mode=KERBEROS
          security.server-principal=hive/_HOST@EXAMPLE.COM
          security.keytab=%s
          security.impersonation-enabled=true
          catalogs=catalog1,catalog2
          routing.default-catalog=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog2.impersonation-enabled=false
          catalog.catalog2.conf.hive.metastore.uris=thrift://hms2:9083
          """.formatted(keytab));

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertTrue(config.security().impersonationEnabled());
      Assert.assertTrue(config.catalogs().get("catalog1").impersonationEnabled());
      Assert.assertFalse(config.catalogs().get("catalog2").impersonationEnabled());
    } finally {
      Files.deleteIfExists(file);
      Files.deleteIfExists(keytab);
    }
  }
  @Test
  public void rejectsAdditionalFrontendBehindWildcardBindHost() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      // 0.0.0.0 covers 127.0.0.1, so this only failed at bind time before.
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          server.bind-host=0.0.0.0
          server.port=9083
          additional-frontends=extra
          additional-frontends.extra.bind-host=127.0.0.1
          additional-frontends.extra.port=9083
          additional-frontends.extra.frontend-profile=APACHE_3_1_3
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for a wildcard bind host collision");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("127.0.0.1:9083"));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("primary listener"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }
  @Test
  public void rejectsAdditionalFrontendOnDefaultManagementPort() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      // No management.port: the listener still occupies the default server.port + 1000.
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          server.port=9083
          management.enabled=true
          additional-frontends=extra
          additional-frontends.extra.port=10083
          additional-frontends.extra.frontend-profile=APACHE_3_1_3
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for a management port collision");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("additional-frontends.extra"));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("management listener"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }
  @Test
  public void rejectsInMemoryLockStoreWithZooKeeperProperties() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          synthetic-read-lock.store.zookeeper.connect-string=zk1:2181,zk2:2181
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for IN_MEMORY mode with ZooKeeper properties");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("IN_MEMORY"));
        Assert.assertTrue(e.getMessage(),
            e.getMessage().contains("synthetic-read-lock.store.zookeeper.connect-string"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }
  @Test
  public void rejectsManagementListenerOnPrimaryPort() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          server.port=9083
          management.port=9083
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for a management port collision");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("management listener"));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("primary listener"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }
  @Test
  public void rejectsNonBooleanFlagValue() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          security.impersonation-enabled=yes
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for a non-boolean flag value");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(),
            e.getMessage().contains("security.impersonation-enabled"));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("yes"));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("true, false"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }
  @Test
  public void rejectsNumericBooleanFlagValue() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          routing.hedged-read.enabled=1
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for routing.hedged-read.enabled=1");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("routing.hedged-read.enabled"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }
  @Test
  public void rejectsUnknownFrontendProfileWithAcceptedValues() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          compatibility.frontend-profile=apache_9_9_9
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for an unknown frontend profile");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("compatibility.frontend-profile"));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("Expected one of: APACHE_3_1_3"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }
  @Test
  public void rejectsUnknownRuntimeProfileWithAcceptedValues() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.runtime-profile=hortonworks
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for an unknown runtime profile");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(),
            e.getMessage().contains("catalog.catalog1.runtime-profile"));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("Expected one of:"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }
  @Test
  public void rejectsWhitelistAccessModeWithoutWriteDbWhitelist() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.access-mode=READ_WRITE_DB_WHITELIST
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for READ_WRITE_DB_WHITELIST without a whitelist");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(),
            e.getMessage().contains("catalog.catalog1.write-db-whitelist"));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("READ_ONLY"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }
  @Test
  public void rejectsWriteDbWhitelistWithoutWhitelistAccessMode() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.write-db-whitelist=finance
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for a whitelist without READ_WRITE_DB_WHITELIST");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(),
            e.getMessage().contains("catalog.catalog1.write-db-whitelist"));
        Assert.assertTrue(e.getMessage(),
            e.getMessage().contains("catalog.catalog1.access-mode=READ_WRITE_DB_WHITELIST"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }
  @Test
  public void loadsIcebergPointerGuardDefaultsAndOverrides() throws Exception {
    Path defaults = Files.createTempFile("hms-proxy", ".properties");
    Path overrides = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(defaults, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);
      Files.writeString(overrides, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          routing.iceberg-pointer-guard.enabled=false
          routing.iceberg-pointer-guard.table-cache-ttl-ms=0
          routing.iceberg-pointer-guard.table-cache-max-entries=250
          routing.iceberg-pointer-guard.lock-enabled=false
          routing.iceberg-pointer-guard.lock-acquire-timeout-ms=0
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig defaultConfig = ProxyConfigLoader.load(defaults);
      ProxyConfig overriddenConfig = ProxyConfigLoader.load(overrides);

      Assert.assertTrue("the guard protects Iceberg tables unless it is turned off explicitly",
          defaultConfig.icebergPointerGuard().enabled());
      Assert.assertEquals(30_000L, defaultConfig.icebergPointerGuard().tableCacheTtlMs());
      Assert.assertEquals(10_000, defaultConfig.icebergPointerGuard().tableCacheMaxEntries());
      Assert.assertTrue("a repair holds the Iceberg table lock unless it is turned off explicitly",
          defaultConfig.icebergPointerGuard().lockEnabled());
      Assert.assertEquals(10_000L, defaultConfig.icebergPointerGuard().lockAcquireTimeoutMs());
      Assert.assertFalse(overriddenConfig.icebergPointerGuard().enabled());
      Assert.assertEquals("zero disables the cache, so every alter reads",
          0L, overriddenConfig.icebergPointerGuard().tableCacheTtlMs());
      Assert.assertEquals(250, overriddenConfig.icebergPointerGuard().tableCacheMaxEntries());
      Assert.assertFalse(overriddenConfig.icebergPointerGuard().lockEnabled());
      Assert.assertEquals("zero means one lock attempt and no waiting",
          0L, overriddenConfig.icebergPointerGuard().lockAcquireTimeoutMs());
    } finally {
      Files.deleteIfExists(defaults);
      Files.deleteIfExists(overrides);
    }
  }
  @Test
  public void rejectsNegativeIcebergPointerGuardCacheTtl() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          routing.iceberg-pointer-guard.table-cache-ttl-ms=-1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for a negative table-cache-ttl-ms");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(),
            e.getMessage().contains("routing.iceberg-pointer-guard.table-cache-ttl-ms"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }
  @Test
  public void rejectsZeroIcebergPointerGuardCacheMaxEntries() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          routing.iceberg-pointer-guard.table-cache-max-entries=0
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for a zero table-cache-max-entries");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(),
            e.getMessage().contains("routing.iceberg-pointer-guard.table-cache-max-entries"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }
  @Test
  public void rejectsNonBooleanIcebergPointerGuardEnabled() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          routing.iceberg-pointer-guard.enabled=off
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for routing.iceberg-pointer-guard.enabled=off");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(),
            e.getMessage().contains("routing.iceberg-pointer-guard.enabled"));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("true, false"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }
  @Test
  public void rejectsNegativeIcebergPointerGuardLockAcquireTimeout() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          routing.iceberg-pointer-guard.lock-acquire-timeout-ms=-1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for a negative lock-acquire-timeout-ms");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(),
            e.getMessage().contains("routing.iceberg-pointer-guard.lock-acquire-timeout-ms"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }
  @Test
  public void rejectsNonBooleanIcebergPointerGuardLockEnabled() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          routing.iceberg-pointer-guard.lock-enabled=yes
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for routing.iceberg-pointer-guard.lock-enabled=yes");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(),
            e.getMessage().contains("routing.iceberg-pointer-guard.lock-enabled"));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("true, false"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void restCatalogHiveEngineDescriptorDefaultsToOn() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertTrue(config.restCatalog().hiveEngineDescriptor());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsNonBooleanRestCatalogHiveEngineDescriptor() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          rest-catalog.hive-engine-descriptor=yes
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for rest-catalog.hive-engine-descriptor=yes");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(),
            e.getMessage().contains("rest-catalog.hive-engine-descriptor"));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("true, false"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void restCatalogHiveEngineDescriptorCanBeTurnedOff() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          rest-catalog.hive-engine-descriptor=false
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertFalse(config.restCatalog().hiveEngineDescriptor());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void pointerGuardKeepsTheHiveEngineDescriptorUnlessToldOtherwise() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      Assert.assertTrue(ProxyConfigLoader.load(file).icebergPointerGuard().hiveEngineDescriptor());

      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          routing.iceberg-pointer-guard.hive-engine-descriptor=false
          """);

      Assert.assertFalse(ProxyConfigLoader.load(file).icebergPointerGuard().hiveEngineDescriptor());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsNonBooleanPointerGuardHiveEngineDescriptor() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          routing.iceberg-pointer-guard.hive-engine-descriptor=yes
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for"
            + " routing.iceberg-pointer-guard.hive-engine-descriptor=yes");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage(),
            e.getMessage().contains("routing.iceberg-pointer-guard.hive-engine-descriptor"));
        Assert.assertTrue(e.getMessage(), e.getMessage().contains("true, false"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsConfigValueCacheConfiguration() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          routing.config-value-cache.ttl-ms=5000
          routing.config-value-cache.max-entries=500
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);
      Assert.assertEquals(5000L, config.latencyRouting().configValueCache().ttlMs());
      Assert.assertEquals(500, config.latencyRouting().configValueCache().maxEntries());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void defaultsConfigValueCacheWhenUnset() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);
      Assert.assertEquals(ConfigValueCacheConfig.DEFAULT_TTL_MS, config.latencyRouting().configValueCache().ttlMs());
      Assert.assertEquals(ConfigValueCacheConfig.DEFAULT_MAX_ENTRIES, config.latencyRouting().configValueCache().maxEntries());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsUnrecognizedPropertyWithSuggestion() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          server.ports=9083
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for server.ports");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("Unrecognized configuration property"));
        Assert.assertTrue(e.getMessage().contains("'server.ports'"));
        Assert.assertTrue(e.getMessage().contains("did you mean 'server.port'?"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsUnrecognizedCatalogPropertyWithSuggestion() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog1.access_mode=READ_ONLY
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for catalog.catalog1.access_mode");
      } catch (IllegalArgumentException e) {
        Assert.assertTrue(e.getMessage().contains("Unrecognized configuration property"));
        Assert.assertTrue(e.getMessage().contains("'catalog.catalog1.access_mode'"));
        Assert.assertTrue(e.getMessage().contains("did you mean 'catalog.catalog1.access-mode'?"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void allowsUnrecognizedPropertyWhenStrictValidationDisabled() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          config.strict-validation=false
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          server.ports=9083
          foobar.unknown=test
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);
      Assert.assertNotNull(config);
      Assert.assertEquals(9083, config.server().port());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void allowsOpenEndedAndDynamicPrefixes() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          backend.conf.any.custom.hadoop.key=123
          backend.conf.dfs.client.use.datanode.hostname=true
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog1.conf.custom.catalog.key=456
          security.front-door-conf.custom.spnego=true
          catalog.catalog1.expose-table-patterns.db1=t1,t2
          rate-limit.source-cidr.group1.cidrs=10.0.0.0/8
          rate-limit.source-cidr.group1.requests-per-second=10
          rate-limit.source-cidr.group1.burst=20
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);
      Assert.assertNotNull(config);
      Assert.assertEquals("123", config.backend().hiveConf().get("any.custom.hadoop.key"));
      Assert.assertEquals("456", config.catalogs().get("catalog1").hiveConf().get("custom.catalog.key"));
      Assert.assertEquals("true", config.security().frontDoorConf().get("custom.spnego"));
      Assert.assertTrue(config.catalogs().get("catalog1").exposeTablePatterns().containsKey("db1"));
      Assert.assertTrue(config.rateLimit().sourceCidrs().containsKey("group1"));
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void supportsStandaloneMetastoreJarAndOutboundSecurityAliases() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    Path dummyJar = Files.createTempFile("hms-dummy", ".jar");
    Path dummyKeytab = Files.createTempFile("hms-dummy", ".keytab");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog1.standalone-metastore-jar=%s
          security.mode=NONE
          security.outbound-principal=hive/proxy@SMOKE.LOCAL
          security.outbound-keytab=%s
          """.formatted(dummyJar.toAbsolutePath(), dummyKeytab.toAbsolutePath()));

      ProxyConfig config = ProxyConfigLoader.load(file);
      Assert.assertNotNull(config);
      Assert.assertEquals(dummyJar.toAbsolutePath().toString(),
          config.catalogs().get("catalog1").backendStandaloneMetastoreJar());
      Assert.assertEquals("hive/proxy@SMOKE.LOCAL", config.security().clientPrincipal());
      Assert.assertEquals(dummyKeytab.toAbsolutePath().toString(), config.security().clientKeytab());
    } finally {
      Files.deleteIfExists(file);
      Files.deleteIfExists(dummyJar);
      Files.deleteIfExists(dummyKeytab);
    }
  }

  @Test
  public void loadsUnprefixedDatabasesAndReloadPollInterval() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=c1,c2
          routing.default-catalog=c1
          catalog.c1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.c2.conf.hive.metastore.uris=thrift://hms2:9083
          catalog.c2.unprefixed-databases=beemetrics, another_db
          config.reload.poll-interval-seconds=10
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);
      Assert.assertNotNull(config);
      Assert.assertEquals(10L, config.reloadPollIntervalSeconds());
      Assert.assertEquals(List.of("beemetrics", "another_db"),
          config.catalogs().get("c2").unprefixedDatabases());
      Assert.assertEquals(List.of(), config.catalogs().get("c1").unprefixedDatabases());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test(expected = IllegalArgumentException.class)
  public void rejectsUnprefixedDatabasesOnDefaultCatalog() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=c1,c2
          routing.default-catalog=c1
          catalog.c1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.c2.conf.hive.metastore.uris=thrift://hms2:9083
          catalog.c1.unprefixed-databases=beemetrics
          """);
      ProxyConfigLoader.load(file);
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test(expected = IllegalArgumentException.class)
  public void rejectsConflictingUnprefixedDatabasesAcrossCatalogs() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=c1,c2,c3
          routing.default-catalog=c1
          catalog.c1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.c2.conf.hive.metastore.uris=thrift://hms2:9083
          catalog.c3.conf.hive.metastore.uris=thrift://hms3:9083
          catalog.c2.unprefixed-databases=beemetrics
          catalog.c3.unprefixed-databases=BEEMETRICS
          """);
      ProxyConfigLoader.load(file);
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void parsesMergeWithDefaultConfiguration() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=c1,c2
          routing.default-catalog=c1
          catalog.c1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.c2.conf.hive.metastore.uris=thrift://hms2:9083
          catalog.c2.merge-with-default=true
          """);
      ProxyConfig config = ProxyConfigLoader.load(file);
      Assert.assertTrue(config.catalogs().get("c2").mergeWithDefault());
      Assert.assertFalse(config.catalogs().get("c1").mergeWithDefault());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test(expected = IllegalArgumentException.class)
  public void rejectsMergeWithDefaultOnDefaultCatalog() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=c1,c2
          routing.default-catalog=c1
          catalog.c1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.c2.conf.hive.metastore.uris=thrift://hms2:9083
          catalog.c1.merge-with-default=true
          """);
      ProxyConfigLoader.load(file);
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test(expected = IllegalArgumentException.class)
  public void rejectsBothMergeWithDefaultAndUnprefixedDatabases() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=c1,c2
          routing.default-catalog=c1
          catalog.c1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.c2.conf.hive.metastore.uris=thrift://hms2:9083
          catalog.c2.merge-with-default=true
          catalog.c2.unprefixed-databases=beemetrics
          """);
      ProxyConfigLoader.load(file);
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void allowsAllKnownRangerPropertiesUnderStrictValidation() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=c1
          catalog.c1.conf.hive.metastore.uris=thrift://hms1:9083
          ranger.enabled=true
          ranger.service-name=hive_service
          ranger.app-id=hms-proxy
          ranger.roles.enabled=false
          ranger.roles-enabled=false
          ranger.mask-unauthorized-as-not-found=true
          ranger.mask.unauthorized.as.not.found=true
          ranger.client.connection-timeout-ms=5000
          ranger.client.read-timeout-ms=5000
          ranger.ssl.truststore.file=/tmp/truststore.jks
          ranger.ssl.truststore.password=secret
          ranger.policy.poll-interval-ms=30000
          ranger.policy.cache-dir=/tmp/ranger-cache
          ranger.config-dir=/tmp/ranger-conf
          ranger.audit.enabled=false
          catalog.c1.ranger.enabled=true
          catalog.c1.ranger.service-name=c1_service
          catalog.c1.ranger.roles.enabled=false
          catalog.c1.ranger.mask-unauthorized-as-not-found=true
          """);
      ProxyConfig config = ProxyConfigLoader.load(file);
      Assert.assertNotNull(config);
      Assert.assertTrue(config.ranger().enabled());
      Assert.assertFalse(config.ranger().rolesEnabled());
      Assert.assertTrue(config.ranger().maskUnauthorizedAsNotFound());
      Assert.assertTrue(config.catalogs().get("c1").ranger().maskUnauthorizedAsNotFound());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void sessionValidateAfterIdleDefaultsToFiveSecondsAndZeroDisablesIt() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1,catalog2,catalog3
          routing.default-catalog=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog2.conf.hive.metastore.uris=thrift://hms2:9083
          catalog.catalog2.session-validate-after-idle-ms=0
          catalog.catalog3.conf.hive.metastore.uris=thrift://hms3:9083
          catalog.catalog3.session-validate-after-idle-ms=250
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(5_000L, config.catalogs().get("catalog1").sessionValidateAfterIdleMs());
      Assert.assertEquals("0 turns the probe off", 0L, config.catalogs().get("catalog2").sessionValidateAfterIdleMs());
      Assert.assertEquals(250L, config.catalogs().get("catalog3").sessionValidateAfterIdleMs());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void aNegativeSessionValidateAfterIdleFailsStartup() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          routing.default-catalog=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog1.session-validate-after-idle-ms=-1
          """);
      try {
        ProxyConfigLoader.load(file);
        Assert.fail("expected a negative threshold to be rejected");
      } catch (IllegalArgumentException expected) {
        Assert.assertTrue(expected.getMessage(), expected.getMessage().contains("session-validate-after-idle-ms"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void impersonationIdleTtlsDefaultToTenAndThirtyMinutesAndZeroStillDisablesThem() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1,catalog2,catalog3
          routing.default-catalog=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          catalog.catalog2.conf.hive.metastore.uris=thrift://hms2:9083
          catalog.catalog2.impersonation-session-idle-ttl-ms=0
          catalog.catalog2.impersonation-client-idle-ttl-ms=0
          catalog.catalog3.conf.hive.metastore.uris=thrift://hms3:9083
          catalog.catalog3.impersonation-session-idle-ttl-ms=5000
          catalog.catalog3.impersonation-client-idle-ttl-ms=20000
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(600_000L, config.catalogs().get("catalog1").impersonationSessionIdleTtlMs());
      Assert.assertEquals(1_800_000L, config.catalogs().get("catalog1").impersonationClientIdleTtlMs());
      Assert.assertEquals("0 keeps idle sessions and users forever",
          0L, config.catalogs().get("catalog2").impersonationSessionIdleTtlMs());
      Assert.assertEquals(0L, config.catalogs().get("catalog2").impersonationClientIdleTtlMs());
      Assert.assertEquals("a value below the default is kept, not raised to it",
          5_000L, config.catalogs().get("catalog3").impersonationSessionIdleTtlMs());
      Assert.assertEquals(20_000L, config.catalogs().get("catalog3").impersonationClientIdleTtlMs());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsTokenStoreAdminPrincipalsAndFrontDoorMaxMemoryTokensUnderStrictValidation() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          config.strict-validation=true
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          routing.default-catalog=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          security.token-store-admin-principals=admin1@REALM, hive/hs2@REALM
          security.front-door-max-memory-tokens=2500
          """);

      ProxyConfig config = ProxyConfigLoader.load(file);

      Assert.assertEquals(
          java.util.Set.of("admin1@REALM", "hive/hs2@REALM"),
          config.security().tokenStoreAdminPrincipals());
      Assert.assertEquals(2500, config.security().frontDoorMaxMemoryTokens());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void rejectsNegativeFrontDoorMaxMemoryTokens() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          routing.default-catalog=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          security.front-door-max-memory-tokens=-1
          """);

      try {
        ProxyConfigLoader.load(file);
        Assert.fail("Expected IllegalArgumentException for negative front-door-max-memory-tokens");
      } catch (IllegalArgumentException expected) {
        Assert.assertTrue(expected.getMessage().contains("front-door-max-memory-tokens"));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsSyntheticReadLockMaxActiveLocksAndRejectsNegative() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          config.strict-validation=true
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          routing.default-catalog=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);
      Assert.assertEquals(
          io.github.mmalykhin.hmsproxy.config.syntheticlock.SyntheticReadLockStoreConfig.DEFAULT_MAX_ACTIVE_LOCKS,
          ProxyConfigLoader.load(file).syntheticReadLockStore().maxActiveLocks());

      Files.writeString(file, """
          config.strict-validation=true
          synthetic-read-lock.store.mode=IN_MEMORY
          synthetic-read-lock.max-active-locks=0
          catalogs=catalog1
          routing.default-catalog=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);
      Assert.assertEquals(0, ProxyConfigLoader.load(file).syntheticReadLockStore().maxActiveLocks());

      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          synthetic-read-lock.max-active-locks=1234
          catalogs=catalog1
          routing.default-catalog=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);
      Assert.assertEquals(1234, ProxyConfigLoader.load(file).syntheticReadLockStore().maxActiveLocks());

      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          synthetic-read-lock.max-active-locks=-5
          catalogs=catalog1
          routing.default-catalog=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """);
      Assert.assertThrows(IllegalArgumentException.class, () -> ProxyConfigLoader.load(file));
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsThriftAndSaslLimitsAndRejectsNegative() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          config.strict-validation=true
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          server.thrift.max-string-length-bytes=1048576
          server.thrift.max-container-length=50000
          server.sasl-handshake-timeout-ms=5000
          server.sasl-max-frame-bytes=262144
          """);
      ProxyConfig config = ProxyConfigLoader.load(file);
      Assert.assertEquals(1_048_576L, config.server().clientSocket().thriftMaxStringLengthBytes());
      Assert.assertEquals(50_000L, config.server().clientSocket().thriftMaxContainerLength());
      Assert.assertEquals(5_000, config.server().clientSocket().saslHandshakeTimeoutMs());
      Assert.assertEquals(262_144, config.server().clientSocket().saslMaxFrameBytes());

      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          server.thrift.max-string-length-bytes=0
          server.thrift.max-container-length=0
          server.sasl-handshake-timeout-ms=0
          server.sasl-max-frame-bytes=0
          """);
      ProxyConfig disabled = ProxyConfigLoader.load(file);
      Assert.assertEquals(0L, disabled.server().clientSocket().thriftMaxStringLengthBytes());
      Assert.assertEquals(0L, disabled.server().clientSocket().thriftMaxContainerLength());
      Assert.assertEquals(0, disabled.server().clientSocket().saslHandshakeTimeoutMs());
      Assert.assertEquals(0, disabled.server().clientSocket().saslMaxFrameBytes());

      for (String badKey : new String[] {
          "server.thrift.max-string-length-bytes=-1",
          "server.thrift.max-container-length=-1",
          "server.sasl-handshake-timeout-ms=-1",
          "server.sasl-max-frame-bytes=-1"
      }) {
        Files.writeString(file, """
            synthetic-read-lock.store.mode=IN_MEMORY
            catalogs=catalog1
            catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
            """ + badKey + "\n");
        Assert.assertThrows("Expected rejection for " + badKey,
            IllegalArgumentException.class, () -> ProxyConfigLoader.load(file));
      }
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsExplicitManagementHardeningOptionsAndRejectsBadCidr() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      Files.writeString(file, """
          config.strict-validation=true
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          management.port=19083
          management.bind-host=127.0.0.2
          management.allowed-client-ips=127.0.0.1/32,10.0.0.0/8
          management.readyz.include-details=true
          """);
      ProxyConfig config = ProxyConfigLoader.load(file);
      Assert.assertEquals("127.0.0.2", config.management().bindHost());
      Assert.assertEquals(List.of("127.0.0.1/32", "10.0.0.0/8"), config.management().allowedClientIps());
      Assert.assertTrue(config.management().readyzIncludeDetails());

      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          management.port=19083
          management.allowed-client-ips=not-an-ip
          """);
      Assert.assertThrows(IllegalArgumentException.class, () -> ProxyConfigLoader.load(file));
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void validatesRestCatalogKerberosPortConflictsAndFileIoOptions() throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    Path keytab = Files.createTempFile("hms-proxy-test", ".keytab");
    try {
      // Fail closed: REST catalog enabled under security.mode=KERBEROS without SPNEGO credentials.
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          security.mode=KERBEROS
          security.server-principal=hive/proxy@EXAMPLE.COM
          security.keytab=%s
          rest-catalog.enabled=true
          rest-catalog.port=9183
          """.formatted(keytab.toAbsolutePath()));
      Assert.assertThrows(IllegalArgumentException.class, () -> ProxyConfigLoader.load(file));

      // REST listener port conflicts with primary listener / management listener.
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          server.port=9083
          rest-catalog.enabled=true
          rest-catalog.port=9083
          """);
      Assert.assertThrows(IllegalArgumentException.class, () -> ProxyConfigLoader.load(file));

      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          server.bind-host=0.0.0.0
          management.port=19083
          rest-catalog.enabled=true
          rest-catalog.bind-host=127.0.0.1
          rest-catalog.port=19083
          """);
      Assert.assertThrows(IllegalArgumentException.class, () -> ProxyConfigLoader.load(file));

      // Rejects traversal in rest-catalog.file-io.allowed-prefixes.
      Files.writeString(file, """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          rest-catalog.enabled=true
          rest-catalog.port=9183
          rest-catalog.file-io.allowed-prefixes=s3a://bucket/../escape
          """);
      Assert.assertThrows(IllegalArgumentException.class, () -> ProxyConfigLoader.load(file));

      // Valid full configuration under KERBEROS with SPNEGO and FileIO options.
      Files.writeString(file, """
          config.strict-validation=true
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          security.mode=KERBEROS
          security.server-principal=hive/proxy@EXAMPLE.COM
          security.keytab=%s
          rest-catalog.enabled=true
          rest-catalog.port=9183
          rest-catalog.kerberos.principal=HTTP/proxy@EXAMPLE.COM
          rest-catalog.kerberos.keytab=%s
          rest-catalog.file-io.allowed-prefixes=s3a://bucket/wh,hdfs://ns2/data
          rest-catalog.max-metadata-file-bytes=33554432
          """.formatted(keytab.toAbsolutePath(), keytab.toAbsolutePath()));
      ProxyConfig valid = ProxyConfigLoader.load(file);
      Assert.assertEquals(
          List.of("s3a://bucket/wh", "hdfs://ns2/data"),
          valid.restCatalog().fileIoAllowedPrefixes());
      Assert.assertEquals(33_554_432L, valid.restCatalog().maxMetadataFileBytes());
    } finally {
      Files.deleteIfExists(file);
      Files.deleteIfExists(keytab);
    }
  }

  @Test
  public void rejectsNonFiniteAdaptiveTimeoutInvalidRangesInvalidRefreshModeAndNegativeMaxBuckets()
      throws Exception {
    Path file = Files.createTempFile("hms-proxy", ".properties");
    try {
      String base = """
          synthetic-read-lock.store.mode=IN_MEMORY
          catalogs=catalog1
          catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083
          """;
      for (String badLine : new String[] {
          "routing.adaptive-timeout.multiplier=NaN\n",
          "routing.adaptive-timeout.alpha=Infinity\n",
          "routing.adaptive-timeout.min-ms=10000\nrouting.adaptive-timeout.max-ms=5000\n",
          "routing.adaptive-timeout.min-ms=5000\nrouting.adaptive-timeout.max-ms=10000\nrouting.adaptive-timeout.initial-ms=1000\n",
          "routing.refresh-privileges.mode=UNKNOWN_MODE\n",
          "rate-limit.max-buckets=-1\n"
      }) {
        Files.writeString(file, base + badLine);
        Assert.assertThrows("Expected failure for:\n" + badLine,
            IllegalArgumentException.class, () -> ProxyConfigLoader.load(file));
      }

      Files.writeString(file, base
          + "config.strict-validation=true\n"
          + "routing.refresh-privileges.mode=PASSTHROUGH\n"
          + "rate-limit.max-buckets=0\n");
      ProxyConfig passthrough = ProxyConfigLoader.load(file);
      Assert.assertFalse(passthrough.latencyRouting().refreshPrivilegesSyntheticSuccess());
      Assert.assertEquals(0, passthrough.rateLimit().maxBuckets());

      Files.writeString(file, base + "routing.refresh-privileges.mode=BACKEND\n");
      Assert.assertFalse(ProxyConfigLoader.load(file).latencyRouting().refreshPrivilegesSyntheticSuccess());

      Files.writeString(file, base + "routing.refresh-privileges.mode=SYNTHETIC_SUCCESS\n");
      Assert.assertTrue(ProxyConfigLoader.load(file).latencyRouting().refreshPrivilegesSyntheticSuccess());
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void singleClusterZooKeeperConnectStringPopulatesAllZooKeeperSubsystems() throws Exception {
    Path file = Files.createTempFile("hms-proxy-shared-zk", ".properties");
    try {
      Files.writeString(file, String.join("\n",
          "catalogs=catalog1",
          "catalog.catalog1.conf.hive.metastore.uris=thrift://hms1:9083",
          "zookeeper.connect-string=zk1:2181,zk2:2181,zk3:2181",
          "security.front-door-conf.hive.cluster.delegation.token.store.class="
              + "org.apache.hadoop.hive.metastore.security.ZooKeeperTokenStore",
          "synthetic-read-lock.store.mode=ZOOKEEPER",
          "routing.cache.distributed-invalidation.mode=ZOOKEEPER"
      ));
      ProxyConfig config = ProxyConfigLoader.load(file);
      Assert.assertEquals("zk1:2181,zk2:2181,zk3:2181",
          config.syntheticReadLockStore().zooKeeper().connectString());
      Assert.assertEquals("zk1:2181,zk2:2181,zk3:2181",
          config.latencyRouting().distributedCacheInvalidation().zooKeeper().connectString());
      Assert.assertEquals("zk1:2181,zk2:2181,zk3:2181",
          config.security().frontDoorConf().get("hive.cluster.delegation.token.store.zookeeper.connectString"));
    } finally {
      Files.deleteIfExists(file);
    }
  }

  @Test
  public void loadsPerCatalogCircuitBreakerOverridesAndValidatesBoolean() throws Exception {
    Path file = Files.createTempFile("hms-proxy-cb-override", ".properties");
    try {
      Files.writeString(file, String.join("\n",
          "synthetic-read-lock.store.mode=IN_MEMORY",
          "catalogs=hdp,janus,titanium",
          "routing.default-catalog=hdp",
          "routing.circuit-breaker.enabled=true",
          "catalog.hdp.circuit-breaker.enabled=false",
          "catalog.hdp.conf.hive.metastore.uris=thrift://hms-hdp:9083",
          "catalog.janus.circuit-breaker.enabled=true",
          "catalog.janus.conf.hive.metastore.uris=thrift://hms-janus:9083",
          "catalog.titanium.conf.hive.metastore.uris=thrift://hms-titanium:9083",
          "catalog.hdp.ranger.enabled=true",
          "catalog.hdp.ranger.policy.rest.url=http://ranger:6080",
          "catalog.hdp.ranger.service-name=hive_hdp",
          "catalog.hdp.ranger.service-type=hive"
      ));
      ProxyConfig config = ProxyConfigLoader.load(file);
      Assert.assertEquals(Boolean.FALSE, config.catalogs().get("hdp").circuitBreakerEnabled());
      Assert.assertFalse(config.catalogs().get("hdp").isCircuitBreakerEnabled(true));
      Assert.assertEquals(Boolean.TRUE, config.catalogs().get("janus").circuitBreakerEnabled());
      Assert.assertTrue(config.catalogs().get("janus").isCircuitBreakerEnabled(false));
      Assert.assertNull(config.catalogs().get("titanium").circuitBreakerEnabled());
      Assert.assertTrue(config.catalogs().get("titanium").isCircuitBreakerEnabled(true));
      Assert.assertFalse(config.catalogs().get("titanium").isCircuitBreakerEnabled(false));

      Files.writeString(file, String.join("\n",
          "synthetic-read-lock.store.mode=IN_MEMORY",
          "catalogs=hdp",
          "catalog.hdp.circuit-breaker.enabled=yes",
          "catalog.hdp.conf.hive.metastore.uris=thrift://hms-hdp:9083"
      ));
      IllegalArgumentException error = Assert.assertThrows(
          IllegalArgumentException.class,
          () -> ProxyConfigLoader.load(file));
      Assert.assertTrue(error.getMessage(),
          error.getMessage().contains("catalog.hdp.circuit-breaker.enabled"));
    } finally {
      Files.deleteIfExists(file);
    }
  }
}
