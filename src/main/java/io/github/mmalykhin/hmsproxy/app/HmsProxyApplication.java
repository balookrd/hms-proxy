package io.github.mmalykhin.hmsproxy.app;

import io.github.mmalykhin.hmsproxy.config.ProxyConfig;
import io.github.mmalykhin.hmsproxy.config.ProxyConfigLoader;
import io.github.mmalykhin.hmsproxy.config.ProxyConfigLogger;
import io.github.mmalykhin.hmsproxy.config.listener.AdditionalFrontendConfig;
import io.github.mmalykhin.hmsproxy.frontend.FrontendProcessorFactory;
import io.github.mmalykhin.hmsproxy.frontend.HortonworksFrontendExtension;
import io.github.mmalykhin.hmsproxy.observability.ProxyObservability;
import io.github.mmalykhin.hmsproxy.federation.FederationLayer;
import io.github.mmalykhin.hmsproxy.restcatalog.IcebergRestServices;
import io.github.mmalykhin.hmsproxy.restcatalog.RestCatalogServer;
import io.github.mmalykhin.hmsproxy.routing.CatalogRouter;
import io.github.mmalykhin.hmsproxy.routing.RoutingMetaStoreProxy;
import io.github.mmalykhin.hmsproxy.security.FrontDoorSecurity;
import io.github.mmalykhin.hmsproxy.security.MetastoreThriftServer;
import io.github.mmalykhin.hmsproxy.util.HttpServerTimeouts;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class HmsProxyApplication {
  private static final Logger LOG = LoggerFactory.getLogger(HmsProxyApplication.class);

  private HmsProxyApplication() {
  }

  public static void main(String[] args) throws Exception {
    LoggingBootstrap.initialize();
    HttpServerTimeouts.installDefaultsIfUnset();

    if (args.length != 1) {
      System.err.println("Usage: java -jar hms-proxy.jar <config.properties>");
      System.exit(64);
    }

    HiveConf.setLoadMetastoreConfig(false);
    HiveConf.setLoadHiveServer2Config(false);

    // Opened before the first resource so the shutdown hook can wait for the ordered teardown
    // that unwinds on this thread, no matter where startup fails.
    CountDownLatch teardownComplete = new CountDownLatch(1);
    try {
      Path configPath = Path.of(args[0]);
      ProxyConfig config = ProxyConfigLoader.load(configPath);
      ProxyConfigLogger.logConfiguration(config, configPath);
      ProxyObservability observability = new ProxyObservability(config);
      try (FrontDoorSecurity frontDoorSecurity = FrontDoorSecurity.open(config);
           CatalogRouter router = CatalogRouter.open(config, observability.metrics())) {
        FederationLayer federationLayer = new FederationLayer(config, router);
        try (RoutingMetaStoreProxy handler =
                 new RoutingMetaStoreProxy(config, router, federationLayer, frontDoorSecurity, observability);
             ConfigReloadManager configReloadManager =
                 createReloadManager(configPath, config, router, federationLayer, handler);
             ManagementHttpServer managementServer =
                 ManagementHttpServer.open(config, router, observability, handler.userGroupResolver())) {
          ThriftHiveMetastore.Iface proxy =
              RoutingMetaStoreProxy.newProxy(
                  ThriftHiveMetastore.Iface.class,
                  handler,
                  HortonworksFrontendExtension.class);
        // The Iceberg REST write gate needs to know which catalog a namespace actually belongs
        // to, not just which URL prefix a request arrived under (see WriteRouteGate). router is
        // already open at this point purely for routing, so resolveDatabase(...) here is a pure,
        // in-memory lookup - no extra connection is made. MetaException is declared but not
        // actually thrown by resolveDatabase's current implementation; if a future change makes
        // it throw for a genuinely unresolvable name, treat that the same as "unresolved" and let
        // normal dispatch produce its usual 404 rather than fail closed on writes.
        Function<String, String> catalogForExternalDb = externalDbName -> {
          try {
            return router.resolveDatabase(externalDbName).catalogName();
          } catch (MetaException e) {
            return null;
          }
        };
        try (AdditionalFrontendThriftServers extras =
            AdditionalFrontendThriftServers.open(config, proxy, frontDoorSecurity);
             // Reuses each catalog's own HiveConf (fs.defaultFS, Kerberos namenode principal, ...)
             // instead of building REST a second, independent Configuration: see
             // IcebergRestServices.open javadoc for why that would break HDFS writes under Kerberos.
             IcebergRestServices restServices = config.restCatalog().enabled()
                 ? IcebergRestServices.open(config, proxy, catalogForExternalDb,
                     catalog -> router.requireBackend(catalog).hiveConf())
                 : null;
             RestCatalogServer restServer = RestCatalogServer.open(config, restServices, observability.metrics())) {
        MetastoreThriftServer server =
            new MetastoreThriftServer(config, FrontendProcessorFactory.create(config, proxy), frontDoorSecurity);
        installShutdownHook(server, teardownComplete, config.server().shutdownTimeoutSeconds());
        LOG.info("Starting HMS proxy '{}' on {}:{}", config.server().name(),
            config.server().bindHost(), config.server().port());
        for (AdditionalFrontendConfig extra : extras.running()) {
          LOG.info("Additional frontend '{}' on {}:{} advertising profile {}",
              extra.name(), extra.bindHost(), extra.port(), extra.frontendProfile());
        }
        LOG.info("Routing config: defaultCatalog='{}', catalogDbSeparator='{}', catalogs={}",
            config.defaultCatalog(), config.catalogDbSeparator(), config.catalogNames());
        LOG.info("Compatibility config: frontendProfile={}, frontendVersion={}, preserveBackendCatalogName={}",
            config.compatibility().frontendProfile(),
            config.compatibility().frontendProfile().metastoreVersion(),
            config.federation().preserveBackendCatalogName());
        LOG.info("Frontend runtime profile: {} ({})",
            config.compatibility().frontendProfile().runtimeProfile(),
            config.compatibility().frontendProfile().runtimeProfile().displayName());
        if (config.compatibility().backendStandaloneMetastoreJar() != null) {
          LOG.info("Backend standalone-metastore jar override: {}",
              config.compatibility().backendStandaloneMetastoreJar());
        }
        if (config.compatibility().frontendProfile().runtimeProfile().isHortonworks()) {
          LOG.warn("Hortonworks frontend profile is enabled through the standalone-metastore jar {}. "
                  + "Common Apache/HDP-overlapping thrift calls are bridged automatically, and selected "
                  + "HDP-only request-wrapper methods are adapted to Apache equivalents. Some HDP-only "
                  + "methods without a safe Apache mapping can still remain unsupported.",
              config.compatibility().frontendStandaloneMetastoreJar());
        }
        for (String catalogName : config.catalogNames()) {
          LOG.info("Catalog '{}' external DB example: {}",
              catalogName, router.externalDatabaseName(catalogName, "default"));
        }
        server.serve();
          }
        }
      }
    } catch (Exception e) {
      logStartupFailure(e);
      emitKerberosJvmHint(e);
      throw e;
    } catch (Error e) {
      logStartupFailure(e);
      emitKerberosJvmHint(e);
      throw e;
    } finally {
      // Releases the shutdown hook: everything above this point (additional frontends,
      // management listener, router backends, front-door security) has been closed in order.
      teardownComplete.countDown();
    }
  }

  private static ConfigReloadManager createReloadManager(
      Path configPath,
      ProxyConfig config,
      CatalogRouter router,
      FederationLayer federationLayer,
      RoutingMetaStoreProxy handler
  ) {
    ConfigReloadManager manager = new ConfigReloadManager(configPath, config);
    manager.addListener(newConfig -> {
      ProxyConfigLogger.logConfiguration(newConfig, configPath);
      router.reconfigure(newConfig);
      federationLayer.reconfigure(newConfig);
      handler.reconfigure(newConfig);
    });
    return manager;
  }

  private static void installShutdownHook(
      MetastoreThriftServer server,
      CountDownLatch teardownComplete,
      int shutdownTimeoutSeconds
  ) {
    Runtime.getRuntime().addShutdownHook(new Thread(
        new ProxyShutdownHook(server::stop, teardownComplete,
            TimeUnit.SECONDS.toMillis(shutdownTimeoutSeconds)),
        "hms-proxy-shutdown"));
  }

  private static void logStartupFailure(Throwable error) {
    LOG.error("HMS proxy startup/runtime failed: {}", error.getMessage(), error);
  }

  private static void emitKerberosJvmHint(Throwable error) {
    if (!containsKerberosModuleAccessFailure(error)) {
      return;
    }

    String line1 = "Kerberos startup failed because Hadoop 2.x is running on a modular JDK.";
    String line2 = "Start the proxy with JVM flags "
        + "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED "
        + "and --add-exports=java.security.jgss/sun.security.krb5=ALL-UNNAMED.";
    String line3 = "Also make sure a readable krb5.conf is available, for example via "
        + "-Djava.security.krb5.conf=/etc/krb5.conf.";
    LOG.error("{}\n{}\n{}", line1, line2, line3);
    System.err.println(line1);
    System.err.println(line2);
    System.err.println(line3);
  }

  private static boolean containsKerberosModuleAccessFailure(Throwable error) {
    Throwable current = error;
    while (current != null) {
      if (current instanceof IllegalAccessException
          && current.getMessage() != null
          && current.getMessage().contains("sun.security.krb5")) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }
}
