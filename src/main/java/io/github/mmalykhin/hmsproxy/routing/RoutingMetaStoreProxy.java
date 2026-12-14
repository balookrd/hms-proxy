package io.github.mmalykhin.hmsproxy.routing;

import io.github.mmalykhin.hmsproxy.config.routing.DefaultBackendRoutingPolicy;
import io.github.mmalykhin.hmsproxy.compatibility.MetastoreCompatibility;
import io.github.mmalykhin.hmsproxy.config.ProxyConfig;
import io.github.mmalykhin.hmsproxy.frontend.HortonworksFrontendExtension;
import io.github.mmalykhin.hmsproxy.observability.AuditLogUtil;
import io.github.mmalykhin.hmsproxy.observability.ProxyObservability;
import io.github.mmalykhin.hmsproxy.security.ClientRequestContext;
import io.github.mmalykhin.hmsproxy.security.FrontDoorSecurity;
import io.github.mmalykhin.hmsproxy.util.DebugLogUtil;
import io.github.mmalykhin.hmsproxy.util.PrincipalUtil;
import java.lang.reflect.InvocationHandler;
import io.github.mmalykhin.hmsproxy.util.ShutdownSequence;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.thrift.TException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import io.github.mmalykhin.hmsproxy.config.security.SecurityConfig;

public final class RoutingMetaStoreProxy implements InvocationHandler, HortonworksFrontendExtension, AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(RoutingMetaStoreProxy.class);
  private static final Logger AUDIT_LOG = LoggerFactory.getLogger("io.github.mmalykhin.hmsproxy.audit");
  private static final AtomicLong REQUEST_SEQUENCE = new AtomicLong();

  private final ProxyObservability observability;
  private final SyntheticReadLockManager syntheticReadLockManager;
  private final BackendRoutingController backendRoutingController;
  private final DatabaseCacheRefresher databaseCacheRefresher;
  private final RoutingHandler routingHandler;
  private final io.github.mmalykhin.hmsproxy.security.groups.UserGroupResolver userGroupResolver;
  private final InvocationHandler chain;

  public RoutingMetaStoreProxy(
      ProxyConfig config,
      CatalogRouter router,
      FederationOperations federation,
      FrontDoorSecurity frontDoorSecurity
  ) {
    this(config, router, federation, frontDoorSecurity, new ProxyObservability(config));
  }

  public RoutingMetaStoreProxy(
      ProxyConfig config,
      CatalogRouter router,
      FederationOperations federation,
      FrontDoorSecurity frontDoorSecurity,
      ProxyObservability observability
  ) {
    this(config, router, federation, frontDoorSecurity, observability, new FileSystemExternalTableDropPurger(config));
  }

  RoutingMetaStoreProxy(
      ProxyConfig config,
      CatalogRouter router,
      FederationOperations federation,
      FrontDoorSecurity frontDoorSecurity,
      ProxyObservability observability,
      ExternalTableDropPurger externalTableDropPurger
  ) {
    this(observability, RoutingPipelineFactory.assemble(
        config, router, federation, frontDoorSecurity, observability, externalTableDropPurger));
  }

  RoutingMetaStoreProxy(
      ProxyObservability observability,
      SyntheticReadLockManager syntheticReadLockManager,
      BackendRoutingController backendRoutingController,
      RoutingHandler routingHandler,
      InvocationHandler chain
  ) {
    this(observability, syntheticReadLockManager, backendRoutingController, null, routingHandler, chain);
  }

  RoutingMetaStoreProxy(
      ProxyObservability observability,
      SyntheticReadLockManager syntheticReadLockManager,
      BackendRoutingController backendRoutingController,
      DatabaseCacheRefresher databaseCacheRefresher,
      RoutingHandler routingHandler,
      InvocationHandler chain
  ) {
    this(observability, syntheticReadLockManager, backendRoutingController, databaseCacheRefresher, routingHandler, null, chain);
  }

  RoutingMetaStoreProxy(
      ProxyObservability observability,
      SyntheticReadLockManager syntheticReadLockManager,
      BackendRoutingController backendRoutingController,
      DatabaseCacheRefresher databaseCacheRefresher,
      RoutingHandler routingHandler,
      io.github.mmalykhin.hmsproxy.security.groups.UserGroupResolver userGroupResolver,
      InvocationHandler chain
  ) {
    this.observability = observability;
    this.syntheticReadLockManager = syntheticReadLockManager;
    this.backendRoutingController = backendRoutingController;
    this.databaseCacheRefresher = databaseCacheRefresher;
    this.routingHandler = routingHandler;
    this.userGroupResolver = userGroupResolver;
    this.chain = chain;
  }

  private RoutingMetaStoreProxy(ProxyObservability observability, RoutingPipelineFactory.Pipeline pipeline) {
    this(observability, pipeline.syntheticReadLockManager(), pipeline.backendRoutingController(),
        pipeline.databaseCacheRefresher(), pipeline.routingHandler(), pipeline.userGroupResolver(), pipeline.chain());
  }

  @SuppressWarnings("unchecked")
  public static <T> T newProxy(Class<T> interfaceClass, InvocationHandler handler) {
    return newProxy(interfaceClass, handler, new Class<?>[0]);
  }

  @SuppressWarnings("unchecked")
  public static <T> T newProxy(Class<T> interfaceClass, InvocationHandler handler, Class<?>... extraInterfaces) {
    Class<?>[] interfaces = new Class<?>[1 + extraInterfaces.length];
    interfaces[0] = interfaceClass;
    System.arraycopy(extraInterfaces, 0, interfaces, 1, extraInterfaces.length);
    return (T) Proxy.newProxyInstance(
        interfaceClass.getClassLoader(),
        interfaces,
        handler);
  }

  public io.github.mmalykhin.hmsproxy.security.groups.UserGroupResolver userGroupResolver() {
    return userGroupResolver;
  }

  @Override
  public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
    String name = method.getName();
    if (method.getDeclaringClass() == Object.class) {
      return method.invoke(this, args);
    }

    long requestId = REQUEST_SEQUENCE.incrementAndGet();
    long startedAt = System.nanoTime();
    RequestObservation observation = new RequestObservation(name);
    try {
      RequestContext.REQUEST_ID.set(requestId);
      RequestContext.REQUEST_OBSERVATION.set(observation);
      if (LOG.isDebugEnabled()) {
        LOG.debug("requestId={} incoming method={} args={}",
            requestId, name, DebugLogUtil.formatArgs(name, args));
      }
      if (LOG.isInfoEnabled() && WriteTraceUtil.shouldTrace(name)) {
        LOG.info("requestId={} trace stage=client-request method={} summary={}",
            requestId, name, WriteTraceUtil.summarizeArgs(args));
      }
      Object result = chain.invoke(proxy, method, args);
      if (LOG.isDebugEnabled()) {
        LOG.debug("requestId={} client-response method={} elapsedMs={} result={}",
            requestId, name, elapsedMillis(startedAt), DebugLogUtil.formatValue(name, result));
      }
      if (LOG.isInfoEnabled() && WriteTraceUtil.shouldTrace(name)) {
        LOG.info("requestId={} trace stage=client-response method={} elapsedMs={} summary={}",
            requestId, name, elapsedMillis(startedAt), WriteTraceUtil.summarizeResult(result));
      }
      return result;
    } catch (Throwable throwable) {
      if (HivePlaceholderNamespace.isPlaceholderNoSuchObject(throwable)
          || SparkPlaceholderNamespace.isSparkPlaceholderNoSuchObject(throwable)) {
        if (LOG.isDebugEnabled()) {
          LOG.debug("requestId={} method={} placeholder not found: {}",
              requestId, name, throwable.getMessage());
        }
        if (throwable instanceof TException) {
          throw throwable;
        }
        throw new RuntimeException(throwable);
      }
      if (throwable instanceof RateLimitExceededException) {
        observation.markThrottled();
      } else {
        observation.markError();
      }
      observation.recordError(throwable);
      long elapsedMs = elapsedMillis(startedAt);
      if (throwable instanceof Error) {
        LOG.error("requestId={} fatal error in method={} elapsedMs={}",
            requestId, name, elapsedMs, throwable);
        throw throwable;
      }
      if (throwable instanceof TException) {
        LOG.warn("requestId={} client-error method={} elapsedMs={} error={}",
            requestId, name, elapsedMs, throwable.toString(), throwable);
        throw throwable;
      }
      if (throwable instanceof RuntimeException) {
        LOG.error("requestId={} unexpected runtime error in method={} elapsedMs={}",
            requestId, name, elapsedMs, throwable);
        if (!acceptsMetaException(method)) {
          throw throwable;
        }
        throw unexpectedProxyMetaException(name, throwable);
      }

      LOG.error("requestId={} unexpected checked error in method={} elapsedMs={}",
          requestId, name, elapsedMs, throwable);
      throw unexpectedProxyMetaException(name, throwable);
    } finally {
      // The thread goes back to a server pool: a throwing metric or audit write must not leave this
      // request's id and observation behind for the next request served on it.
      try {
        observability.metrics().recordRequest(
            observation.method(),
            observation.catalog(),
            observation.backend(),
            observation.status(),
            elapsedSeconds(startedAt));
        emitAuditLog(requestId, observation, elapsedMillis(startedAt));
      } finally {
        RequestContext.REQUEST_ID.remove();
        RequestContext.REQUEST_OBSERVATION.remove();
      }
    }
  }

  @Override
  public void close() throws MetaException {
    // The group resolver flushes the on-disk group cache: it must close even when an earlier
    // component (Ranger cleanup, the purge executor) fails.
    ShutdownSequence shutdown = new ShutdownSequence(LOG)
        .close("routing handler", routingHandler::close)
        .close("synthetic read-lock manager", syntheticReadLockManager::close)
        .close("backend routing controller", backendRoutingController::close);
    if (databaseCacheRefresher != null) {
      shutdown.close("database cache refresher", databaseCacheRefresher::close);
    }
    if (userGroupResolver != null) {
      shutdown.close("user group resolver", userGroupResolver::close);
    }
    Exception failure = shutdown.failure();
    if (failure instanceof MetaException metaException) {
      throw metaException;
    }
    if (failure instanceof RuntimeException runtimeException) {
      throw runtimeException;
    }
    if (failure != null) {
      MetaException wrapped = new MetaException("Failed to close the routing proxy: " + failure);
      wrapped.initCause(failure);
      throw wrapped;
    }
  }

  private static Method extensionMethod(String name, Class<?>... parameterTypes) {
    try {
      return HortonworksFrontendExtension.class.getMethod(name, parameterTypes);
    } catch (NoSuchMethodException e) {
      throw new ExceptionInInitializerError(e);
    }
  }

  private static final class ExtensionMethods {
    static final Method ADD_WRITE_NOTIFICATION_LOG = extensionMethod("addWriteNotificationLog", Object.class);
    static final Method GET_TABLES_EXT = extensionMethod("getTablesExt", Object.class);
    static final Method GET_ALL_MV_FOR_REWRITING = extensionMethod("getAllMaterializedViewObjectsForRewriting");
    static final Method SET_AGGR_STATS_FOR = extensionMethod("set_aggr_stats_for", Object.class);
    static final Method ALTER_TABLE_REQ = extensionMethod("alter_table_req", Object.class);
    static final Method ALTER_PARTITIONS_REQ = extensionMethod("alter_partitions_req", Object.class);
    static final Method TRUNCATE_TABLE_REQ = extensionMethod("truncate_table_req", Object.class);
    static final Method RENAME_PARTITION_REQ = extensionMethod("rename_partition_req", Object.class);
    static final Method GET_TABLE_STATISTICS_REQ = extensionMethod("get_table_statistics_req", Object.class);
    static final Method GET_PARTITIONS_STATISTICS_REQ = extensionMethod("get_partitions_statistics_req", Object.class);
    static final Method ADD_PARTITIONS_REQ = extensionMethod("add_partitions_req", Object.class);
    static final Method ADD_WRITE_NOTIFICATION_LOG_IN_BATCH =
        extensionMethod("add_write_notification_log_in_batch", Object.class);
    static final Method GET_TABLE_REQ = extensionMethod("get_table_req", Object.class);
    static final Method GET_PARTITION_REQ = extensionMethod("get_partition_req", Object.class);
    static final Method GET_PARTITIONS_REQ = extensionMethod("get_partitions_req", Object.class);
    static final Method GET_PARTITIONS_BY_NAMES_REQ = extensionMethod("get_partitions_by_names_req", Object.class);
    static final Method GET_PARTITIONS_BY_FILTER_REQ = extensionMethod("get_partitions_by_filter_req", Object.class);
    static final Method GET_TABLE_OBJECTS_BY_NAME_REQ = extensionMethod("get_table_objects_by_name_req", Object.class);
    static final Method CREATE_TABLE_REQ = extensionMethod("create_table_req", Object.class);
    static final Method DELETE_COLUMN_STATISTICS_REQ = extensionMethod("delete_column_statistics_req", Object.class);
    static final Method GET_ALL_TABLE_CONSTRAINTS = extensionMethod("get_all_table_constraints", Object.class);
    static final Method GET_MAX_ALLOCATED_TABLE_WRITE_ID =
        extensionMethod("get_max_allocated_table_write_id", Object.class);
  }

  @Override
  public Object addWriteNotificationLog(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.ADD_WRITE_NOTIFICATION_LOG, new Object[]{request});
  }

  @Override
  public Object getTablesExt(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.GET_TABLES_EXT, new Object[]{request});
  }

  @Override
  public Object getAllMaterializedViewObjectsForRewriting() throws Throwable {
    return invoke(null, ExtensionMethods.GET_ALL_MV_FOR_REWRITING, new Object[0]);
  }

  @Override
  public Object set_aggr_stats_for(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.SET_AGGR_STATS_FOR, new Object[]{request});
  }

  @Override
  public Object alter_table_req(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.ALTER_TABLE_REQ, new Object[]{request});
  }

  @Override
  public Object alter_partitions_req(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.ALTER_PARTITIONS_REQ, new Object[]{request});
  }

  @Override
  public Object truncate_table_req(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.TRUNCATE_TABLE_REQ, new Object[]{request});
  }

  @Override
  public Object rename_partition_req(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.RENAME_PARTITION_REQ, new Object[]{request});
  }

  @Override
  public Object get_table_statistics_req(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.GET_TABLE_STATISTICS_REQ, new Object[]{request});
  }

  @Override
  public Object get_partitions_statistics_req(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.GET_PARTITIONS_STATISTICS_REQ, new Object[]{request});
  }

  @Override
  public Object add_partitions_req(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.ADD_PARTITIONS_REQ, new Object[]{request});
  }

  @Override
  public Object add_write_notification_log_in_batch(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.ADD_WRITE_NOTIFICATION_LOG_IN_BATCH, new Object[]{request});
  }

  @Override
  public Object get_table_req(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.GET_TABLE_REQ, new Object[]{request});
  }

  @Override
  public Object get_partition_req(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.GET_PARTITION_REQ, new Object[]{request});
  }

  @Override
  public Object get_partitions_req(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.GET_PARTITIONS_REQ, new Object[]{request});
  }

  @Override
  public Object get_partitions_by_names_req(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.GET_PARTITIONS_BY_NAMES_REQ, new Object[]{request});
  }

  @Override
  public Object get_partitions_by_filter_req(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.GET_PARTITIONS_BY_FILTER_REQ, new Object[]{request});
  }

  @Override
  public Object get_table_objects_by_name_req(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.GET_TABLE_OBJECTS_BY_NAME_REQ, new Object[]{request});
  }

  @Override
  public Object create_table_req(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.CREATE_TABLE_REQ, new Object[]{request});
  }

  @Override
  public Object delete_column_statistics_req(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.DELETE_COLUMN_STATISTICS_REQ, new Object[]{request});
  }

  @Override
  public Object get_all_table_constraints(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.GET_ALL_TABLE_CONSTRAINTS, new Object[]{request});
  }

  @Override
  public Object get_max_allocated_table_write_id(Object request) throws Throwable {
    return invoke(null, ExtensionMethods.GET_MAX_ALLOCATED_TABLE_WRITE_ID, new Object[]{request});
  }

  private void emitAuditLog(long requestId, RequestObservation observation, long elapsedMs) {
    if (!AUDIT_LOG.isInfoEnabled()) {
      return;
    }
    Map<String, Object> fields = new LinkedHashMap<>();
    fields.put("event", "hms_proxy_audit");
    fields.put("requestId", requestId);
    fields.put("method", observation.method());
    fields.put("operationClass", observation.operationClass());
    fields.put("catalog", observation.catalog());
    fields.put("backend", observation.backend());
    if (observation.database() != null) {
      fields.put("database", observation.database());
    }
    if (observation.table() != null) {
      fields.put("table", observation.table());
    }
    fields.put("status", observation.status());
    if (observation.error() != null) {
      fields.put("error", observation.error());
    }
    if (observation.accessResult() != null) {
      fields.put("accessResult", observation.accessResult());
      fields.put("rangerPolicyId", observation.rangerPolicyId());
    }
    fields.put("durationMs", elapsedMs);
    fields.put("routed", observation.routed());
    fields.put("fanout", observation.fanout());
    fields.put("fallback", observation.fallback());
    fields.put("defaultCatalogRouted", observation.defaultCatalogRouted());
    String authenticatedUser = ClientRequestContext.authenticatedUser()
        .or(ClientRequestContext::remoteUser)
        .orElse(null);
    String effectiveUser = ClientRequestContext.remoteUser().orElse(null);
    fields.put("remoteAddress", ClientRequestContext.remoteAddress().orElse(null));
    fields.put("authenticatedUser", authenticatedUser);
    if (effectiveUser != null && !effectiveUser.equals(authenticatedUser)) {
      fields.put("effectiveUser", effectiveUser);
    }
    AUDIT_LOG.info(AuditLogUtil.toJson(fields));
  }

  private static boolean acceptsMetaException(Method method) {
    for (Class<?> declared : method.getExceptionTypes()) {
      if (declared.isAssignableFrom(MetaException.class)) {
        return true;
      }
    }
    return false;
  }

  private static MetaException unexpectedProxyMetaException(String methodName, Throwable throwable) {
    MetaException metaException = new MetaException(
        "Proxy internal error in " + methodName + ": " + throwable.getClass().getSimpleName()
            + (throwable.getMessage() == null ? "" : " - " + throwable.getMessage()));
    metaException.initCause(throwable);
    return metaException;
  }

  private static long elapsedMillis(long startedAt) {
    return (System.nanoTime() - startedAt) / 1_000_000L;
  }

  private static double elapsedSeconds(long startedAt) {
    return (System.nanoTime() - startedAt) / 1_000_000_000.0d;
  }

  // --- Package-private helpers used by tests ---

  CatalogRouter.ResolvedNamespace resolveRequestNamespace(String catName, String dbName)
      throws org.apache.hadoop.hive.metastore.api.MetaException {
    return routingHandler.resolveRequestNamespace(catName, dbName);
  }

  static boolean isDefaultBackendGlobalMethod(String methodName) {
    return DefaultBackendRoutingPolicy.routesToDefaultBackend(methodName);
  }

  static boolean isServicePrincipal(String rawPrincipal, SecurityConfig security) {
    if (rawPrincipal == null || rawPrincipal.isBlank()
        || security == null || security.serverPrincipal() == null || security.serverPrincipal().isBlank()) {
      return false;
    }
    String expectedShort = PrincipalUtil.shortUserName(security.serverPrincipal());
    String actualShort = PrincipalUtil.shortUserName(rawPrincipal);
    if (expectedShort == null || !expectedShort.equals(actualShort)) {
      return false;
    }
    String expectedRealm = PrincipalUtil.realm(security.serverPrincipal());
    String actualRealm = PrincipalUtil.realm(rawPrincipal);
    if (expectedRealm != null && actualRealm != null && !expectedRealm.equals(actualRealm)) {
      return false;
    }
    return true;
  }

  static boolean isServicePrincipalUser(String userName, SecurityConfig security) {
    return isServicePrincipal(userName, security);
  }

  static boolean shouldUseCompatibilityFallback(String methodName, Throwable cause) {
    return MetastoreCompatibility.shouldUseFallback(methodName, cause);
  }

  public synchronized void reconfigure(ProxyConfig newConfig) {
    if (routingHandler != null) {
      routingHandler.reconfigure(newConfig);
    }
  }
}
