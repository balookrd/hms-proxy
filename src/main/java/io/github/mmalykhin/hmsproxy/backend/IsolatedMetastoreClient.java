package io.github.mmalykhin.hmsproxy.backend;

import io.github.mmalykhin.hmsproxy.config.ProxyConfig;
import io.github.mmalykhin.hmsproxy.config.server.MetastoreRuntimeProfile;
import io.github.mmalykhin.hmsproxy.observability.BackendKerberosLoginTracker;
import io.github.mmalykhin.hmsproxy.security.KerberosTicketRefresh;
import io.github.mmalykhin.hmsproxy.security.LoginSubjects;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hadoop.conf.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import io.github.mmalykhin.hmsproxy.config.catalog.CatalogConfig;

public final class IsolatedMetastoreClient implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(IsolatedMetastoreClient.class);
  private static final String THRIFT_HMS_CLASS = "org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore";
  private static final String HIVE_METASTORE_CLIENT_CLASS = "org.apache.hadoop.hive.metastore.HiveMetaStoreClient";
  private static final String HIVE_METASTORE_URI_SELECTION_KEY = "hive.metastore.uri.selection";
  private static final String HIVE_METASTORE_URI_SELECTION_SEQUENTIAL = "SEQUENTIAL";
  private static final ClassValue<AtomicBoolean> UGI_CONFIGURED = new ClassValue<>() {
    @Override
    protected AtomicBoolean computeValue(Class<?> type) {
      return new AtomicBoolean(false);
    }
  };
  private static final ClassValue<java.util.concurrent.ConcurrentMap<String, Object>> CHILD_UGI_CACHE =
      new ClassValue<>() {
        @Override
        protected java.util.concurrent.ConcurrentMap<String, Object> computeValue(Class<?> type) {
          return new java.util.concurrent.ConcurrentHashMap<>();
        }
      };

  private final Object client;
  private final IsolatedInvocationBridge bridge;

  private IsolatedMetastoreClient(
      Object client,
      IsolatedInvocationBridge bridge
  ) {
    this.client = client;
    this.bridge = bridge;
  }

  static IsolatedMetastoreClient open(
      ProxyConfig config,
      CatalogConfig catalogConfig,
      MetastoreRuntimeProfile runtimeProfile,
      Configuration conf
  ) throws Exception {
    return open(config, catalogConfig, runtimeProfile, null, conf);
  }

  static IsolatedMetastoreClient open(
      ProxyConfig config,
      CatalogConfig catalogConfig,
      MetastoreRuntimeProfile runtimeProfile,
      ClassLoader classLoader,
      Configuration conf
  ) throws Exception {
    return open(config, catalogConfig, runtimeProfile, classLoader, null, null, null, conf);
  }

  static IsolatedMetastoreClient open(
      ProxyConfig config,
      CatalogConfig catalogConfig,
      MetastoreRuntimeProfile runtimeProfile,
      ClassLoader classLoader,
      String principal,
      String keytab,
      Configuration conf
  ) throws Exception {
    return open(config, catalogConfig, runtimeProfile, classLoader, principal, keytab, null, conf);
  }

  static IsolatedMetastoreClient open(
      ProxyConfig config,
      CatalogConfig catalogConfig,
      MetastoreRuntimeProfile runtimeProfile,
      ClassLoader classLoader,
      String principal,
      String keytab,
      String impersonatedUser,
      Configuration conf
  ) throws Exception {
    return open(config, catalogConfig, runtimeProfile, classLoader, principal, keytab, impersonatedUser, null, conf);
  }

  static IsolatedMetastoreClient open(
      ProxyConfig config,
      CatalogConfig catalogConfig,
      MetastoreRuntimeProfile runtimeProfile,
      ClassLoader classLoader,
      String principal,
      String keytab,
      String impersonatedUser,
      String delegationToken,
      Configuration conf
  ) throws Exception {
    ClassLoader effectiveClassLoader = classLoader == null
        ? newIsolatedClassLoader(config, catalogConfig, runtimeProfile)
        : classLoader;
    Class<?> childConfigurationClass =
        Class.forName("org.apache.hadoop.conf.Configuration", true, effectiveClassLoader);
    Object isolatedConf = withContextClassLoader(effectiveClassLoader, () -> childConfigurationClass.getConstructor(boolean.class)
        .newInstance(false));
    Method setClassLoader = childConfigurationClass.getMethod("setClassLoader", ClassLoader.class);
    setClassLoader.invoke(isolatedConf, effectiveClassLoader);
    Method set = childConfigurationClass.getMethod("set", String.class, String.class);
    for (Map.Entry<String, String> entry : conf) {
      set.invoke(isolatedConf, entry.getKey(), entry.getValue());
    }
    applyHortonworksCompatibilityWorkarounds(isolatedConf, childConfigurationClass, runtimeProfile);
    Class<?> clientClass = Class.forName(HIVE_METASTORE_CLIENT_CLASS, true, effectiveClassLoader);
    Object client = (principal == null || keytab == null) && (delegationToken == null || delegationToken.isBlank())
        ? withContextClassLoader(effectiveClassLoader, () ->
            clientClass.getConstructor(childConfigurationClass).newInstance(isolatedConf))
        : loginAndOpenClient(effectiveClassLoader, clientClass, childConfigurationClass, isolatedConf, principal, keytab, impersonatedUser, delegationToken);
    return attachBridge(client, clientClass, effectiveClassLoader);
  }

  /**
   * Bridges onto the already connected client, closing it when the reflective wiring fails:
   * the caller has no other handle on it yet.
   */
  static IsolatedMetastoreClient attachBridge(
      Object client,
      Class<?> clientClass,
      ClassLoader effectiveClassLoader
  ) throws Exception {
    try {
      Field clientField = clientClass.getDeclaredField("client");
      clientField.setAccessible(true);
      Object thriftClient = clientField.get(client);
      Class<?> ifaceClass = Class.forName(THRIFT_HMS_CLASS + "$Iface", true, effectiveClassLoader);
      return new IsolatedMetastoreClient(
          client, new IsolatedInvocationBridge(effectiveClassLoader, thriftClient, ifaceClass));
    } catch (Throwable t) {
      closeQuietly(client);
      throw t;
    }
  }

  void setUgi(String userName, List<String> groupNames) throws Throwable {
    bridge.setUgi(userName, groupNames);
  }

  Object invoke(java.lang.reflect.Method method, Object[] args) throws Throwable {
    return bridge.invoke(method, args);
  }

  Object invokeByName(String methodName, Class<?>[] parameterTypes, Object[] args) throws Throwable {
    return bridge.invokeByName(methodName, parameterTypes, args);
  }

  @Override
  public void close() throws Exception {
    closeRawClient(client);
  }

  private static void closeRawClient(Object client) throws Exception {
    withContextClassLoader(client.getClass().getClassLoader(), () -> {
      client.getClass().getMethod("close").invoke(client);
      return null;
    });
  }

  private static void closeQuietly(Object client) {
    if (client == null) {
      return;
    }
    try {
      closeRawClient(client);
    } catch (Exception e) {
      LOG.warn("Ignoring failure while closing isolated backend metastore client", e);
    }
  }

  private static <T> T withContextClassLoader(ClassLoader classLoader, ThrowingSupplier<T> supplier) throws Exception {
    Thread thread = Thread.currentThread();
    ClassLoader previous = thread.getContextClassLoader();
    thread.setContextClassLoader(classLoader);
    try {
      return supplier.get();
    } finally {
      thread.setContextClassLoader(previous);
    }
  }

  private static ClassLoader newIsolatedClassLoader(
      ProxyConfig config,
      CatalogConfig catalogConfig,
      MetastoreRuntimeProfile runtimeProfile
  ) throws Exception {
    Path jarPath = MetastoreRuntimeJarResolver.resolveBackendJar(config, catalogConfig, runtimeProfile);
    return MetastoreApiClassLoader.forBackendRuntime(
        jarPath, runtimeProfile, IsolatedMetastoreClient.class.getClassLoader());
  }

  static void applyHortonworksCompatibilityWorkarounds(
      Object isolatedConf,
      Class<?> childConfigurationClass,
      MetastoreRuntimeProfile runtimeProfile
  ) throws ReflectiveOperationException {
    if (!runtimeProfile.isHortonworks()) {
      return;
    }

    Method set = childConfigurationClass.getMethod("set", String.class, String.class);
    set.invoke(isolatedConf, HIVE_METASTORE_URI_SELECTION_KEY, HIVE_METASTORE_URI_SELECTION_SEQUENTIAL);
  }

  private static Object loginAndOpenClient(
      ClassLoader classLoader,
      Class<?> clientClass,
      Class<?> childConfigurationClass,
      Object isolatedConf,
      String principal,
      String keytab,
      String impersonatedUser,
      String delegationToken
  ) throws Exception {
    Class<?> childUgiClass = Class.forName("org.apache.hadoop.security.UserGroupInformation", true, classLoader);
    Method set = childConfigurationClass.getMethod("set", String.class, String.class);
    set.invoke(isolatedConf, "hadoop.security.authentication", "kerberos");
    AtomicBoolean configured = UGI_CONFIGURED.get(childUgiClass);
    if (!configured.get()) {
      synchronized (configured) {
        if (!configured.get()) {
          Method setConfiguration = childUgiClass.getMethod("setConfiguration", childConfigurationClass);
          setConfiguration.invoke(null, isolatedConf);
          configured.set(true);
        }
      }
    }

    if (delegationToken != null && !delegationToken.isBlank()) {
      Class<?> childTokenClass = Class.forName("org.apache.hadoop.security.token.Token", true, classLoader);
      Object childToken = childTokenClass.getConstructor().newInstance();
      Method decodeFromUrlString = childTokenClass.getMethod("decodeFromUrlString", String.class);
      decodeFromUrlString.invoke(childToken, delegationToken);

      Method createRemoteUser = childUgiClass.getMethod("createRemoteUser", String.class);
      Object tokenUgi = createRemoteUser.invoke(null, impersonatedUser);
      Method addToken = childUgiClass.getMethod("addToken", childTokenClass);
      addToken.invoke(tokenUgi, childToken);

      Method get = childConfigurationClass.getMethod("get", String.class);
      String tokenSig = (String) get.invoke(isolatedConf, "hive.metastore.token.signature");
      if (tokenSig == null || tokenSig.isBlank()) {
        tokenSig = (String) get.invoke(isolatedConf, "metastore.token.signature");
      }
      if (tokenSig != null && !tokenSig.isBlank()) {
        Class<?> childTextClass = Class.forName("org.apache.hadoop.io.Text", true, classLoader);
        Object serviceText = childTextClass.getConstructor(String.class).newInstance(tokenSig);
        Object signedToken = childTokenClass.getConstructor(childTokenClass).newInstance(childToken);
        Method setService = childTokenClass.getMethod("setService", childTextClass);
        setService.invoke(signedToken, serviceText);
        addToken.invoke(tokenUgi, signedToken);
      }

      Method doAs = childUgiClass.getMethod("doAs", java.security.PrivilegedExceptionAction.class);
      return doAs.invoke(tokenUgi, (java.security.PrivilegedExceptionAction<Object>) () ->
          withContextClassLoader(classLoader, () ->
              clientClass.getConstructor(childConfigurationClass).newInstance(isolatedConf)));
    }

    Object childUgi = getOrLoginChildUgi(childUgiClass, principal, keytab);
    // The isolated runtime has its own UserGroupInformation class, so health probes track the
    // login subject, which stays a shared JDK type.
    BackendKerberosLoginTracker.processWide().record(principal, LoginSubjects.of(childUgi));
    Method doAs = childUgiClass.getMethod("doAs", java.security.PrivilegedExceptionAction.class);
    return doAs.invoke(childUgi, (java.security.PrivilegedExceptionAction<Object>) () ->
        withContextClassLoader(classLoader, () ->
            clientClass.getConstructor(childConfigurationClass).newInstance(isolatedConf)));
  }

  private static Object getOrLoginChildUgi(Class<?> childUgiClass, String principal, String keytab)
      throws Exception {
    java.util.concurrent.ConcurrentMap<String, Object> cache = CHILD_UGI_CACHE.get(childUgiClass);
    String cacheKey = principal + "\0" + keytab;
    Object existing = cache.get(cacheKey);
    if (existing != null) {
      synchronized (existing) {
        if (cache.get(cacheKey) == existing) {
          try {
            Method checkAndRelogin = childUgiClass.getMethod("checkTGTAndReloginFromKeytab");
            checkAndRelogin.invoke(existing);
            if (!KerberosTicketRefresh.needsRelogin(LoginSubjects.of(existing))) {
              return existing;
            }
            LOG.info("Kerberos TGT for isolated runtime principal '{}' is expiring or expired after "
                + "checkTGTAndReloginFromKeytab; forcing fresh keytab login", principal);
            cache.remove(cacheKey, existing);
          } catch (Exception refreshFailure) {
            cache.remove(cacheKey, existing);
          }
        }
      }
    }
    Method loginUserFromKeytabAndReturnUgi =
        childUgiClass.getMethod("loginUserFromKeytabAndReturnUGI", String.class, String.class);
    Object fresh = loginUserFromKeytabAndReturnUgi.invoke(null, principal, keytab);
    Object race = cache.putIfAbsent(cacheKey, fresh);
    return race != null ? race : fresh;
  }

  @FunctionalInterface
  private interface ThrowingSupplier<T> {
    T get() throws Exception;
  }
}
