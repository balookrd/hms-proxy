package io.github.mmalykhin.hmsproxy.security;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import org.apache.commons.lang3.StringUtils;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.api.ACLProvider;
import org.apache.curator.framework.imps.CuratorFrameworkState;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.framework.state.ConnectionStateListener;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.security.DelegationTokenIdentifier;
import org.apache.hadoop.hive.metastore.security.DelegationTokenStore;
import org.apache.hadoop.hive.metastore.security.HadoopThriftAuthBridge.Server.ServerMode;
import org.apache.hadoop.hive.metastore.security.TokenStoreDelegationTokenSecretManager;
import org.apache.hadoop.hive.metastore.security.ZooKeeperTokenStore;
import org.apache.hadoop.hive.metastore.utils.SecurityUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.security.token.delegation.AbstractDelegationTokenSecretManager.DelegationTokenInformation;
import org.apache.hadoop.security.token.delegation.MetastoreDelegationTokenSupport;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.data.ACL;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Resilient drop-in replacement for Hive's {@link ZooKeeperTokenStore}.
 *
 * <p>Addresses two production failure modes in {@link ZooKeeperTokenStore} under network partitions,
 * periodic ZooKeeper outages, and Kerberos SASL session resets:
 * <ul>
 *   <li>Hive's store only recreates its {@link CuratorFramework} when {@code state == STOPPED}. On
 *       {@code NoAuth}/{@code AuthFailed} or wedged SASL state, Curator stays {@code STARTED} and
 *       fails every call indefinitely until process restart. This store detects auth/session
 *       failures, refreshes JAAS/keytab credentials if needed, and recreates the Curator client
 *       (with a cooldown).</li>
 *   <li>Hive's {@code TokenStoreDelegationTokenSecretManager} holds a monitor lock while calling
 *       into the store, so long Curator retry loops during a ZooKeeper outage pile up worker
 *       threads for minutes. This store enters a short fail-fast window on connectivity loss and
 *       recovers immediately when Curator reports {@code CONNECTED}/{@code RECONNECTED}.</li>
 * </ul>
 */
public class ResilientZooKeeperTokenStore implements DelegationTokenStore {
  private static final Logger LOG = LoggerFactory.getLogger(ResilientZooKeeperTokenStore.class);

  private static final String ZK_SEQ_FORMAT = "%010d";
  private static final String NODE_KEYS = "/keys";
  private static final String NODE_TOKENS = "/tokens";

  private static final String CONNECT_STRING_KEY =
      "hive.cluster.delegation.token.store.zookeeper.connectString";
  private static final String FALLBACK_CONNECT_STRING_KEY =
      "metastore.cluster.delegation.token.store.zookeeper.connectString";
  private static final String ZK_QUORUM_KEY = "hive.zookeeper.quorum";
  private static final String CONNECT_TIMEOUT_KEY =
      "hive.cluster.delegation.token.store.zookeeper.connectTimeoutMillis";
  private static final String SESSION_TIMEOUT_KEY =
      "hive.cluster.delegation.token.store.zookeeper.sessionTimeoutMillis";
  private static final String ZNODE_KEY =
      "hive.cluster.delegation.token.store.zookeeper.znode";
  private static final String DEFAULT_ZNODE = "/hivedelegation";
  private static final String ACL_KEY =
      "hive.cluster.delegation.token.store.zookeeper.acl";

  private static final String METASTORE_PRINCIPAL_KEY = "hive.metastore.kerberos.principal";
  private static final String METASTORE_KEYTAB_KEY = "hive.metastore.kerberos.keytab.file";
  private static final String HS2_PRINCIPAL_KEY = "hive.server2.authentication.kerberos.principal";
  private static final String HS2_KEYTAB_KEY = "hive.server2.authentication.kerberos.keytab";

  private static final int DEFAULT_SESSION_TIMEOUT_MS = 60_000;
  private static final int DEFAULT_BASE_SLEEP_MS = 500;
  private static final int DEFAULT_MAX_RETRIES = 2;
  private static final long DEFAULT_FAIL_FAST_COOLDOWN_MS = 5_000L;
  private static final long DEFAULT_RESET_COOLDOWN_MS = 5_000L;

  @FunctionalInterface
  interface ClientFactory {
    CuratorFramework create(
        String connectString,
        int connectTimeoutMs,
        int sessionTimeoutMs,
        ACLProvider aclProvider);
  }

  @FunctionalInterface
  interface JaasRefresher {
    void refresh(Configuration conf, ServerMode serverMode) throws IOException;
  }

  private final ClientFactory clientFactory;
  private final JaasRefresher jaasRefresher;
  private final LongSupplier clock;
  private final long failFastCooldownMs;
  private final long resetCooldownMs;
  private final Object sessionLock = new Object();
  private final AtomicBoolean closed = new AtomicBoolean(false);

  private Configuration conf;
  private ServerMode serverMode;
  private String zkConnectString;
  private int connectTimeoutMillis;
  private int sessionTimeoutMillis;
  private String rootNode = "";
  private List<ACL> newNodeAcl = Collections.singletonList(
      new ACL(ZooDefs.Perms.ALL, ZooDefs.Ids.AUTH_IDS));

  private final ACLProvider aclDefaultProvider = new ACLProvider() {
    @Override
    public List<ACL> getDefaultAcl() {
      return newNodeAcl;
    }

    @Override
    public List<ACL> getAclForPath(String path) {
      return newNodeAcl;
    }
  };

  private volatile CuratorFramework zkSession;
  private volatile boolean connected;
  private volatile long failFastUntilMs;
  private volatile long lastResetAtMs;
  private ConnectionStateListener stateListener;

  public ResilientZooKeeperTokenStore() {
    this(
        ResilientZooKeeperTokenStore::defaultClient,
        ResilientZooKeeperTokenStore::defaultRefreshJaas,
        System::currentTimeMillis,
        DEFAULT_FAIL_FAST_COOLDOWN_MS,
        DEFAULT_RESET_COOLDOWN_MS);
  }

  ResilientZooKeeperTokenStore(
      ClientFactory clientFactory,
      JaasRefresher jaasRefresher,
      LongSupplier clock,
      long failFastCooldownMs,
      long resetCooldownMs
  ) {
    this.clientFactory = clientFactory;
    this.jaasRefresher = jaasRefresher;
    this.clock = clock;
    this.failFastCooldownMs = failFastCooldownMs;
    this.resetCooldownMs = resetCooldownMs;
  }

  private static CuratorFramework defaultClient(
      String connectString,
      int connectTimeoutMs,
      int sessionTimeoutMs,
      ACLProvider aclProvider
  ) {
    return CuratorFrameworkFactory.builder()
        .connectString(connectString)
        .connectionTimeoutMs(connectTimeoutMs)
        .sessionTimeoutMs(sessionTimeoutMs)
        .aclProvider(aclProvider)
        .retryPolicy(new ExponentialBackoffRetry(DEFAULT_BASE_SLEEP_MS, DEFAULT_MAX_RETRIES))
        .build();
  }

  private static void defaultRefreshJaas(Configuration conf, ServerMode serverMode) throws IOException {
    if (conf == null || serverMode == null) {
      return;
    }
    String principalKey;
    String keytabKey;
    if (serverMode == ServerMode.METASTORE) {
      principalKey = METASTORE_PRINCIPAL_KEY;
      keytabKey = METASTORE_KEYTAB_KEY;
    } else if (serverMode == ServerMode.HIVESERVER2) {
      principalKey = HS2_PRINCIPAL_KEY;
      keytabKey = HS2_KEYTAB_KEY;
    } else {
      return;
    }
    String principal = trimToNull(conf.get(principalKey));
    String keytab = trimToNull(conf.get(keytabKey));
    if (principal == null || keytab == null) {
      return;
    }
    SecurityUtils.setZookeeperClientKerberosJaasConfig(principal, keytab);
    try {
      UserGroupInformation loginUser = UserGroupInformation.getLoginUser();
      if (loginUser != null && loginUser.isFromKeytab()) {
        loginUser.checkTGTAndReloginFromKeytab();
      }
    } catch (IOException e) {
      LOG.warn("Failed to refresh Hadoop TGT for principal {} during ZooKeeperTokenStore recovery",
          principal, e);
    }
  }

  @Override
  public void setConf(Configuration conf) {
    this.conf = conf;
  }

  @Override
  public Configuration getConf() {
    return this.conf;
  }

  @Override
  public void init(Object hmsHandler, ServerMode serverMode) throws TokenStoreException {
    this.serverMode = serverMode;
    this.zkConnectString = firstNonBlank(
        conf, CONNECT_STRING_KEY, FALLBACK_CONNECT_STRING_KEY, ZK_QUORUM_KEY);
    if (zkConnectString == null) {
      throw new IllegalArgumentException(
          "Zookeeper connect string has to be specified through either "
              + CONNECT_STRING_KEY + " or " + ZK_QUORUM_KEY);
    }
    int defaultConnectTimeout = CuratorFrameworkFactory.builder().getConnectionTimeoutMs();
    this.connectTimeoutMillis = conf.getInt(CONNECT_TIMEOUT_KEY, defaultConnectTimeout);
    this.sessionTimeoutMillis = conf.getInt(SESSION_TIMEOUT_KEY, DEFAULT_SESSION_TIMEOUT_MS);

    String aclStr = conf.get(ACL_KEY, null);
    if (StringUtils.isNotBlank(aclStr)) {
      this.newNodeAcl = ZooKeeperTokenStore.parseACLs(aclStr);
    }

    this.rootNode = conf.get(ZNODE_KEY, DEFAULT_ZNODE) + serverMode;
    try {
      jaasRefresher.refresh(conf, serverMode);
    } catch (IOException e) {
      throw new TokenStoreException(
          "Error setting up JAAS configuration for zookeeper client: " + e.getMessage(), e);
    }

    initClientAndPaths();
  }

  private void initClientAndPaths() throws TokenStoreException {
    ensureSession();
    ensurePath(rootNode + NODE_KEYS, newNodeAcl);
    ensurePath(rootNode + NODE_TOKENS, newNodeAcl);
  }

  private CuratorFramework ensureSession() throws TokenStoreException {
    if (closed.get()) {
      throw new TokenStoreException("ZooKeeper delegation token store is closed",
          new IllegalStateException("Store is closed"));
    }
    CuratorFramework current = zkSession;
    if (current != null && current.getState() != CuratorFrameworkState.STOPPED) {
      return current;
    }
    synchronized (sessionLock) {
      if (closed.get()) {
        throw new TokenStoreException("ZooKeeper delegation token store is closed",
            new IllegalStateException("Store is closed"));
      }
      current = zkSession;
      if (current == null || current.getState() == CuratorFrameworkState.STOPPED) {
        startNewSessionLocked();
      }
      return zkSession;
    }
  }

  private void startNewSessionLocked() {
    CuratorFramework client = clientFactory.create(
        zkConnectString, connectTimeoutMillis, sessionTimeoutMillis, aclDefaultProvider);
    ConnectionStateListener listener = (c, newState) -> handleConnectionState(c, newState);
    client.getConnectionStateListenable().addListener(listener);
    this.stateListener = listener;
    this.connected = false;
    this.zkSession = client;
    client.start();
    try {
      // Wait briefly so the initial operation does not immediately trip fail-fast on startup.
      if (client.blockUntilConnected(Math.min(connectTimeoutMillis, 5_000), TimeUnit.MILLISECONDS)) {
        this.connected = true;
        this.failFastUntilMs = 0L;
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private void handleConnectionState(CuratorFramework client, ConnectionState newState) {
    if (client != zkSession || closed.get()) {
      return;
    }
    if (newState == ConnectionState.CONNECTED || newState == ConnectionState.RECONNECTED) {
      this.connected = true;
      this.failFastUntilMs = 0L;
      LOG.info("ZooKeeper delegation token store connection state changed to {}", newState);
    } else if (newState == ConnectionState.SUSPENDED || newState == ConnectionState.LOST) {
      this.connected = false;
      this.failFastUntilMs = clock.getAsLong() + failFastCooldownMs;
      LOG.warn("ZooKeeper delegation token store connection state changed to {} (fail-fast for {} ms)",
          newState, failFastCooldownMs);
    }
  }

  public void ensurePath(String path, List<ACL> acl) throws TokenStoreException {
    execute("Error creating path " + path, client -> {
      try {
        String created = client.create()
            .creatingParentsIfNeeded()
            .withMode(CreateMode.PERSISTENT)
            .withACL(acl)
            .forPath(path);
        LOG.info("Created path: {}", created);
      } catch (KeeperException.NodeExistsException ignored) {
        // Already exists
      }
      return null;
    });
  }

  @Override
  public int addMasterKey(String s) throws TokenStoreException {
    String keysPath = rootNode + NODE_KEYS + "/";
    String newNode = execute("Error creating new node with path " + keysPath, client ->
        client.create()
            .withMode(CreateMode.PERSISTENT_SEQUENTIAL)
            .withACL(newNodeAcl)
            .forPath(keysPath, s.getBytes()));
    LOG.info("Added key {}", newNode);
    return getSeq(newNode);
  }

  @Override
  public void updateMasterKey(int keySeq, String s) throws TokenStoreException {
    String keyPath = rootNode + NODE_KEYS + "/" + String.format(ZK_SEQ_FORMAT, keySeq);
    execute("Error setting data in " + keyPath, client -> {
      client.setData().forPath(keyPath, s.getBytes());
      return null;
    });
  }

  @Override
  public boolean removeMasterKey(int keySeq) {
    String keyPath = rootNode + NODE_KEYS + "/" + String.format(ZK_SEQ_FORMAT, keySeq);
    try {
      zkDelete(keyPath);
      return true;
    } catch (TokenStoreException e) {
      LOG.warn("Failed to remove delegation-token master key {} from {}", keySeq, keyPath, e);
      return false;
    }
  }

  @Override
  public String[] getMasterKeys() throws TokenStoreException {
    Map<Integer, byte[]> allKeys = getAllKeys();
    String[] result = new String[allKeys.size()];
    int i = 0;
    for (byte[] keyBytes : allKeys.values()) {
      result[i++] = new String(keyBytes);
    }
    return result;
  }

  private Map<Integer, byte[]> getAllKeys() throws TokenStoreException {
    String masterKeyPath = rootNode + NODE_KEYS;
    List<String> nodes = zkGetChildren(masterKeyPath);
    Map<Integer, byte[]> allKeys = new HashMap<>();
    for (String node : nodes) {
      String nodePath = masterKeyPath + "/" + node;
      byte[] data = zkGetData(nodePath);
      if (data != null) {
        allKeys.put(getSeq(node), data);
      }
    }
    return allKeys;
  }

  @Override
  public boolean addToken(
      DelegationTokenIdentifier tokenIdentifier,
      DelegationTokenInformation token
  ) throws TokenStoreException {
    byte[] tokenBytes = MetastoreDelegationTokenSupport.encodeDelegationTokenInformation(token);
    String tokenPath = getTokenPath(tokenIdentifier);
    String created = execute("Error creating new node with path " + tokenPath, client ->
        client.create()
            .withMode(CreateMode.PERSISTENT)
            .withACL(newNodeAcl)
            .forPath(tokenPath, tokenBytes));
    LOG.info("Added token: {}", created);
    return true;
  }

  @Override
  public DelegationTokenInformation getToken(DelegationTokenIdentifier tokenIdentifier)
      throws TokenStoreException {
    byte[] data = zkGetData(getTokenPath(tokenIdentifier));
    if (data == null) {
      return null;
    }
    try {
      return MetastoreDelegationTokenSupport.decodeDelegationTokenInformation(data);
    } catch (IOException e) {
      throw new TokenStoreException("Error decoding delegation token", e);
    }
  }

  @Override
  public boolean removeToken(DelegationTokenIdentifier tokenIdentifier) throws TokenStoreException {
    zkDelete(getTokenPath(tokenIdentifier));
    return true;
  }

  @Override
  public List<DelegationTokenIdentifier> getAllDelegationTokenIdentifiers()
      throws TokenStoreException {
    String tokensPath = rootNode + NODE_TOKENS;
    List<String> nodes = zkGetChildren(tokensPath);
    List<DelegationTokenIdentifier> result = new ArrayList<>(nodes.size());
    for (String node : nodes) {
      DelegationTokenIdentifier id = new DelegationTokenIdentifier();
      try {
        TokenStoreDelegationTokenSecretManager.decodeWritable(id, node);
        result.add(id);
      } catch (Exception e) {
        LOG.warn("Failed to decode token '{}'", node, e);
      }
    }
    return result;
  }

  private List<String> zkGetChildren(String path) throws TokenStoreException {
    return execute("Error getting children for " + path, client ->
        client.getChildren().forPath(path));
  }

  private byte[] zkGetData(String fullPath) throws TokenStoreException {
    return execute("Error getting data for " + fullPath, client -> {
      try {
        return client.getData().forPath(fullPath);
      } catch (KeeperException.NoNodeException e) {
        return null;
      }
    });
  }

  private void zkDelete(String path) throws TokenStoreException {
    execute("Error deleting " + path, client -> {
      try {
        client.delete().forPath(path);
      } catch (KeeperException.NoNodeException ignored) {
        // Already deleted
      }
      return null;
    });
  }

  private String getTokenPath(DelegationTokenIdentifier tokenIdentifier) throws TokenStoreException {
    try {
      return rootNode + NODE_TOKENS + "/"
          + TokenStoreDelegationTokenSecretManager.encodeWritable(tokenIdentifier);
    } catch (IOException e) {
      throw new TokenStoreException("Failed to encode token identifier", e);
    }
  }

  private int getSeq(String path) {
    String[] pathComps = path.split("/");
    return Integer.parseInt(pathComps[pathComps.length - 1]);
  }

  @FunctionalInterface
  private interface ZkOp<T> {
    T run(CuratorFramework client) throws Exception;
  }

  private <T> T execute(String errorPrefix, ZkOp<T> op) throws TokenStoreException {
    long nowMs = clock.getAsLong();
    if (!connected && nowMs < failFastUntilMs) {
      throw new TokenStoreException(
          errorPrefix + ": ZooKeeper delegation token store temporarily unavailable (fail-fast)",
          new IllegalStateException("ZooKeeper delegation token store temporarily unavailable (fail-fast)"));
    }
    CuratorFramework client = ensureSession();
    try {
      T result = op.run(client);
      this.connected = true;
      this.failFastUntilMs = 0L;
      return result;
    } catch (Exception e) {
      if (e instanceof InterruptedException) {
        Thread.currentThread().interrupt();
      }
      if (isSessionResetRequired(e)) {
        LOG.warn("{}: ZooKeeper session/auth failure ({}), resetting Curator client",
            errorPrefix, e.toString());
        resetSessionIfCooldownElapsed(client);
      } else if (isConnectivityFailure(e)) {
        this.connected = false;
        this.failFastUntilMs = clock.getAsLong() + failFastCooldownMs;
      }
      if (e instanceof TokenStoreException tse) {
        throw tse;
      }
      throw new TokenStoreException(errorPrefix, e);
    }
  }

  private void resetSessionIfCooldownElapsed(CuratorFramework failedClient) {
    synchronized (sessionLock) {
      if (closed.get() || zkSession != failedClient) {
        return;
      }
      long nowMs = clock.getAsLong();
      if (lastResetAtMs != 0L && nowMs - lastResetAtMs < resetCooldownMs) {
        return;
      }
      lastResetAtMs = nowMs;
      closeClientQuietly(failedClient, stateListener);
      this.zkSession = null;
      this.stateListener = null;
      this.connected = false;
      this.failFastUntilMs = 0L;
      try {
        jaasRefresher.refresh(conf, serverMode);
      } catch (IOException e) {
        LOG.warn("Failed to refresh ZooKeeper JAAS configuration during session reset", e);
      }
      startNewSessionLocked();
    }
  }

  static boolean isSessionResetRequired(Throwable error) {
    Throwable current = error;
    while (current != null) {
      if (current instanceof KeeperException.NoAuthException
          || current instanceof KeeperException.AuthFailedException
          || current instanceof KeeperException.SessionExpiredException
          || current instanceof IllegalStateException) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }

  static boolean isConnectivityFailure(Throwable error) {
    Throwable current = error;
    while (current != null) {
      if (current instanceof KeeperException.ConnectionLossException
          || current instanceof KeeperException.OperationTimeoutException
          || current instanceof IOException) {
        return true;
      }
      current = current.getCause();
    }
    return false;
  }

  private static void closeClientQuietly(CuratorFramework client, ConnectionStateListener listener) {
    if (client == null) {
      return;
    }
    if (listener != null) {
      try {
        client.getConnectionStateListenable().removeListener(listener);
      } catch (RuntimeException ignored) {
      }
    }
    try {
      client.close();
    } catch (RuntimeException e) {
      LOG.warn("Ignoring error while closing ZooKeeper delegation token store client", e);
    }
  }

  private static String firstNonBlank(Configuration conf, String... keys) {
    if (conf == null) {
      return null;
    }
    for (String key : keys) {
      String value = trimToNull(conf.get(key));
      if (value != null) {
        return value;
      }
    }
    return null;
  }

  private static String trimToNull(String value) {
    if (value == null) {
      return null;
    }
    String trimmed = value.trim();
    return trimmed.isEmpty() ? null : trimmed;
  }

  @Override
  public void close() throws IOException {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    synchronized (sessionLock) {
      closeClientQuietly(zkSession, stateListener);
      zkSession = null;
      stateListener = null;
      connected = false;
    }
  }

  boolean isConnected() {
    return connected;
  }

  CuratorFramework currentSession() {
    return zkSession;
  }
}
