package io.github.mmalykhin.hmsproxy.security;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.api.CreateBuilder;
import org.apache.curator.framework.api.ProtectACLCreateModePathAndBytesable;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.curator.test.TestingServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.metastore.security.DelegationTokenIdentifier;
import org.apache.hadoop.hive.metastore.security.DelegationTokenStore.TokenStoreException;
import org.apache.hadoop.hive.metastore.security.HadoopThriftAuthBridge.Server.ServerMode;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.security.token.delegation.AbstractDelegationTokenSecretManager.DelegationTokenInformation;
import org.apache.zookeeper.KeeperException;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;

public class ResilientZooKeeperTokenStoreTest {

  private static TestingServer startTestingServerOrSkip() {
    try {
      return new TestingServer(true);
    } catch (Throwable t) {
      Assume.assumeNoException("ZooKeeper TestingServer unavailable in this environment", t);
      return null;
    }
  }

  private static Configuration zkConf(String connectString, String znode) {
    Configuration conf = new Configuration(false);
    conf.set("hive.cluster.delegation.token.store.zookeeper.connectString", connectString);
    conf.set("hive.cluster.delegation.token.store.zookeeper.znode", znode);
    conf.set("hive.cluster.delegation.token.store.zookeeper.acl", "world:anyone:cdrwa");
    return conf;
  }

  @Test
  public void crudOperationsWorkAndMatchExpectedPaths() throws Exception {
    try (TestingServer server = startTestingServerOrSkip()) {
      ResilientZooKeeperTokenStore store = new ResilientZooKeeperTokenStore();
      store.setConf(zkConf(server.getConnectString(), "/hive/tokens-crud/"));
      store.init(null, ServerMode.METASTORE);

      try {
        int keyId = store.addMasterKey("master-key-v1");
        Assert.assertEquals(0, keyId);
        Assert.assertArrayEquals(new String[] {"master-key-v1"}, store.getMasterKeys());

        store.updateMasterKey(keyId, "master-key-v2");
        Assert.assertArrayEquals(new String[] {"master-key-v2"}, store.getMasterKeys());

        DelegationTokenIdentifier id = new DelegationTokenIdentifier(
            new Text("alice@EXAMPLE.COM"),
            new Text("hive"),
            new Text("alice@EXAMPLE.COM"));
        id.setMasterKeyId(keyId);
        id.setSequenceNumber(42);
        DelegationTokenInformation info = new DelegationTokenInformation(123_456L, new byte[] {1, 2, 3, 4});

        Assert.assertTrue(store.addToken(id, info));
        DelegationTokenInformation loaded = store.getToken(id);
        Assert.assertNotNull(loaded);
        Assert.assertEquals(123_456L, loaded.getRenewDate());
        Assert.assertEquals(
            LocalDelegationTokenStore.encodeDelegationTokenInformation(info),
            LocalDelegationTokenStore.encodeDelegationTokenInformation(loaded));

        List<DelegationTokenIdentifier> allIds = store.getAllDelegationTokenIdentifiers();
        Assert.assertEquals(1, allIds.size());
        Assert.assertEquals(42, allIds.get(0).getSequenceNumber());

        Assert.assertTrue(store.removeToken(id));
        Assert.assertNull(store.getToken(id));
        Assert.assertTrue(store.removeMasterKey(keyId));
        Assert.assertEquals(0, store.getMasterKeys().length);
      } finally {
        store.close();
      }
    }
  }

  @Test
  public void resetsSessionAndRefreshesJaasOnNoAuthFailure() throws Exception {
    try (TestingServer server = startTestingServerOrSkip()) {
      AtomicInteger clientCreations = new AtomicInteger();
      AtomicInteger jaasRefreshes = new AtomicInteger();
      AtomicLong clock = new AtomicLong(10_000L);

      ResilientZooKeeperTokenStore store = new ResilientZooKeeperTokenStore(
          (connectString, connectTimeoutMs, sessionTimeoutMs, aclProvider) -> {
            int attempt = clientCreations.incrementAndGet();
            CuratorFramework real = CuratorFrameworkFactory.builder()
                .connectString(connectString)
                .connectionTimeoutMs(connectTimeoutMs)
                .sessionTimeoutMs(sessionTimeoutMs)
                .aclProvider(aclProvider)
                .retryPolicy(new ExponentialBackoffRetry(50, 1))
                .build();
            if (attempt == 1) {
              return wrapClientToFailTokenCreateWithNoAuth(real);
            }
            return real;
          },
          (conf, mode) -> jaasRefreshes.incrementAndGet(),
          clock::get,
          5_000L,
          1_000L);

      store.setConf(zkConf(server.getConnectString(), "/hive/tokens-noauth/"));
      store.init(null, ServerMode.METASTORE);
      try {
        Assert.assertEquals(1, clientCreations.get());
        Assert.assertEquals(1, jaasRefreshes.get());

        DelegationTokenIdentifier id = new DelegationTokenIdentifier(
            new Text("bob@EXAMPLE.COM"),
            new Text("hive"),
            new Text("bob@EXAMPLE.COM"));
        id.setSequenceNumber(7);
        DelegationTokenInformation info = new DelegationTokenInformation(999L, new byte[] {9, 8, 7});

        // First call hits NoAuth on the wedged client, triggering session reset + JAAS refresh.
        try {
          store.addToken(id, info);
          Assert.fail("Expected TokenStoreException on NoAuth");
        } catch (TokenStoreException expected) {
          Assert.assertTrue(ResilientZooKeeperTokenStore.isSessionResetRequired(expected));
        }

        Assert.assertEquals(2, clientCreations.get());
        Assert.assertEquals(2, jaasRefreshes.get());

        // Subsequent call uses the freshly created session and succeeds.
        Assert.assertTrue(store.addToken(id, info));
        Assert.assertNotNull(store.getToken(id));
      } finally {
        store.close();
      }
    }
  }

  @Test
  public void failsFastWhenDisconnectedAndRecoversWhenCooldownExpires() throws Exception {
    try (TestingServer server = startTestingServerOrSkip()) {
      AtomicLong clock = new AtomicLong(100_000L);
      ResilientZooKeeperTokenStore store = new ResilientZooKeeperTokenStore(
          (connectString, connectTimeoutMs, sessionTimeoutMs, aclProvider) ->
              CuratorFrameworkFactory.builder()
                  .connectString(connectString)
                  .connectionTimeoutMs(1_000)
                  .sessionTimeoutMs(5_000)
                  .aclProvider(aclProvider)
                  .retryPolicy(new ExponentialBackoffRetry(50, 1))
                  .build(),
          (conf, mode) -> {},
          clock::get,
          5_000L,
          1_000L);

      store.setConf(zkConf(server.getConnectString(), "/hive/tokens-failfast/"));
      store.init(null, ServerMode.METASTORE);

      try {
        // Stop ZK to force ConnectionLoss on the next operation.
        server.stop();

        DelegationTokenIdentifier id1 = new DelegationTokenIdentifier(
            new Text("user1@EXAMPLE.COM"), new Text("hive"), new Text("user1@EXAMPLE.COM"));
        id1.setSequenceNumber(1);
        DelegationTokenInformation info = new DelegationTokenInformation(1000L, new byte[] {1});

        try {
          store.addToken(id1, info);
          Assert.fail("Expected TokenStoreException when ZooKeeper is stopped");
        } catch (TokenStoreException expected) {
          // Expected connectivity failure
        }

        // Within fail-fast window, calls fail immediately without hitting Curator retry loops.
        long startNs = System.nanoTime();
        try {
          store.addToken(id1, info);
          Assert.fail("Expected fail-fast TokenStoreException");
        } catch (TokenStoreException expected) {
          Assert.assertTrue("Unexpected message: " + expected.getMessage(),
              expected.getMessage().contains("fail-fast"));
        }
        long elapsedMs = (System.nanoTime() - startNs) / 1_000_000L;
        Assert.assertTrue("Fail-fast took too long: " + elapsedMs + "ms", elapsedMs < 500L);

        // Restart ZK and advance clock past fail-fast cooldown -> recovers cleanly.
        server.restart();
        clock.addAndGet(6_000L);

        Assert.assertTrue(store.addToken(id1, info));
        Assert.assertNotNull(store.getToken(id1));
      } finally {
        store.close();
      }
    }
  }

  private static CuratorFramework wrapClientToFailTokenCreateWithNoAuth(CuratorFramework delegate) {
    return (CuratorFramework) Proxy.newProxyInstance(
        CuratorFramework.class.getClassLoader(),
        new Class<?>[] {CuratorFramework.class},
        (proxy, method, args) -> {
          if ("create".equals(method.getName())) {
            CreateBuilder realBuilder = delegate.create();
            return wrapCreateBuilder(realBuilder);
          }
          return method.invoke(delegate, args);
        });
  }

  private static CreateBuilder wrapCreateBuilder(CreateBuilder delegate) {
    return (CreateBuilder) Proxy.newProxyInstance(
        CreateBuilder.class.getClassLoader(),
        new Class<?>[] {CreateBuilder.class},
        (proxy, method, args) -> {
          Object result = method.invoke(delegate, args);
          if ("withACL".equals(method.getName()) || "withMode".equals(method.getName())) {
            return wrapAclBuilder(result);
          }
          return result;
        });
  }

  private static Object wrapAclBuilder(Object delegate) {
    return Proxy.newProxyInstance(
        ResilientZooKeeperTokenStoreTest.class.getClassLoader(),
        new Class<?>[] {ProtectACLCreateModePathAndBytesable.class},
        (proxy, method, args) -> {
          if ("forPath".equals(method.getName()) && args != null && args.length == 2
              && args[0] instanceof String path && path.contains("/tokens/")) {
            throw new KeeperException.NoAuthException();
          }
          Object result = method.invoke(delegate, args);
          if ("withACL".equals(method.getName()) || "withMode".equals(method.getName())) {
            return wrapAclBuilder(result);
          }
          return result;
        });
  }
}
