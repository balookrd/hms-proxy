package io.github.mmalykhin.hmsproxy.app;

import io.github.mmalykhin.hmsproxy.config.ProxyConfig;
import io.github.mmalykhin.hmsproxy.config.management.ManagementConfig;
import io.github.mmalykhin.hmsproxy.config.security.GroupDiskCacheConfig;
import io.github.mmalykhin.hmsproxy.config.security.SecurityConfig;
import io.github.mmalykhin.hmsproxy.config.security.SecurityMode;
import io.github.mmalykhin.hmsproxy.config.server.ServerConfig;
import io.github.mmalykhin.hmsproxy.config.syntheticlock.SyntheticReadLockStoreConfig;
import io.github.mmalykhin.hmsproxy.config.syntheticlock.SyntheticReadLockStoreMode;
import io.github.mmalykhin.hmsproxy.observability.PrometheusMetrics;
import io.github.mmalykhin.hmsproxy.observability.ProxyObservability;
import io.github.mmalykhin.hmsproxy.routing.CatalogRouter;
import io.github.mmalykhin.hmsproxy.security.groups.GroupDiskCache;
import io.github.mmalykhin.hmsproxy.security.groups.UserGroupResolver;
import java.io.File;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadPoolExecutor;
import org.junit.Assert;
import org.junit.Test;

public class ManagementHttpServerTest {
  @Test
  public void servesEveryEndpointFromADedicatedThreadPool() throws Exception {
    int port = freePort();
    ProxyConfig config = config(port, ManagementConfig.DEFAULT_READINESS_CACHE_MS);
    try (CatalogRouter router = CatalogRouter.open(config);
         ManagementHttpServer server = ManagementHttpServer.open(
             config, router, new ProxyObservability(config))) {
      Assert.assertNotNull(server);

      // The built-in default (setExecutor(null)) serves every context from one dispatcher thread,
      // so a blocked /readyz would also stall liveness and metrics.
      ThreadPoolExecutor executor = (ThreadPoolExecutor) server.httpExecutor();
      Assert.assertEquals(ManagementConfig.DEFAULT_THREADS, executor.getCorePoolSize());
      Assert.assertTrue("liveness and metrics need a thread while /readyz probes",
          executor.getCorePoolSize() > 1);

      Assert.assertTrue(get(port, "/healthz").contains("\"alive\":true"));
      Assert.assertTrue(get(port, "/metrics").contains("hms_proxy_requests_total"));

      String readyz = get(port, "/readyz");
      Assert.assertTrue(readyz, readyz.contains("\"status\":\"ready\""));
      Assert.assertTrue(readyz, readyz.contains("\"probeAgeMs\":"));
    }
  }

  @Test
  public void headRequestsMatchGetStatusOnEveryEndpoint() throws Exception {
    int port = freePort();
    ProxyConfig config = config(port, ManagementConfig.DEFAULT_READINESS_CACHE_MS);
    try (CatalogRouter router = CatalogRouter.open(config);
         ManagementHttpServer server = ManagementHttpServer.open(
             config, router, new ProxyObservability(config))) {
      Assert.assertNotNull(server);

      // This is an end-to-end sanity check that a health checker's actual HEAD request gets a
      // response with no exception, not the regression guard for the HEAD "stream closed" bug:
      // the client-visible status here is identical whether or not the shared
      // HttpResponseWriter's HEAD guard exists, so this test cannot fail if that guard is
      // removed. HttpResponseWriterTest asserts the (status, contentLength) pair and body bytes
      // the helper actually sends and is the test that fails in that case.
      for (String path : new String[] {"/healthz", "/metrics", "/readyz"}) {
        int getStatus = statusOf(port, path, "GET");
        int headStatus = statusOf(port, path, "HEAD");
        Assert.assertEquals("HEAD status must match GET status for " + path, getStatus, headStatus);
      }
    }
  }

  @Test
  public void readinessProbesAreReusedBetweenScrapes() throws Exception {
    int port = freePort();
    ProxyConfig config = config(port, 60_000L);
    try (CatalogRouter router = CatalogRouter.open(config);
         ManagementHttpServer server = ManagementHttpServer.open(
             config, router, new ProxyObservability(config))) {
      Assert.assertNotNull(server);

      long firstAge = probeAge(get(port, "/readyz"));
      Thread.sleep(60L);
      long secondAge = probeAge(get(port, "/readyz"));

      Assert.assertTrue("second scrape must reuse the first probe result, got probeAgeMs="
          + secondAge, secondAge >= firstAge + 50L);
    }
  }

  @Test
  public void zeroCacheProbesOnEveryScrape() throws Exception {
    int port = freePort();
    ProxyConfig config = config(port, 0L);
    try (CatalogRouter router = CatalogRouter.open(config);
         ManagementHttpServer server = ManagementHttpServer.open(
             config, router, new ProxyObservability(config))) {
      Assert.assertNotNull(server);

      Assert.assertTrue(probeAge(get(port, "/readyz")) < 20L);
      Thread.sleep(60L);
      long secondAge = probeAge(get(port, "/readyz"));
      Assert.assertTrue("cache disabled must re-probe, got probeAgeMs=" + secondAge, secondAge < 20L);
    }
  }

  @Test
  public void rejectsNonReadMethodsWith405AndAllowHeader() throws Exception {
    int port = freePort();
    ProxyConfig config = config(port, ManagementConfig.DEFAULT_READINESS_CACHE_MS);
    try (CatalogRouter router = CatalogRouter.open(config);
         ManagementHttpServer server = ManagementHttpServer.open(
             config, router, new ProxyObservability(config))) {
      Assert.assertNotNull(server);
      for (String path : new String[] {"/healthz", "/metrics", "/readyz"}) {
        for (String method : new String[] {"POST", "DELETE"}) {
          HttpURLConnection connection =
              (HttpURLConnection) URI.create("http://127.0.0.1:" + port + path).toURL().openConnection();
          connection.setRequestMethod(method);
          connection.setConnectTimeout(5_000);
          connection.setReadTimeout(10_000);
          try {
            Assert.assertEquals(405, connection.getResponseCode());
            Assert.assertEquals("GET, HEAD", connection.getHeaderField("Allow"));
          } finally {
            connection.disconnect();
          }
        }
      }
    }
  }

  @Test
  public void enforcesAllowedClientIpsOnManagementEndpoints() throws Exception {
    int allowedPort = freePort();
    ProxyConfig allowLoopback = config(
        allowedPort, ManagementConfig.DEFAULT_READINESS_CACHE_MS, List.of("127.0.0.1/32"));
    try (CatalogRouter router = CatalogRouter.open(allowLoopback);
         ManagementHttpServer server = ManagementHttpServer.open(
             allowLoopback, router, new ProxyObservability(allowLoopback))) {
      Assert.assertEquals(200, statusOf(allowedPort, "/healthz", "GET"));
    }

    int deniedPort = freePort();
    ProxyConfig denyLoopback = config(
        deniedPort, ManagementConfig.DEFAULT_READINESS_CACHE_MS, List.of("10.0.0.0/8"));
    try (CatalogRouter router = CatalogRouter.open(denyLoopback);
         ManagementHttpServer server = ManagementHttpServer.open(
             denyLoopback, router, new ProxyObservability(denyLoopback))) {
      for (String path : new String[] {"/healthz", "/metrics", "/readyz"}) {
        Assert.assertEquals("expected 403 for " + path, 403, statusOf(deniedPort, path, "GET"));
      }
    }
  }

  private static long probeAge(String readyz) {
    String field = "\"probeAgeMs\":";
    int start = readyz.indexOf(field);
    Assert.assertTrue(readyz, start >= 0);
    int from = start + field.length();
    return Long.parseLong(readyz.substring(from, readyz.indexOf(',', from)));
  }

  private static int statusOf(int port, String path, String method) throws Exception {
    HttpURLConnection connection =
        (HttpURLConnection) URI.create("http://127.0.0.1:" + port + path).toURL().openConnection();
    connection.setRequestMethod(method);
    connection.setConnectTimeout(5_000);
    connection.setReadTimeout(10_000);
    try {
      return connection.getResponseCode();
    } finally {
      connection.disconnect();
    }
  }

  @Test
  public void invalidatesGroupCacheViaAdminPostEndpoint() throws Exception {
    int port = freePort();
    ProxyConfig config = config(port, ManagementConfig.DEFAULT_READINESS_CACHE_MS);
    File cacheFile = Files.createTempFile("hms-proxy-mgmt-groups-", ".json").toFile();
    cacheFile.deleteOnExit();
    GroupDiskCacheConfig cacheConfig = new GroupDiskCacheConfig(
        true, cacheFile.getAbsolutePath(), 300L, 0L, false);
    try (GroupDiskCache diskCache = new GroupDiskCache(cacheConfig, new PrometheusMetrics());
         UserGroupResolver resolver = new UserGroupResolver(diskCache);
         CatalogRouter router = CatalogRouter.open(config);
         ManagementHttpServer server = ManagementHttpServer.open(
             config, router, new ProxyObservability(config), resolver)) {
      diskCache.put("alice", List.of("g1"));
      diskCache.put("bob", List.of("g2"));

      // GET must be rejected with 405 and Allow: POST
      HttpURLConnection getConn = (HttpURLConnection) URI.create(
          "http://127.0.0.1:" + port + "/admin/groups/invalidate?user=alice").toURL().openConnection();
      getConn.setRequestMethod("GET");
      try {
        Assert.assertEquals(405, getConn.getResponseCode());
        Assert.assertEquals("POST", getConn.getHeaderField("Allow"));
      } finally {
        getConn.disconnect();
      }

      // POST with ?user=alice invalidates only alice
      String userResp = post(port, "/admin/groups/invalidate?user=alice");
      Assert.assertTrue(userResp, userResp.contains("\"scope\":\"user\""));
      Assert.assertTrue(userResp, userResp.contains("\"user\":\"alice\""));
      Assert.assertTrue(userResp, userResp.contains("\"removedEntries\":1"));
      Assert.assertTrue(diskCache.get("alice").isEmpty());
      Assert.assertTrue(diskCache.get("bob").isPresent());

      // POST without ?user invalidates all remaining entries
      String allResp = post(port, "/admin/groups/invalidate");
      Assert.assertTrue(allResp, allResp.contains("\"scope\":\"all\""));
      Assert.assertTrue(allResp, allResp.contains("\"removedEntries\":1"));
      Assert.assertEquals(0, diskCache.size());
    }
  }

  private static String post(int port, String path) throws Exception {
    HttpURLConnection connection =
        (HttpURLConnection) URI.create("http://127.0.0.1:" + port + path).toURL().openConnection();
    connection.setRequestMethod("POST");
    connection.setConnectTimeout(5_000);
    connection.setReadTimeout(10_000);
    try (InputStream input = connection.getInputStream()) {
      Assert.assertEquals(200, connection.getResponseCode());
      return new String(input.readAllBytes(), StandardCharsets.UTF_8);
    } finally {
      connection.disconnect();
    }
  }

  private static String get(int port, String path) throws Exception {
    HttpURLConnection connection =
        (HttpURLConnection) URI.create("http://127.0.0.1:" + port + path).toURL().openConnection();
    connection.setConnectTimeout(5_000);
    connection.setReadTimeout(10_000);
    try (InputStream input = connection.getInputStream()) {
      return new String(input.readAllBytes(), StandardCharsets.UTF_8);
    } finally {
      connection.disconnect();
    }
  }

  private static int freePort() throws Exception {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }

  private static ProxyConfig config(int managementPort, long readinessCacheMs) {
    return config(managementPort, readinessCacheMs, List.of());
  }

  private static ProxyConfig config(
      int managementPort,
      long readinessCacheMs,
      List<String> allowedClientIps
  ) {
    return ProxyConfig.builder()
        .server(new ServerConfig("test", "127.0.0.1", 9083, 1, 4))
        .security(new SecurityConfig(SecurityMode.NONE, null, null, null, null, false, Map.of()))
        .catalogDbSeparator("__")
        .defaultCatalog("catalog1")
        .catalogs(Map.of())
        .management(new ManagementConfig(
            true,
            "127.0.0.1",
            managementPort,
            ManagementConfig.DEFAULT_THREADS,
            readinessCacheMs,
            ManagementConfig.DEFAULT_REQUIRE_ALL_CATALOGS,
            allowedClientIps,
            false))
        .syntheticReadLockStore(
            new SyntheticReadLockStoreConfig(SyntheticReadLockStoreMode.IN_MEMORY, null))
        .build();
  }
}
