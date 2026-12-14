package io.github.mmalykhin.hmsproxy.security.groups;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.mmalykhin.hmsproxy.config.security.GroupDiskCacheConfig;
import io.github.mmalykhin.hmsproxy.observability.PrometheusMetrics;
import java.io.File;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.Assert;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class GroupDiskCacheTest {

  @Rule
  public TemporaryFolder temp = new TemporaryFolder();

  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Test
  public void disabledCacheReturnsEmptyAndDoesNotPersist() {
    GroupDiskCacheConfig config = GroupDiskCacheConfig.disabled();
    PrometheusMetrics metrics = new PrometheusMetrics();
    try (GroupDiskCache cache = new GroupDiskCache(config, metrics)) {
      Assert.assertFalse(cache.isEnabled());
      Assert.assertEquals(0, cache.size());

      cache.put("alice", List.of("sales"));
      Assert.assertEquals(0, cache.size());
      Assert.assertEquals(Optional.empty(), cache.get("alice"));
      Assert.assertFalse(cache.persistToDisk());
    }
  }

  @Test
  public void loadsValidEntriesFromDiskOnStartup() throws Exception {
    File cacheFile = temp.newFile("group-cache.json");
    long now = 1_000_000L;
    DiskCachePayload payload = new DiskCachePayload(
        1,
        now,
        Map.of(
            "alice", new CachedUserGroups(List.of("analytics", "bi"), now),
            "bob", new CachedUserGroups(List.of("sales"), now)
        )
    );
    MAPPER.writeValue(cacheFile, payload);

    GroupDiskCacheConfig config = new GroupDiskCacheConfig(
        true, cacheFile.getAbsolutePath(), 3600L, 0L, true);
    PrometheusMetrics metrics = new PrometheusMetrics();

    try (GroupDiskCache cache = new GroupDiskCache(config, metrics, () -> now + 100L)) {
      Assert.assertTrue(cache.isEnabled());
      Assert.assertEquals(2, cache.size());

      Optional<List<String>> aliceGroups = cache.get("alice");
      Assert.assertTrue(aliceGroups.isPresent());
      Assert.assertEquals(List.of("analytics", "bi"), aliceGroups.get());

      Optional<List<String>> bobGroups = cache.get("bob");
      Assert.assertTrue(bobGroups.isPresent());
      Assert.assertEquals(List.of("sales"), bobGroups.get());

      Assert.assertEquals(Optional.empty(), cache.get("charlie"));
    }
  }

  @Test
  public void filtersExpiredEntriesOnStartup() throws Exception {
    File cacheFile = temp.newFile("group-cache-expired.json");
    long now = 2_000_000L;
    long oldTime = now - 5_000_000L; // 5000 seconds ago
    DiskCachePayload payload = new DiskCachePayload(
        1,
        now,
        Map.of(
            "alice", new CachedUserGroups(List.of("analytics"), now),
            "bob", new CachedUserGroups(List.of("sales"), oldTime)
        )
    );
    MAPPER.writeValue(cacheFile, payload);

    // entryTtl=300s, staleTtl=1000s: oldTime is 5000s ago -> past staleTtl and skipped
    GroupDiskCacheConfig config = new GroupDiskCacheConfig(
        true, cacheFile.getAbsolutePath(), 300L, 1000L, 0L, true, GroupDiskCacheConfig.DEFAULT_MAX_ENTRIES);
    PrometheusMetrics metrics = new PrometheusMetrics();

    try (GroupDiskCache cache = new GroupDiskCache(config, metrics, () -> now)) {
      Assert.assertEquals(1, cache.size());
      Assert.assertTrue(cache.get("alice").isPresent());
      Assert.assertEquals(Optional.empty(), cache.get("bob"));
    }
  }

  @Test
  public void returnsEmptyOnExpiredEntryWhilePreservingStale() throws Exception {
    File cacheFile = temp.newFile("group-cache-evict.json");
    AtomicLong clock = new AtomicLong(100_000L);
    GroupDiskCacheConfig config = new GroupDiskCacheConfig(
        true, cacheFile.getAbsolutePath(), 60L, 0L, true);
    PrometheusMetrics metrics = new PrometheusMetrics();

    try (GroupDiskCache cache = new GroupDiskCache(config, metrics, clock::get)) {
      cache.put("alice", List.of("engineers"));
      Assert.assertEquals(1, cache.size());
      Assert.assertTrue(cache.get("alice").isPresent());

      // Advance clock by 61 seconds
      clock.addAndGet(61_000L);

      Assert.assertEquals(Optional.empty(), cache.get("alice"));
      Assert.assertEquals(1, cache.size());
      // But stale record remains accessible via getStale
      Assert.assertEquals(Optional.of(List.of("engineers")), cache.getStale("alice"));
    }
  }

  @Test
  public void persistsToDiskAndReloadsInNewInstance() throws Exception {
    File cacheDir = temp.newFolder("sub", "cache");
    File cacheFile = new File(cacheDir, "groups.json");

    GroupDiskCacheConfig config = new GroupDiskCacheConfig(
        true, cacheFile.getAbsolutePath(), 86400L, 0L, true);
    PrometheusMetrics metrics = new PrometheusMetrics();
    long now = 500_000L;

    try (GroupDiskCache cache = new GroupDiskCache(config, metrics, () -> now)) {
      cache.put("user1", List.of("groupA", "groupB"));
      cache.put("user2", List.of("groupC"));
      boolean persisted = cache.persistToDisk();
      Assert.assertTrue(persisted);
      Assert.assertTrue(cacheFile.exists());
    }

    // Load from disk in a fresh instance
    try (GroupDiskCache reloaded = new GroupDiskCache(config, metrics, () -> now + 1000L)) {
      Assert.assertEquals(2, reloaded.size());
      Assert.assertEquals(Optional.of(List.of("groupA", "groupB")), reloaded.get("user1"));
      Assert.assertEquals(Optional.of(List.of("groupC")), reloaded.get("user2"));
    }
  }

  @Test
  public void persistsOnCloseWhenDirty() throws Exception {
    File cacheFile = new File(temp.getRoot(), "shutdown-cache.json");
    GroupDiskCacheConfig config = new GroupDiskCacheConfig(
        true, cacheFile.getAbsolutePath(), 86400L, 0L, true);
    PrometheusMetrics metrics = new PrometheusMetrics();

    GroupDiskCache cache = new GroupDiskCache(config, metrics, () -> 12345L);
    cache.put("david", List.of("finance"));
    Assert.assertFalse("File must not exist before persist/close", cacheFile.exists());

    cache.close();
    Assert.assertTrue("File must exist after close when persistOnShutdown=true", cacheFile.exists());

    try (GroupDiskCache reloaded = new GroupDiskCache(config, metrics, () -> 12345L)) {
      Assert.assertEquals(Optional.of(List.of("finance")), reloaded.get("david"));
    }
  }

  @Test
  public void handlesCorruptedDiskFileGracefully() throws Exception {
    File cacheFile = temp.newFile("corrupt.json");
    Files.writeString(cacheFile.toPath(), "{ not valid json at all ... !!!");

    GroupDiskCacheConfig config = new GroupDiskCacheConfig(
        true, cacheFile.getAbsolutePath(), 3600L, 0L, true);
    PrometheusMetrics metrics = new PrometheusMetrics();

    try (GroupDiskCache cache = new GroupDiskCache(config, metrics, () -> 1000L)) {
      Assert.assertTrue(cache.isEnabled());
      Assert.assertEquals(0, cache.size());

      // Can continue normal operations
      cache.put("alice", List.of("dev"));
      Assert.assertEquals(Optional.of(List.of("dev")), cache.get("alice"));
    }
  }

  @Test
  public void aFullCacheDropsTheUserRefreshedLongestAgo() throws Exception {
    File cacheFile = temp.newFile("group-cache-capped.json");
    AtomicLong clock = new AtomicLong(1_000L);
    GroupDiskCacheConfig config = new GroupDiskCacheConfig(
        true, cacheFile.getAbsolutePath(), 3600L, 0L, false, 3);
    try (GroupDiskCache cache = new GroupDiskCache(config, new PrometheusMetrics(), clock::get)) {
      for (String user : List.of("alice", "bob", "carol")) {
        clock.addAndGet(10L);
        cache.put(user, List.of("g"));
      }
      clock.addAndGet(10L);
      cache.put("alice", List.of("g", "h"));

      for (int i = 0; i < 1_000; i++) {
        clock.addAndGet(1L);
        cache.put("set_ugi_user_" + i, List.of());
      }
      Assert.assertEquals("a flood of new names never grows the cache past its cap", 3, cache.size());
      Assert.assertTrue("the most recent entries survive", cache.get("set_ugi_user_999").isPresent());
      Assert.assertFalse(cache.get("bob").isPresent());
    }
  }

  @Test
  public void startupLoadsOnlyTheNewestEntriesUpToTheCap() throws Exception {
    File cacheFile = temp.newFile("group-cache-oversized.json");
    long now = 1_000_000L;
    MAPPER.writeValue(cacheFile, new DiskCachePayload(1, now, Map.of(
        "oldest", new CachedUserGroups(List.of("a"), now - 300L),
        "middle", new CachedUserGroups(List.of("b"), now - 200L),
        "newest", new CachedUserGroups(List.of("c"), now - 100L))));
    GroupDiskCacheConfig config = new GroupDiskCacheConfig(
        true, cacheFile.getAbsolutePath(), 3600L, 0L, false, 2);
    try (GroupDiskCache cache = new GroupDiskCache(config, new PrometheusMetrics(), () -> now)) {
      Assert.assertEquals(2, cache.size());
      Assert.assertTrue(cache.get("newest").isPresent());
      Assert.assertTrue(cache.get("middle").isPresent());
      Assert.assertFalse(cache.get("oldest").isPresent());
    }
  }

  @Test
  public void refreshingExpiredEntryWithUnchangedGroupsRenewsTtl() throws Exception {
    File cacheFile = temp.newFile("group-cache-renew-ttl.json");
    AtomicLong clock = new AtomicLong(100_000L);
    GroupDiskCacheConfig config = new GroupDiskCacheConfig(
        true, cacheFile.getAbsolutePath(), 60L, 0L, true);
    try (GroupDiskCache cache = new GroupDiskCache(config, new PrometheusMetrics(), clock::get)) {
      cache.put("alice", List.of("engineers", "sales"));
      Assert.assertEquals(Optional.of(List.of("engineers", "sales")), cache.get("alice"));

      clock.addAndGet(61_000L);
      Assert.assertEquals(Optional.empty(), cache.get("alice"));

      cache.put("alice", List.of("engineers", "sales"));
      Assert.assertEquals(1, cache.size());
      Assert.assertEquals(Optional.of(List.of("engineers", "sales")), cache.get("alice"));
    }
  }

  @Test
  public void rejectsOversizedOrUnsupportedVersionDiskFileAndEnforcesPrivatePermissions()
      throws Exception {
    File futureVersionFile = new File(temp.getRoot(), "future-version.json");
    MAPPER.writeValue(futureVersionFile, new DiskCachePayload(99, 1_000L, Map.of(
        "alice", new CachedUserGroups(List.of("devs"), 1_000L))));
    GroupDiskCacheConfig versionConfig = new GroupDiskCacheConfig(
        true, futureVersionFile.getAbsolutePath(), 3600L, 0L, false);
    try (GroupDiskCache cache = new GroupDiskCache(versionConfig, new PrometheusMetrics(), () -> 1_000L)) {
      Assert.assertEquals(0, cache.size());
    }

    File oversizedFile = new File(temp.getRoot(), "oversized.json");
    MAPPER.writeValue(oversizedFile, new DiskCachePayload(1, 1_000L, Map.of(
        "alice", new CachedUserGroups(List.of("devs", "admins"), 1_000L))));
    GroupDiskCacheConfig oversizedConfig = new GroupDiskCacheConfig(
        true, oversizedFile.getAbsolutePath(), 3600L, 0L, false);
    try (GroupDiskCache cache = new GroupDiskCache(oversizedConfig, new PrometheusMetrics(), () -> 1_000L, 16L)) {
      Assert.assertEquals(0, cache.size());
    }

    File privateFile = new File(temp.getRoot(), "private-dir/cache.json");
    GroupDiskCacheConfig privateConfig = new GroupDiskCacheConfig(
        true, privateFile.getAbsolutePath(), 3600L, 0L, false);
    try (GroupDiskCache cache = new GroupDiskCache(privateConfig, new PrometheusMetrics(), () -> 1_000L)) {
      cache.put("alice", List.of("devs"));
      Assert.assertTrue(cache.isDirty());
      Assert.assertTrue(cache.persistToDisk());
      Assert.assertFalse(cache.isDirty());
    }
    if (java.nio.file.FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
      Assert.assertEquals(
          java.nio.file.attribute.PosixFilePermissions.fromString("rw-------"),
          Files.getPosixFilePermissions(privateFile.toPath()));
      Assert.assertEquals(
          java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"),
          Files.getPosixFilePermissions(privateFile.getParentFile().toPath()));
    }
  }

  @Test
  public void cleansUpTempFilesOnPersistFailure() throws Exception {
    File cacheDirTarget = new File(temp.getRoot(), "non-empty-dir-target");
    Assert.assertTrue(cacheDirTarget.mkdir());
    Files.writeString(new File(cacheDirTarget, "blocker").toPath(), "x");

    GroupDiskCacheConfig config = new GroupDiskCacheConfig(
        true, cacheDirTarget.getAbsolutePath(), 3600L, 0L, false);
    try (GroupDiskCache cache = new GroupDiskCache(config, new PrometheusMetrics(), () -> 1_000L)) {
      cache.put("alice", List.of("devs"));
      Assert.assertFalse(cache.persistToDisk());
      Assert.assertTrue("Failed persist must keep cache dirty", cache.isDirty());
    }
    String[] leftovers = temp.getRoot().list((dir, name) -> name.contains(".tmp."));
    Assert.assertEquals(0, leftovers == null ? 0 : leftovers.length);
  }

  @Test
  public void defaultEntryTtlIsFiveMinutesSoNewGroupsArePickedUpPromptly() {
    Assert.assertEquals(300L, GroupDiskCacheConfig.DEFAULT_ENTRY_TTL_SECONDS);
  }

  @Test
  public void startupLoadsEntriesPastEntryTtlAsStaleFallback() throws Exception {
    File cacheFile = temp.newFile("group-cache-stale-on-startup.json");
    long now = 10_000_000L;
    long pastEntryTtl = now - 600_000L; // 10 minutes ago (> 300s entryTtl, < 24h staleTtl)
    DiskCachePayload payload = new DiskCachePayload(
        1,
        now,
        Map.of(
            "alice", new CachedUserGroups(List.of("analytics"), now),
            "bob", new CachedUserGroups(List.of("sales"), pastEntryTtl)
        )
    );
    MAPPER.writeValue(cacheFile, payload);

    GroupDiskCacheConfig config = new GroupDiskCacheConfig(
        true, cacheFile.getAbsolutePath(), 300L, 0L, true);
    try (GroupDiskCache cache = new GroupDiskCache(config, new PrometheusMetrics(), () -> now)) {
      Assert.assertEquals(Optional.of(List.of("analytics")), cache.get("alice"));
      Assert.assertEquals(Optional.empty(), cache.get("bob"));
      Assert.assertEquals(Optional.of(List.of("sales")), cache.getStale("bob"));
    }
  }

  @Test
  public void staleEntryExpiresAfterStaleTtl() throws Exception {
    File cacheFile = temp.newFile("group-cache-stale-ttl.json");
    AtomicLong clock = new AtomicLong(100_000L);
    GroupDiskCacheConfig config = new GroupDiskCacheConfig(
        true, cacheFile.getAbsolutePath(), 60L, 300L, 0L, false, GroupDiskCacheConfig.DEFAULT_MAX_ENTRIES);
    try (GroupDiskCache cache = new GroupDiskCache(config, new PrometheusMetrics(), clock::get)) {
      cache.put("alice", List.of("devs"));
      clock.addAndGet(120_000L); // past 60s entryTtl, within 300s staleTtl
      Assert.assertEquals(Optional.empty(), cache.get("alice"));
      Assert.assertEquals(Optional.of(List.of("devs")), cache.getStale("alice"));

      clock.addAndGet(200_000L); // total 320s -> past 300s staleTtl
      Assert.assertEquals(Optional.empty(), cache.getStale("alice"));
    }
  }

  @Test(expected = IllegalArgumentException.class)
  public void rejectsStaleTtlShorterThanEntryTtl() {
    new GroupDiskCacheConfig(true, "/tmp/groups.json", 600L, 300L, 60L, true, 1000);
  }

  @Test
  public void invalidateRemovesSingleUserAndInvalidateAllClearsCache() throws Exception {
    File cacheFile = temp.newFile("group-cache-invalidate.json");
    GroupDiskCacheConfig config = new GroupDiskCacheConfig(
        true, cacheFile.getAbsolutePath(), 300L, 0L, false);
    try (GroupDiskCache cache = new GroupDiskCache(config, new PrometheusMetrics())) {
      cache.put("alice", List.of("g1"));
      cache.put("bob", List.of("g2"));
      cache.put("carol", List.of("g3"));

      Assert.assertTrue(cache.invalidate("alice"));
      Assert.assertFalse(cache.invalidate("alice"));
      Assert.assertEquals(Optional.empty(), cache.get("alice"));
      Assert.assertEquals(Optional.empty(), cache.getStale("alice"));
      Assert.assertEquals(2, cache.size());

      Assert.assertEquals(2, cache.invalidateAll());
      Assert.assertEquals(0, cache.size());
      Assert.assertEquals(0, cache.invalidateAll());
    }
  }
}
