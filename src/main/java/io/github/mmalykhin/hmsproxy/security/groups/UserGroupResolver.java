package io.github.mmalykhin.hmsproxy.security.groups;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import org.apache.hadoop.security.Groups;
import org.apache.hadoop.security.UserGroupInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Unified resolver for user group memberships with support for on-disk caching,
 * instant cold start, and fallback resilience against directory service outages.
 */
public final class UserGroupResolver implements AutoCloseable {
  @FunctionalInterface
  interface GroupLookup {
    List<String> lookup(String userName) throws IOException;
  }

  public record InvalidationResult(int removedEntries, boolean hadoopGroupsRefreshed) {}

  private static final Logger LOG = LoggerFactory.getLogger(UserGroupResolver.class);

  private final GroupDiskCache diskCache;
  private final GroupLookup groupLookup;
  private final Runnable groupsRefresher;
  private final ConcurrentHashMap<String, CompletableFuture<List<String>>> inFlightLookups =
      new ConcurrentHashMap<>();

  public UserGroupResolver() {
    this(null);
  }

  public UserGroupResolver(GroupDiskCache diskCache) {
    this(diskCache, null, null);
  }

  UserGroupResolver(GroupDiskCache diskCache, GroupLookup groupLookup) {
    this(diskCache, groupLookup, null);
  }

  UserGroupResolver(GroupDiskCache diskCache, GroupLookup groupLookup, Runnable groupsRefresher) {
    this.diskCache = diskCache;
    this.groupLookup = groupLookup != null
        ? groupLookup
        : userName -> Groups.getUserToGroupsMappingService().getGroups(userName);
    this.groupsRefresher = groupsRefresher != null
        ? groupsRefresher
        : () -> Groups.getUserToGroupsMappingService().refresh();
  }

  public GroupDiskCache diskCache() {
    return diskCache;
  }

  public InvalidationResult invalidate(String userName) {
    int removed = 0;
    if (diskCache != null && diskCache.isEnabled() && diskCache.invalidate(userName)) {
      removed = 1;
      diskCache.persistToDisk();
    }
    boolean refreshed = refreshHadoopGroups();
    return new InvalidationResult(removed, refreshed);
  }

  public InvalidationResult invalidateAll() {
    int removed = 0;
    if (diskCache != null && diskCache.isEnabled()) {
      removed = diskCache.invalidateAll();
      if (removed > 0) {
        diskCache.persistToDisk();
      }
    }
    boolean refreshed = refreshHadoopGroups();
    return new InvalidationResult(removed, refreshed);
  }

  private boolean refreshHadoopGroups() {
    try {
      groupsRefresher.run();
      return true;
    } catch (Exception e) {
      LOG.warn("Failed to refresh Hadoop Groups cache: {}", e.getMessage());
      return false;
    }
  }

  /**
   * Resolves the list of groups for the specified user name.
   *
   * <p>Resolution order:
   * <ol>
   *   <li>Thread-local / process UGI context (e.g. active {@code doAs} user or test harness)</li>
   *   <li>Persistent disk cache (instant cold start: 0 network round-trips)</li>
   *   <li>Hadoop {@link Groups} mapping service (AD / LDAP / OS), throwing {@link IOException} on outages</li>
   *   <li>Stale cache fallback if directory service lookup fails</li>
   * </ol>
   *
   * @param userName user name to resolve groups for
   * @return list of resolved group names, or empty list if none could be resolved
   */
  public List<String> resolveGroups(String userName) {
    if (userName == null || userName.isBlank()) {
      return List.of();
    }

    // 1. Thread-local or process UGI context (preserves doAs and unit test isolation)
    try {
      UserGroupInformation currentUser = UserGroupInformation.getCurrentUser();
      if (currentUser != null && userName.equals(currentUser.getShortUserName())) {
        String[] groupNames = currentUser.getGroupNames();
        if (groupNames != null && groupNames.length > 0) {
          List<String> groups = List.of(groupNames);
          if (diskCache != null && diskCache.isEnabled()) {
            diskCache.put(userName, groups);
          }
          return groups;
        }
      }
    } catch (Exception ignored) {
      // Current user context unavailable
    }

    // 2. Persistent disk cache lookup (0 ms on cold start)
    if (diskCache != null && diskCache.isEnabled()) {
      Optional<List<String>> cached = diskCache.get(userName);
      if (cached.isPresent() && !cached.get().isEmpty()) {
        return cached.get();
      }
    }

    // 3. Remote user group mapping query (Hadoop Groups -> LdapGroupsMapping or ShellBasedUnixGroupsMapping)
    // Single-flight per user prevents concurrent cache misses from stampeding AD/LDAP.
    CompletableFuture<List<String>> mine = new CompletableFuture<>();
    CompletableFuture<List<String>> running = inFlightLookups.putIfAbsent(userName, mine);
    if (running != null) {
      try {
        return running.get();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return staleOrEmpty(userName);
      } catch (ExecutionException e) {
        return staleOrEmpty(userName);
      }
    }
    try {
      List<String> resolved = lookupAndCache(userName);
      mine.complete(resolved);
      return resolved;
    } catch (Throwable t) {
      mine.completeExceptionally(t);
      throw t;
    } finally {
      inFlightLookups.remove(userName, mine);
    }
  }

  private List<String> lookupAndCache(String userName) {
    try {
      List<String> rawGroups = groupLookup.lookup(userName);
      if (rawGroups == null || rawGroups.isEmpty()) {
        List<String> stale = staleOrEmpty(userName);
        if (!stale.isEmpty()) {
          LOG.warn("Directory mapping service returned no groups for authenticated user '{}'; "
                  + "serving {} stale cached group(s) without overwriting disk cache",
              userName, stale.size());
          return stale;
        }
        LOG.warn("Directory mapping service returned no groups for authenticated user '{}' "
                + "and no stale cached groups are available; not caching empty result",
            userName);
        return List.of();
      }
      List<String> groups = List.copyOf(rawGroups);
      if (diskCache != null && diskCache.isEnabled()) {
        diskCache.put(userName, groups);
      }
      return groups;
    } catch (Exception e) {
      LOG.warn("Unable to resolve groups from directory mapping service for authenticated user '{}': {}",
          userName, e.getMessage());
      return staleOrEmpty(userName);
    }
  }

  private List<String> staleOrEmpty(String userName) {
    if (diskCache != null && diskCache.isEnabled()) {
      Optional<List<String>> stale = diskCache.getStale(userName);
      if (stale.isPresent() && !stale.get().isEmpty()) {
        LOG.info("Serving stale cached groups for user '{}' due to directory lookup failure: {}",
            userName, stale.get());
        return stale.get();
      }
    }
    return List.of();
  }

  @Override
  public void close() {
    if (diskCache != null) {
      diskCache.close();
    }
  }
}
