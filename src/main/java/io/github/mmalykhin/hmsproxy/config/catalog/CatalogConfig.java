package io.github.mmalykhin.hmsproxy.config.catalog;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.github.mmalykhin.hmsproxy.config.server.MetastoreRuntimeProfile;

public record CatalogConfig(
    String name,
    String description,
    String locationUri,
    boolean impersonationEnabled,
    CatalogAccessMode accessMode,
    List<String> writeDbWhitelist,
    CatalogExposureMode exposeMode,
    List<String> exposeDbPatterns,
    Map<String, List<String>> exposeTablePatterns,
    List<String> unprefixedDatabases,
    MetastoreRuntimeProfile runtimeProfile,
    String backendStandaloneMetastoreJar,
    Map<String, String> hiveConf,
    long latencyBudgetMs,
    int maxImpersonationClients,
    long impersonationClientIdleTtlMs,
    int sharedSessionPoolSize,
    int impersonationPoolMaxSize,
    long impersonationSessionIdleTtlMs,
    io.github.mmalykhin.hmsproxy.config.security.CatalogRangerConfig ranger,
    CatalogStartupMode startupMode,
    boolean requiredForReadiness,
    int maxConcurrentCalls,
    long concurrencyTimeoutMs,
    String fallbackCatalog,
    boolean fallbackOnOutage,
    boolean mergeWithDefault,
    long sessionValidateAfterIdleMs,
    Boolean circuitBreakerEnabled
) {
  public static final CatalogAccessMode DEFAULT_ACCESS_MODE = CatalogAccessMode.READ_WRITE;
  public static final CatalogExposureMode DEFAULT_EXPOSE_MODE = CatalogExposureMode.ALLOW_ALL;
  public static final CatalogStartupMode DEFAULT_STARTUP_MODE = CatalogStartupMode.STRICT;
  public static final boolean DEFAULT_REQUIRED_FOR_READINESS = true;
  public static final int DEFAULT_MAX_CONCURRENT_CALLS = 0;
  public static final long DEFAULT_CONCURRENCY_TIMEOUT_MS = 10000L;
  public static final boolean DEFAULT_FALLBACK_ON_OUTAGE = false;
  public static final boolean DEFAULT_MERGE_WITH_DEFAULT = false;
  public static final long DEFAULT_LATENCY_BUDGET_MS = 0L;
  public static final int DEFAULT_MAX_IMPERSONATION_CLIENTS = 128;
  public static final long DEFAULT_IMPERSONATION_CLIENT_IDLE_TTL_MS = 1_800_000L;
  public static final int DEFAULT_SHARED_SESSION_POOL_SIZE = 1;
  public static final int DEFAULT_IMPERSONATION_POOL_MAX_SIZE = 4;
  public static final long DEFAULT_IMPERSONATION_SESSION_IDLE_TTL_MS = 600_000L;
  public static final long DEFAULT_SESSION_VALIDATE_AFTER_IDLE_MS = 5_000L;
  public static final String DEFAULT_BACKEND_CATALOG_NAME = "hive";
  private static final List<String> BACKEND_CATALOG_CONF_KEYS =
      List.of("metastore.catalog.default", "hive.metastore.catalog.default");

  // The property loader validates sizing keys strictly and fails startup on a non-positive value;
  // these substitutions only cover the in-process builder path, where an unset field reads as 0.
  public CatalogConfig {
    accessMode = accessMode == null ? DEFAULT_ACCESS_MODE : accessMode;
    exposeMode = exposeMode == null ? DEFAULT_EXPOSE_MODE : exposeMode;
    writeDbWhitelist = writeDbWhitelist == null ? List.of() : List.copyOf(writeDbWhitelist);
    exposeDbPatterns = exposeDbPatterns == null ? List.of() : List.copyOf(exposeDbPatterns);
    unprefixedDatabases = unprefixedDatabases == null ? List.of() : List.copyOf(unprefixedDatabases);
    latencyBudgetMs = Math.max(latencyBudgetMs, DEFAULT_LATENCY_BUDGET_MS);
    maxImpersonationClients =
        maxImpersonationClients <= 0 ? DEFAULT_MAX_IMPERSONATION_CLIENTS : maxImpersonationClients;
    // 0 disables an idle TTL, so it is clamped at zero rather than raised to the default.
    impersonationClientIdleTtlMs = Math.max(impersonationClientIdleTtlMs, 0L);
    sharedSessionPoolSize =
        sharedSessionPoolSize <= 0 ? DEFAULT_SHARED_SESSION_POOL_SIZE : sharedSessionPoolSize;
    impersonationPoolMaxSize =
        impersonationPoolMaxSize <= 0 ? DEFAULT_IMPERSONATION_POOL_MAX_SIZE : impersonationPoolMaxSize;
    impersonationSessionIdleTtlMs = Math.max(impersonationSessionIdleTtlMs, 0L);
    // 0 disables the pre-write liveness probe.
    sessionValidateAfterIdleMs = Math.max(sessionValidateAfterIdleMs, 0L);
    ranger = ranger == null ? io.github.mmalykhin.hmsproxy.config.security.CatalogRangerConfig.disabled() : ranger;
    startupMode = startupMode == null ? DEFAULT_STARTUP_MODE : startupMode;
    maxConcurrentCalls = Math.max(0, maxConcurrentCalls);
    concurrencyTimeoutMs = concurrencyTimeoutMs <= 0L ? DEFAULT_CONCURRENCY_TIMEOUT_MS : concurrencyTimeoutMs;
    fallbackCatalog = fallbackCatalog != null && !fallbackCatalog.isBlank() ? fallbackCatalog.trim() : null;
    Map<String, List<String>> copiedExposeTablePatterns = new LinkedHashMap<>();
    for (Map.Entry<String, List<String>> entry : (exposeTablePatterns == null ? Map.<String, List<String>>of() : exposeTablePatterns).entrySet()) {
      copiedExposeTablePatterns.put(entry.getKey(), List.copyOf(entry.getValue()));
    }
    exposeTablePatterns = Collections.unmodifiableMap(copiedExposeTablePatterns);
    hiveConf = Map.copyOf(hiveConf);
  }

  /** Every field except {@code circuitBreakerEnabled}, which inherits the global setting. */
  public CatalogConfig(
      String name,
      String description,
      String locationUri,
      boolean impersonationEnabled,
      CatalogAccessMode accessMode,
      List<String> writeDbWhitelist,
      CatalogExposureMode exposeMode,
      List<String> exposeDbPatterns,
      Map<String, List<String>> exposeTablePatterns,
      List<String> unprefixedDatabases,
      MetastoreRuntimeProfile runtimeProfile,
      String backendStandaloneMetastoreJar,
      Map<String, String> hiveConf,
      long latencyBudgetMs,
      int maxImpersonationClients,
      long impersonationClientIdleTtlMs,
      int sharedSessionPoolSize,
      int impersonationPoolMaxSize,
      long impersonationSessionIdleTtlMs,
      io.github.mmalykhin.hmsproxy.config.security.CatalogRangerConfig ranger,
      CatalogStartupMode startupMode,
      boolean requiredForReadiness,
      int maxConcurrentCalls,
      long concurrencyTimeoutMs,
      String fallbackCatalog,
      boolean fallbackOnOutage,
      boolean mergeWithDefault,
      long sessionValidateAfterIdleMs
  ) {
    this(
        name,
        description,
        locationUri,
        impersonationEnabled,
        accessMode,
        writeDbWhitelist,
        exposeMode,
        exposeDbPatterns,
        exposeTablePatterns,
        unprefixedDatabases,
        runtimeProfile,
        backendStandaloneMetastoreJar,
        hiveConf,
        latencyBudgetMs,
        maxImpersonationClients,
        impersonationClientIdleTtlMs,
        sharedSessionPoolSize,
        impersonationPoolMaxSize,
        impersonationSessionIdleTtlMs,
        ranger,
        startupMode,
        requiredForReadiness,
        maxConcurrentCalls,
        concurrencyTimeoutMs,
        fallbackCatalog,
        fallbackOnOutage,
        mergeWithDefault,
        sessionValidateAfterIdleMs,
        null);
  }

  /** Every field except {@code sessionValidateAfterIdleMs} and {@code circuitBreakerEnabled}, which take defaults. */
  public CatalogConfig(
      String name,
      String description,
      String locationUri,
      boolean impersonationEnabled,
      CatalogAccessMode accessMode,
      List<String> writeDbWhitelist,
      CatalogExposureMode exposeMode,
      List<String> exposeDbPatterns,
      Map<String, List<String>> exposeTablePatterns,
      List<String> unprefixedDatabases,
      MetastoreRuntimeProfile runtimeProfile,
      String backendStandaloneMetastoreJar,
      Map<String, String> hiveConf,
      long latencyBudgetMs,
      int maxImpersonationClients,
      long impersonationClientIdleTtlMs,
      int sharedSessionPoolSize,
      int impersonationPoolMaxSize,
      long impersonationSessionIdleTtlMs,
      io.github.mmalykhin.hmsproxy.config.security.CatalogRangerConfig ranger,
      CatalogStartupMode startupMode,
      boolean requiredForReadiness,
      int maxConcurrentCalls,
      long concurrencyTimeoutMs,
      String fallbackCatalog,
      boolean fallbackOnOutage,
      boolean mergeWithDefault
  ) {
    this(
        name,
        description,
        locationUri,
        impersonationEnabled,
        accessMode,
        writeDbWhitelist,
        exposeMode,
        exposeDbPatterns,
        exposeTablePatterns,
        unprefixedDatabases,
        runtimeProfile,
        backendStandaloneMetastoreJar,
        hiveConf,
        latencyBudgetMs,
        maxImpersonationClients,
        impersonationClientIdleTtlMs,
        sharedSessionPoolSize,
        impersonationPoolMaxSize,
        impersonationSessionIdleTtlMs,
        ranger,
        startupMode,
        requiredForReadiness,
        maxConcurrentCalls,
        concurrencyTimeoutMs,
        fallbackCatalog,
        fallbackOnOutage,
        mergeWithDefault,
        DEFAULT_SESSION_VALIDATE_AFTER_IDLE_MS,
        null);
  }

  public boolean isCircuitBreakerEnabled(boolean globalDefault) {
    return circuitBreakerEnabled != null ? circuitBreakerEnabled : globalDefault;
  }

  /** A copy with an explicit per-catalog circuit-breaker override; {@code null} inherits the global setting. */
  public CatalogConfig withCircuitBreakerEnabled(Boolean enabled) {
    return new CatalogConfig(
        name,
        description,
        locationUri,
        impersonationEnabled,
        accessMode,
        writeDbWhitelist,
        exposeMode,
        exposeDbPatterns,
        exposeTablePatterns,
        unprefixedDatabases,
        runtimeProfile,
        backendStandaloneMetastoreJar,
        hiveConf,
        latencyBudgetMs,
        maxImpersonationClients,
        impersonationClientIdleTtlMs,
        sharedSessionPoolSize,
        impersonationPoolMaxSize,
        impersonationSessionIdleTtlMs,
        ranger,
        startupMode,
        requiredForReadiness,
        maxConcurrentCalls,
        concurrencyTimeoutMs,
        fallbackCatalog,
        fallbackOnOutage,
        mergeWithDefault,
        sessionValidateAfterIdleMs,
        enabled);
  }

  /** A copy with another pre-write liveness probe threshold; 0 turns the probe off. */
  public CatalogConfig withSessionValidateAfterIdleMs(long validateAfterIdleMs) {
    return new CatalogConfig(
        name,
        description,
        locationUri,
        impersonationEnabled,
        accessMode,
        writeDbWhitelist,
        exposeMode,
        exposeDbPatterns,
        exposeTablePatterns,
        unprefixedDatabases,
        runtimeProfile,
        backendStandaloneMetastoreJar,
        hiveConf,
        latencyBudgetMs,
        maxImpersonationClients,
        impersonationClientIdleTtlMs,
        sharedSessionPoolSize,
        impersonationPoolMaxSize,
        impersonationSessionIdleTtlMs,
        ranger,
        startupMode,
        requiredForReadiness,
        maxConcurrentCalls,
        concurrencyTimeoutMs,
        fallbackCatalog,
        fallbackOnOutage,
        mergeWithDefault,
        validateAfterIdleMs,
        circuitBreakerEnabled);
  }

  public CatalogConfig(
      String name,
      String description,
      String locationUri,
      boolean impersonationEnabled,
      CatalogAccessMode accessMode,
      List<String> writeDbWhitelist,
      MetastoreRuntimeProfile runtimeProfile,
      String backendStandaloneMetastoreJar,
      Map<String, String> hiveConf
  ) {
    this(
        name,
        description,
        locationUri,
        impersonationEnabled,
        accessMode,
        writeDbWhitelist,
        DEFAULT_EXPOSE_MODE,
        List.of(),
        Map.of(),
        List.of(),
        runtimeProfile,
        backendStandaloneMetastoreJar,
        hiveConf,
        DEFAULT_LATENCY_BUDGET_MS,
        DEFAULT_MAX_IMPERSONATION_CLIENTS,
        DEFAULT_IMPERSONATION_CLIENT_IDLE_TTL_MS,
        DEFAULT_SHARED_SESSION_POOL_SIZE,
        DEFAULT_IMPERSONATION_POOL_MAX_SIZE,
        DEFAULT_IMPERSONATION_SESSION_IDLE_TTL_MS,
        io.github.mmalykhin.hmsproxy.config.security.CatalogRangerConfig.disabled(),
        DEFAULT_STARTUP_MODE,
        DEFAULT_REQUIRED_FOR_READINESS,
        DEFAULT_MAX_CONCURRENT_CALLS,
        DEFAULT_CONCURRENCY_TIMEOUT_MS,
        null,
        DEFAULT_FALLBACK_ON_OUTAGE,
        DEFAULT_MERGE_WITH_DEFAULT);
  }

  public CatalogConfig(
      String name,
      String description,
      String locationUri,
      boolean impersonationEnabled,
      CatalogAccessMode accessMode,
      List<String> writeDbWhitelist,
      CatalogExposureMode exposeMode,
      List<String> exposeDbPatterns,
      Map<String, List<String>> exposeTablePatterns,
      MetastoreRuntimeProfile runtimeProfile,
      String backendStandaloneMetastoreJar,
      Map<String, String> hiveConf
  ) {
    this(
        name,
        description,
        locationUri,
        impersonationEnabled,
        accessMode,
        writeDbWhitelist,
        exposeMode,
        exposeDbPatterns,
        exposeTablePatterns,
        List.of(),
        runtimeProfile,
        backendStandaloneMetastoreJar,
        hiveConf,
        DEFAULT_LATENCY_BUDGET_MS,
        DEFAULT_MAX_IMPERSONATION_CLIENTS,
        DEFAULT_IMPERSONATION_CLIENT_IDLE_TTL_MS,
        DEFAULT_SHARED_SESSION_POOL_SIZE,
        DEFAULT_IMPERSONATION_POOL_MAX_SIZE,
        DEFAULT_IMPERSONATION_SESSION_IDLE_TTL_MS,
        io.github.mmalykhin.hmsproxy.config.security.CatalogRangerConfig.disabled(),
        DEFAULT_STARTUP_MODE,
        DEFAULT_REQUIRED_FOR_READINESS,
        DEFAULT_MAX_CONCURRENT_CALLS,
        DEFAULT_CONCURRENCY_TIMEOUT_MS,
        null,
        DEFAULT_FALLBACK_ON_OUTAGE,
        DEFAULT_MERGE_WITH_DEFAULT);
  }

  public CatalogConfig(
      String name,
      String description,
      String locationUri,
      boolean impersonationEnabled,
      CatalogAccessMode accessMode,
      List<String> writeDbWhitelist,
      CatalogExposureMode exposeMode,
      List<String> exposeDbPatterns,
      Map<String, List<String>> exposeTablePatterns,
      List<String> unprefixedDatabases,
      MetastoreRuntimeProfile runtimeProfile,
      String backendStandaloneMetastoreJar,
      Map<String, String> hiveConf
  ) {
    this(
        name,
        description,
        locationUri,
        impersonationEnabled,
        accessMode,
        writeDbWhitelist,
        exposeMode,
        exposeDbPatterns,
        exposeTablePatterns,
        unprefixedDatabases,
        DEFAULT_MERGE_WITH_DEFAULT,
        runtimeProfile,
        backendStandaloneMetastoreJar,
        hiveConf);
  }

  public CatalogConfig(
      String name,
      String description,
      String locationUri,
      boolean impersonationEnabled,
      CatalogAccessMode accessMode,
      List<String> writeDbWhitelist,
      CatalogExposureMode exposeMode,
      List<String> exposeDbPatterns,
      Map<String, List<String>> exposeTablePatterns,
      List<String> unprefixedDatabases,
      boolean mergeWithDefault,
      MetastoreRuntimeProfile runtimeProfile,
      String backendStandaloneMetastoreJar,
      Map<String, String> hiveConf
  ) {
    this(
        name,
        description,
        locationUri,
        impersonationEnabled,
        accessMode,
        writeDbWhitelist,
        exposeMode,
        exposeDbPatterns,
        exposeTablePatterns,
        unprefixedDatabases,
        runtimeProfile,
        backendStandaloneMetastoreJar,
        hiveConf,
        DEFAULT_LATENCY_BUDGET_MS,
        DEFAULT_MAX_IMPERSONATION_CLIENTS,
        DEFAULT_IMPERSONATION_CLIENT_IDLE_TTL_MS,
        DEFAULT_SHARED_SESSION_POOL_SIZE,
        DEFAULT_IMPERSONATION_POOL_MAX_SIZE,
        DEFAULT_IMPERSONATION_SESSION_IDLE_TTL_MS,
        io.github.mmalykhin.hmsproxy.config.security.CatalogRangerConfig.disabled(),
        DEFAULT_STARTUP_MODE,
        DEFAULT_REQUIRED_FOR_READINESS,
        DEFAULT_MAX_CONCURRENT_CALLS,
        DEFAULT_CONCURRENCY_TIMEOUT_MS,
        null,
        DEFAULT_FALLBACK_ON_OUTAGE,
        mergeWithDefault);
  }

  public CatalogConfig(
      String name,
      String description,
      String locationUri,
      boolean impersonationEnabled,
      CatalogAccessMode accessMode,
      List<String> writeDbWhitelist,
      CatalogExposureMode exposeMode,
      List<String> exposeDbPatterns,
      Map<String, List<String>> exposeTablePatterns,
      MetastoreRuntimeProfile runtimeProfile,
      String backendStandaloneMetastoreJar,
      Map<String, String> hiveConf,
      long latencyBudgetMs,
      int maxImpersonationClients,
      long impersonationClientIdleTtlMs,
      int sharedSessionPoolSize,
      int impersonationPoolMaxSize,
      long impersonationSessionIdleTtlMs
  ) {
    this(
        name,
        description,
        locationUri,
        impersonationEnabled,
        accessMode,
        writeDbWhitelist,
        exposeMode,
        exposeDbPatterns,
        exposeTablePatterns,
        List.of(),
        runtimeProfile,
        backendStandaloneMetastoreJar,
        hiveConf,
        latencyBudgetMs,
        maxImpersonationClients,
        impersonationClientIdleTtlMs,
        sharedSessionPoolSize,
        impersonationPoolMaxSize,
        impersonationSessionIdleTtlMs,
        io.github.mmalykhin.hmsproxy.config.security.CatalogRangerConfig.disabled(),
        DEFAULT_STARTUP_MODE,
        DEFAULT_REQUIRED_FOR_READINESS,
        DEFAULT_MAX_CONCURRENT_CALLS,
        DEFAULT_CONCURRENCY_TIMEOUT_MS,
        null,
        DEFAULT_FALLBACK_ON_OUTAGE,
        DEFAULT_MERGE_WITH_DEFAULT);
  }

  public CatalogConfig(
      String name,
      String description,
      String locationUri,
      boolean impersonationEnabled,
      CatalogAccessMode accessMode,
      List<String> writeDbWhitelist,
      CatalogExposureMode exposeMode,
      List<String> exposeDbPatterns,
      Map<String, List<String>> exposeTablePatterns,
      MetastoreRuntimeProfile runtimeProfile,
      String backendStandaloneMetastoreJar,
      Map<String, String> hiveConf,
      long latencyBudgetMs,
      int maxImpersonationClients,
      long impersonationClientIdleTtlMs,
      int sharedSessionPoolSize,
      int impersonationPoolMaxSize,
      long impersonationSessionIdleTtlMs,
      io.github.mmalykhin.hmsproxy.config.security.CatalogRangerConfig ranger
  ) {
    this(
        name,
        description,
        locationUri,
        impersonationEnabled,
        accessMode,
        writeDbWhitelist,
        exposeMode,
        exposeDbPatterns,
        exposeTablePatterns,
        List.of(),
        runtimeProfile,
        backendStandaloneMetastoreJar,
        hiveConf,
        latencyBudgetMs,
        maxImpersonationClients,
        impersonationClientIdleTtlMs,
        sharedSessionPoolSize,
        impersonationPoolMaxSize,
        impersonationSessionIdleTtlMs,
        ranger,
        DEFAULT_STARTUP_MODE,
        DEFAULT_REQUIRED_FOR_READINESS,
        DEFAULT_MAX_CONCURRENT_CALLS,
        DEFAULT_CONCURRENCY_TIMEOUT_MS,
        null,
        DEFAULT_FALLBACK_ON_OUTAGE,
        DEFAULT_MERGE_WITH_DEFAULT);
  }

  public CatalogConfig(
      String name,
      String description,
      String locationUri,
      boolean impersonationEnabled,
      CatalogAccessMode accessMode,
      List<String> writeDbWhitelist,
      CatalogExposureMode exposeMode,
      List<String> exposeDbPatterns,
      Map<String, List<String>> exposeTablePatterns,
      MetastoreRuntimeProfile runtimeProfile,
      String backendStandaloneMetastoreJar,
      Map<String, String> hiveConf,
      long latencyBudgetMs,
      int maxImpersonationClients,
      long impersonationClientIdleTtlMs,
      int sharedSessionPoolSize,
      int impersonationPoolMaxSize,
      long impersonationSessionIdleTtlMs,
      io.github.mmalykhin.hmsproxy.config.security.CatalogRangerConfig ranger,
      CatalogStartupMode startupMode,
      boolean requiredForReadiness,
      int maxConcurrentCalls,
      long concurrencyTimeoutMs,
      String fallbackCatalog,
      boolean fallbackOnOutage
  ) {
    this(
        name,
        description,
        locationUri,
        impersonationEnabled,
        accessMode,
        writeDbWhitelist,
        exposeMode,
        exposeDbPatterns,
        exposeTablePatterns,
        List.of(),
        runtimeProfile,
        backendStandaloneMetastoreJar,
        hiveConf,
        latencyBudgetMs,
        maxImpersonationClients,
        impersonationClientIdleTtlMs,
        sharedSessionPoolSize,
        impersonationPoolMaxSize,
        impersonationSessionIdleTtlMs,
        ranger,
        startupMode,
        requiredForReadiness,
        maxConcurrentCalls,
        concurrencyTimeoutMs,
        fallbackCatalog,
        fallbackOnOutage,
        DEFAULT_MERGE_WITH_DEFAULT);
  }

  /** Returns {@code true} when {@code dbName} matches {@code writeDbWhitelist} case-insensitively. */
  public boolean isWriteDbWhitelisted(String dbName) {
    if (dbName == null || dbName.isBlank()) {
      return false;
    }
    String normalized = dbName.trim();
    for (String allowed : writeDbWhitelist) {
      if (allowed != null && allowed.equalsIgnoreCase(normalized)) {
        return true;
      }
    }
    return false;
  }

  /** The catalog the backend metastore treats as its own default, as its clients resolve it. */
  public String backendDefaultCatalogName() {
    if (hiveConf != null) {
      for (String key : BACKEND_CATALOG_CONF_KEYS) {
        String configured = hiveConf.get(key);
        if (configured != null && !configured.isBlank()) {
          return configured.trim();
        }
      }
    }
    return DEFAULT_BACKEND_CATALOG_NAME;
  }
}
