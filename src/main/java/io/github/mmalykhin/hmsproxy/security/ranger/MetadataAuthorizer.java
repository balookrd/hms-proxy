package io.github.mmalykhin.hmsproxy.security.ranger;

import io.github.mmalykhin.hmsproxy.security.ImpersonationContext;
import java.util.List;

public interface MetadataAuthorizer extends AutoCloseable {
  boolean isDatabaseAllowed(String catalogName, String backendDbName, ImpersonationContext impersonation);

  default AuthorizationDecision checkDatabaseAccess(
      String catalogName,
      String backendDbName,
      ImpersonationContext impersonation
  ) {
    return isDatabaseAllowed(catalogName, backendDbName, impersonation)
        ? AuthorizationDecision.allow()
        : AuthorizationDecision.deny();
  }

  List<String> filterDatabases(String catalogName, List<String> backendDbNames, ImpersonationContext impersonation);

  boolean isTableAllowed(String catalogName, String backendDbName, String tableName, ImpersonationContext impersonation);

  default AuthorizationDecision checkTableAccess(
      String catalogName,
      String backendDbName,
      String tableName,
      ImpersonationContext impersonation
  ) {
    return isTableAllowed(catalogName, backendDbName, tableName, impersonation)
        ? AuthorizationDecision.allow()
        : AuthorizationDecision.deny();
  }

  List<String> filterTables(String catalogName, String backendDbName, List<String> tableNames, ImpersonationContext impersonation);

  @Override
  void close();
}
