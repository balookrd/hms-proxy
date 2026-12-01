package io.github.mmalykhin.hmsproxy.security;

import java.util.Comparator;
import java.util.Date;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import javax.security.auth.Subject;
import javax.security.auth.kerberos.KerberosKey;
import javax.security.auth.kerberos.KerberosPrincipal;
import javax.security.auth.kerberos.KerberosTicket;
import javax.security.auth.kerberos.KeyTab;

/**
 * Checks whether a keytab-backed {@link Subject} needs a fresh Kerberos login.
 *
 * <p>Hadoop 2.6 {@code UserGroupInformation(Subject)} sets {@code isKeytab} only when
 * {@link KerberosKey} is present in private credentials (HADOOP-10786), whereas modern JDKs store
 * {@link KeyTab}. As a result, {@code checkTGTAndReloginFromKeytab()} returns silently without
 * renewing an expired TGT. Inspecting the {@link Subject}'s {@link KerberosTicket} directly
 * detects that no-op so callers can force a fresh keytab login.
 */
public final class KerberosTicketRefresh {
  private static final double TGT_REFRESH_WINDOW_FRACTION = 0.8d;

  private KerberosTicketRefresh() {
  }

  public static boolean needsRelogin(Subject subject) {
    return needsRelogin(subject, System.currentTimeMillis());
  }

  public static boolean needsRelogin(Subject subject, long nowMs) {
    if (subject == null) {
      return false;
    }
    Set<KerberosTicket> tickets = subject.getPrivateCredentials(KerberosTicket.class);
    Optional<KerberosTicket> tgt = latestTgt(tickets, KerberosTicketRefresh::isLocalTgt)
        .or(() -> latestTgt(tickets, KerberosTicketRefresh::isTgt));
    if (tgt.isPresent()) {
      return isPastRefreshWindow(tgt.get(), nowMs);
    }
    return hasKeytabCredentials(subject) || hasDestroyedTgt(tickets);
  }

  private static boolean isPastRefreshWindow(KerberosTicket ticket, long nowMs) {
    Date end = ticket.getEndTime();
    if (end == null) {
      return true;
    }
    long endMs = end.getTime();
    if (nowMs >= endMs) {
      return true;
    }
    Date start = ticket.getStartTime();
    if (start != null) {
      long startMs = start.getTime();
      if (endMs > startMs) {
        long refreshAtMs = startMs + (long) ((endMs - startMs) * TGT_REFRESH_WINDOW_FRACTION);
        return nowMs >= refreshAtMs;
      }
    }
    return false;
  }

  private static Optional<KerberosTicket> latestTgt(
      Set<KerberosTicket> tickets,
      Predicate<KerberosTicket> filter
  ) {
    return tickets.stream()
        .filter(ticket -> ticket != null && !ticket.isDestroyed())
        .filter(filter)
        .filter(ticket -> ticket.getEndTime() != null)
        .max(Comparator.comparingLong(ticket -> ticket.getEndTime().getTime()));
  }

  private static boolean hasKeytabCredentials(Subject subject) {
    return !subject.getPrivateCredentials(KeyTab.class).isEmpty()
        || !subject.getPrivateCredentials(KerberosKey.class).isEmpty();
  }

  private static boolean hasDestroyedTgt(Set<KerberosTicket> tickets) {
    return tickets.stream().anyMatch(ticket -> ticket != null && ticket.isDestroyed());
  }

  private static boolean isTgt(KerberosTicket ticket) {
    KerberosPrincipal server = ticket.getServer();
    return server != null && server.getName() != null && server.getName().startsWith("krbtgt/");
  }

  private static boolean isLocalTgt(KerberosTicket ticket) {
    if (!isTgt(ticket)) {
      return false;
    }
    KerberosPrincipal server = ticket.getServer();
    String serviceRealm = server.getName().substring("krbtgt/".length());
    int realmSeparator = serviceRealm.indexOf('@');
    return realmSeparator > 0
        && serviceRealm.substring(0, realmSeparator).equals(server.getRealm());
  }
}
