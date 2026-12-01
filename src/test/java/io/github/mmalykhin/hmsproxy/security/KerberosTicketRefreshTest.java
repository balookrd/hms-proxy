package io.github.mmalykhin.hmsproxy.security;

import java.util.Date;
import javax.security.auth.Subject;
import javax.security.auth.kerberos.KerberosKey;
import javax.security.auth.kerberos.KerberosPrincipal;
import javax.security.auth.kerberos.KerberosTicket;
import org.junit.Assert;
import org.junit.Test;

public class KerberosTicketRefreshTest {
  private static final long HOUR_MS = 3_600_000L;

  @Test
  public void doesNotTriggerReloginForFreshLocalTgtOrNonKerberosSubject() {
    long start = 1_700_000_000_000L;
    long end = start + 10 * HOUR_MS;
    Subject subject = new Subject();
    subject.getPrivateCredentials().add(tgt("hive/host@REALM", "krbtgt/REALM@REALM", start, end));

    Assert.assertFalse(KerberosTicketRefresh.needsRelogin(subject, start + 5 * HOUR_MS));
    Assert.assertFalse(KerberosTicketRefresh.needsRelogin(subject, start + 8 * HOUR_MS - 1));
    Assert.assertFalse(KerberosTicketRefresh.needsRelogin(new Subject(), start));
    Assert.assertFalse(KerberosTicketRefresh.needsRelogin(null, start));
  }

  @Test
  public void triggersReloginAtRefreshThresholdAndAfterExpiry() {
    long start = 1_700_000_000_000L;
    long end = start + 10 * HOUR_MS;
    Subject subject = new Subject();
    subject.getPrivateCredentials().add(tgt("hive/host@REALM", "krbtgt/REALM@REALM", start, end));

    Assert.assertTrue(KerberosTicketRefresh.needsRelogin(subject, start + 8 * HOUR_MS));
    Assert.assertTrue(KerberosTicketRefresh.needsRelogin(subject, end + 1_000L));
  }

  @Test
  public void crossRealmTgtDoesNotMaskExpiringLocalTgt() {
    long start = 1_700_000_000_000L;
    Subject subject = new Subject();
    subject.getPrivateCredentials().add(tgt("hive/host@LOCAL", "krbtgt/LOCAL@LOCAL", start, start + 10 * HOUR_MS));
    subject.getPrivateCredentials().add(tgt("hive/host@LOCAL", "krbtgt/REMOTE@LOCAL", start, start + 24 * HOUR_MS));

    Assert.assertTrue(KerberosTicketRefresh.needsRelogin(subject, start + 9 * HOUR_MS));
  }

  @Test
  public void triggersReloginWhenKeytabCredentialsExistWithoutTgt() {
    Subject subject = new Subject();
    subject.getPrivateCredentials().add(
        new KerberosKey(new KerberosPrincipal("hive/host@REALM"), new byte[16], 17, 1));

    Assert.assertTrue(KerberosTicketRefresh.needsRelogin(subject, 1_700_000_000_000L));
  }

  private static KerberosTicket tgt(String client, String server, long startMs, long endMs) {
    return new KerberosTicket(
        new byte[]{1, 2, 3},
        new KerberosPrincipal(client),
        new KerberosPrincipal(server),
        new byte[16],
        17,
        new boolean[7],
        new Date(startMs),
        new Date(startMs),
        new Date(endMs),
        new Date(endMs),
        null);
  }
}
