package io.github.mmalykhin.hmsproxy.routing;

import io.github.mmalykhin.hmsproxy.security.LoginSubjects;
import java.io.IOException;
import java.util.Date;
import java.util.concurrent.atomic.AtomicInteger;
import javax.security.auth.Subject;
import javax.security.auth.kerberos.KerberosPrincipal;
import javax.security.auth.kerberos.KerberosTicket;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.Assert;
import org.junit.Test;

public class KeytabUgiProviderTest {
  private static final String PRINCIPAL = "hms/host@EXAMPLE.COM";
  private static final String KEYTAB = "/etc/security/keytabs/hms.keytab";

  @Test
  public void reusesFirstKeytabLoginAndRefreshesTicketBeforeEveryReuse() throws Exception {
    AtomicInteger logins = new AtomicInteger();
    AtomicInteger refreshes = new AtomicInteger();
    UserGroupInformation ugi = UserGroupInformation.createRemoteUser("hms-proxy");
    KeytabUgiProvider provider = new KeytabUgiProvider(
        (principal, keytab) -> {
          logins.incrementAndGet();
          return ugi;
        },
        loggedIn -> refreshes.incrementAndGet());

    Assert.assertSame(ugi, provider.get(PRINCIPAL, KEYTAB));
    Assert.assertSame(ugi, provider.get(PRINCIPAL, KEYTAB));
    Assert.assertSame(ugi, provider.get(PRINCIPAL, KEYTAB));

    Assert.assertEquals(1, logins.get());
    Assert.assertEquals(2, refreshes.get());
  }

  @Test
  public void logsInAgainWhenPrincipalOrKeytabChanges() throws Exception {
    AtomicInteger logins = new AtomicInteger();
    KeytabUgiProvider provider = new KeytabUgiProvider(
        (principal, keytab) -> {
          return UserGroupInformation.createRemoteUser("hms-proxy-" + logins.incrementAndGet());
        },
        loggedIn -> { });

    provider.get(PRINCIPAL, KEYTAB);
    provider.get(PRINCIPAL, KEYTAB);
    provider.get("other/host@EXAMPLE.COM", KEYTAB);
    provider.get("other/host@EXAMPLE.COM", "/etc/security/keytabs/other.keytab");

    Assert.assertEquals(3, logins.get());
  }

  @Test
  public void dropsCachedLoginWhenTicketRefreshFails() throws Exception {
    AtomicInteger logins = new AtomicInteger();
    AtomicInteger refreshes = new AtomicInteger();
    KeytabUgiProvider provider = new KeytabUgiProvider(
        (principal, keytab) -> {
          return UserGroupInformation.createRemoteUser("hms-proxy-" + logins.incrementAndGet());
        },
        loggedIn -> {
          if (refreshes.incrementAndGet() == 1) {
            throw new IOException("simulated expired keytab");
          }
        });

    provider.get(PRINCIPAL, KEYTAB);
    try {
      provider.get(PRINCIPAL, KEYTAB);
      Assert.fail("expected the refresh failure to propagate");
    } catch (IOException expected) {
      Assert.assertEquals("simulated expired keytab", expected.getMessage());
    }
    provider.get(PRINCIPAL, KEYTAB);

    Assert.assertEquals("a failed refresh must force a fresh keytab login", 2, logins.get());
    Assert.assertEquals(1, refreshes.get());
  }

  @Test
  public void reloginsWhenHadoopCheckTgtIsNoOpAndTicketIsExpired() throws Exception {
    AtomicInteger logins = new AtomicInteger();
    long now = System.currentTimeMillis();
    KeytabUgiProvider provider = new KeytabUgiProvider(
        (principal, keytab) -> {
          int attempt = logins.incrementAndGet();
          UserGroupInformation ugi = UserGroupInformation.createRemoteUser("hms-proxy-" + attempt);
          Subject subject = LoginSubjects.of(ugi);
          long start = attempt == 1 ? now - 10 * 3_600_000L : now;
          long end = attempt == 1 ? now - 60_000L : now + 10 * 3_600_000L;
          subject.getPrivateCredentials().add(new KerberosTicket(
              new byte[]{1, 2, 3},
              new KerberosPrincipal(principal),
              new KerberosPrincipal("krbtgt/EXAMPLE.COM@EXAMPLE.COM"),
              new byte[16],
              17,
              new boolean[7],
              new Date(start),
              new Date(start),
              new Date(end),
              new Date(end),
              null));
          return ugi;
        },
        loggedIn -> { });

    UserGroupInformation expired = provider.get(PRINCIPAL, KEYTAB);
    UserGroupInformation refreshed = provider.get(PRINCIPAL, KEYTAB);

    Assert.assertNotSame(expired, refreshed);
    Assert.assertEquals(2, logins.get());
    Assert.assertSame(refreshed, provider.get(PRINCIPAL, KEYTAB));
    Assert.assertEquals(2, logins.get());
  }
}
