package io.github.mmalykhin.hmsproxy.security;

import java.io.IOException;
import java.util.Date;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.security.auth.Subject;
import javax.security.auth.kerberos.KerberosPrincipal;
import javax.security.auth.kerberos.KerberosTicket;
import org.apache.hadoop.security.UserGroupInformation;
import org.junit.Assert;
import org.junit.Test;

public class OutboundKerberosUgiCacheTest {

  @Test
  public void cachesLoggedInUgiRefreshesOnReuseAndReloginsWhenRefreshFails() throws Exception {
    AtomicInteger loginCalls = new AtomicInteger();
    AtomicInteger refreshCalls = new AtomicInteger();
    AtomicBoolean failRefresh = new AtomicBoolean(false);

    OutboundKerberosUgiCache cache = new OutboundKerberosUgiCache(
        (principal, keytab) -> {
          int attempt = loginCalls.incrementAndGet();
          return UserGroupInformation.createRemoteUser("hms-proxy-" + attempt);
        },
        ugi -> {
          refreshCalls.incrementAndGet();
          if (failRefresh.get()) {
            throw new IOException("TGT refresh failed");
          }
        });

    UserGroupInformation first = cache.resolve("hive/proxy@EXAMPLE.COM", "/etc/security/proxy.keytab");
    UserGroupInformation second = cache.resolve("hive/proxy@EXAMPLE.COM", "/etc/security/proxy.keytab");
    Assert.assertSame(first, second);
    Assert.assertEquals(1, loginCalls.get());
    Assert.assertEquals(1, refreshCalls.get());

    failRefresh.set(true);
    UserGroupInformation third = cache.resolve("hive/proxy@EXAMPLE.COM", "/etc/security/proxy.keytab");
    Assert.assertNotSame(first, third);
    Assert.assertEquals(2, loginCalls.get());
    Assert.assertEquals(2, refreshCalls.get());
  }

  @Test
  public void reloginsWhenHadoopCheckTgtIsNoOpAndTicketIsExpired() throws Exception {
    AtomicInteger loginCalls = new AtomicInteger();
    AtomicInteger refreshCalls = new AtomicInteger();
    long now = System.currentTimeMillis();

    OutboundKerberosUgiCache cache = new OutboundKerberosUgiCache(
        (principal, keytab) -> {
          int attempt = loginCalls.incrementAndGet();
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
        // Simulates Hadoop 2.6.0 on Java 17 (HADOOP-10786): checkTGTAndReloginFromKeytab returns silently.
        ugi -> refreshCalls.incrementAndGet());

    UserGroupInformation expired = cache.resolve("hive/proxy@EXAMPLE.COM", "/etc/security/proxy.keytab");
    UserGroupInformation refreshed = cache.resolve("hive/proxy@EXAMPLE.COM", "/etc/security/proxy.keytab");

    Assert.assertNotSame("must replace UGI whose TGT stayed expired after no-op refresh", expired, refreshed);
    Assert.assertEquals(2, loginCalls.get());
    Assert.assertEquals(1, refreshCalls.get());

    UserGroupInformation reused = cache.resolve("hive/proxy@EXAMPLE.COM", "/etc/security/proxy.keytab");
    Assert.assertSame("fresh TGT must be reused without extra logins", refreshed, reused);
    Assert.assertEquals(2, loginCalls.get());
  }
}
