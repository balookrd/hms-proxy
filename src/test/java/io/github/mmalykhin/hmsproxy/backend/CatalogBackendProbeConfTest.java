package io.github.mmalykhin.hmsproxy.backend;

import org.apache.hadoop.hive.conf.HiveConf;
import org.junit.Assert;
import org.junit.Test;

public class CatalogBackendProbeConfTest {

  @Test
  public void buildProbeConfOverridesRetriesAndSocketTimeoutWithoutMutatingBaseConf() {
    HiveConf base = new HiveConf();
    base.set("hive.metastore.client.socket.timeout", "1800s");
    base.set("metastore.client.socket.timeout", "1800s");
    base.set("hive.metastore.connect.retries", "24");
    base.set("metastore.connect.retries", "24");
    base.set("hive.metastore.failure.retries", "24");
    base.set("metastore.failure.retries", "24");
    base.set("hive.metastore.client.connect.retry.delay", "5s");
    base.set("metastore.client.connect.retry.delay", "5s");

    HiveConf probe = CatalogBackend.buildProbeConf(base, 5_000L);

    Assert.assertEquals("5000ms", probe.get("hive.metastore.client.socket.timeout"));
    Assert.assertEquals("5000ms", probe.get("metastore.client.socket.timeout"));
    Assert.assertEquals("1", probe.get("hive.metastore.connect.retries"));
    Assert.assertEquals("1", probe.get("metastore.connect.retries"));
    Assert.assertEquals("0", probe.get("hive.metastore.failure.retries"));
    Assert.assertEquals("0", probe.get("metastore.failure.retries"));
    Assert.assertEquals("1s", probe.get("hive.metastore.client.connect.retry.delay"));
    Assert.assertEquals("1s", probe.get("metastore.client.connect.retry.delay"));

    Assert.assertEquals("1800s", base.get("hive.metastore.client.socket.timeout"));
    Assert.assertEquals("24", base.get("hive.metastore.connect.retries"));
    Assert.assertEquals("24", base.get("hive.metastore.failure.retries"));
    Assert.assertEquals("5s", base.get("hive.metastore.client.connect.retry.delay"));
  }
}
