package io.github.mmalykhin.hmsproxy.app;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.log4j.AppenderSkeleton;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import org.apache.log4j.spi.LoggingEvent;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class HmsProxyApplicationTest {

  @Rule
  public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Test
  public void logsStartupConfigFailureBeforeRethrowing() throws Exception {
    Path configFile = temporaryFolder.newFile("invalid-hms-proxy.properties").toPath();
    Files.writeString(configFile, String.join("\n",
        "server.name=test-proxy",
        "server.port=9085",
        "synthetic-read-lock.store.mode=IN_MEMORY",
        "catalogs=cat1",
        "catalog.cat1.description=Test catalog",
        "catalog.cat1.location-uri=hdfs://localhost/warehouse",
        "catalog.cat1.conf.fs.defaultFS=hdfs://localhost",
        "catalog.cat1.conf.hive.metastore.uris=thrift://localhost:9083",
        "catalog.removed.merge-with-default=true"
    ));

    Logger logger = Logger.getLogger(HmsProxyApplication.class);
    List<LoggingEvent> events = new ArrayList<>();
    AppenderSkeleton appender = new AppenderSkeleton() {
      @Override
      protected void append(LoggingEvent event) {
        events.add(event);
      }

      @Override
      public void close() {
      }

      @Override
      public boolean requiresLayout() {
        return false;
      }
    };
    logger.addAppender(appender);
    try {
      try {
        HmsProxyApplication.main(new String[]{configFile.toString()});
        fail("Expected IllegalArgumentException for unconsumed catalog property");
      } catch (IllegalArgumentException expected) {
        assertTrue("Unexpected message: " + expected.getMessage(),
            expected.getMessage().contains("catalog.removed.merge-with-default"));
      }

      LoggingEvent errorEvent = events.stream()
          .filter(e -> e.getLevel() == Level.ERROR)
          .findFirst()
          .orElse(null);
      assertNotNull("Expected startup failure to be logged at ERROR level", errorEvent);
      assertEquals(Level.ERROR, errorEvent.getLevel());
      assertTrue(String.valueOf(errorEvent.getRenderedMessage()).contains("catalog.removed.merge-with-default"));
      assertNotNull("Expected Throwable stack trace in ERROR log event", errorEvent.getThrowableInformation());
    } finally {
      logger.removeAppender(appender);
    }
  }
}
