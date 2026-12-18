package dev.igloodb.bridge;

import static org.junit.jupiter.api.Assertions.*;
import java.sql.DriverManager;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandStatementQuery;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.Test;

class ProducerTest {
  @Test void rejectsWritesAndAcceptsSelect() throws Exception {
    String url = "jdbc:h2:mem:flighttest;DB_CLOSE_DELAY=-1";
    try (var connection = DriverManager.getConnection(url, "", ""); var stmt = connection.createStatement()) {
      stmt.execute("CREATE TABLE sample(id INTEGER)");
      stmt.execute("INSERT INTO sample VALUES (1)");
    }
    try (var allocator = new RootAllocator(16 * 1024 * 1024);
         var producer = new Main.Producer(url, 64, allocator, Location.forGrpcInsecure("127.0.0.1", 32010))) {
      var descriptor = FlightDescriptor.command(new byte[] {1});
      var select = CommandStatementQuery.newBuilder().setQuery("SELECT id FROM sample").build();
      assertNotNull(producer.getFlightInfoStatement(select, null, descriptor));
      var delete = CommandStatementQuery.newBuilder().setQuery("DELETE FROM sample").build();
      assertThrows(RuntimeException.class, () -> producer.getFlightInfoStatement(delete, null, descriptor));
    }
    try (var connection = DriverManager.getConnection(url, "", ""); var stmt = connection.createStatement(); var rows = stmt.executeQuery("SELECT COUNT(*) FROM sample")) {
      assertTrue(rows.next()); assertEquals(1, rows.getInt(1));
    }
  }
}
