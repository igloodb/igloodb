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
      stmt.execute("CREATE TABLE sample(item_no INTEGER)");
      stmt.execute("INSERT INTO sample VALUES (1)");
    }
    assertInstanceOf(net.sf.jsqlparser.statement.select.Select.class, net.sf.jsqlparser.parser.CCJSqlParserUtil.parseStatements("SELECT item_no FROM sample").getStatements().get(0));
    try (var connection = DriverManager.getConnection(url, "", "")) {
      connection.setReadOnly(true);
      try (var stmt = connection.createStatement(java.sql.ResultSet.TYPE_FORWARD_ONLY, java.sql.ResultSet.CONCUR_READ_ONLY)) {
        stmt.setFetchSize(64);
        try (var rows = stmt.executeQuery("SELECT item_no FROM sample")) {
          assertNotNull(org.apache.arrow.adapter.jdbc.JdbcToArrowUtils.jdbcToArrowSchema(rows.getMetaData(), org.apache.arrow.adapter.jdbc.JdbcToArrowUtils.getUtcCalendar()));
        }
      }
    }
    try (var allocator = new RootAllocator(16 * 1024 * 1024);
         var producer = new Main.Producer(url, 64, allocator, Location.forGrpcInsecure("127.0.0.1", 32010))) {
      var descriptor = FlightDescriptor.command(new byte[] {1});
      var select = CommandStatementQuery.newBuilder().setQuery("SELECT item_no FROM sample").build();
      assertNotNull(producer.getFlightInfoStatement(select, null, descriptor));
      var delete = CommandStatementQuery.newBuilder().setQuery("DELETE FROM sample").build();
      assertThrows(RuntimeException.class, () -> producer.getFlightInfoStatement(delete, null, descriptor));
      var selectInto = CommandStatementQuery.newBuilder().setQuery("SELECT * INTO copy FROM sample").build();
      assertThrows(RuntimeException.class, () -> producer.getFlightInfoStatement(selectInto, null, descriptor));
    }
    try (var connection = DriverManager.getConnection(url, "", ""); var stmt = connection.createStatement(); var rows = stmt.executeQuery("SELECT COUNT(*) FROM sample")) {
      assertTrue(rows.next()); assertEquals(1, rows.getInt(1));
    }
  }
}
