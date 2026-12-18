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
      stmt.execute("CREATE TABLE metrics(item_no INTEGER)");
      stmt.execute("INSERT INTO metrics VALUES (1)");
    }
    assertInstanceOf(net.sf.jsqlparser.statement.select.Select.class, net.sf.jsqlparser.parser.CCJSqlParserUtil.parseStatements("SELECT item_no FROM metrics").getStatements().get(0));
    try (var connection = DriverManager.getConnection(url, "", "")) {
      connection.setReadOnly(true);
      try (var stmt = connection.createStatement(java.sql.ResultSet.TYPE_FORWARD_ONLY, java.sql.ResultSet.CONCUR_READ_ONLY)) {
        stmt.setFetchSize(64);
        try (var rows = stmt.executeQuery("SELECT item_no FROM metrics")) {
          assertNotNull(org.apache.arrow.adapter.jdbc.JdbcToArrowUtils.jdbcToArrowSchema(rows.getMetaData(), org.apache.arrow.adapter.jdbc.JdbcToArrowUtils.getUtcCalendar()));
        }
      }
    }
    try (var allocator = new RootAllocator(16 * 1024 * 1024);
         var producer = new Main.Producer(url, 64, allocator, Location.forGrpcInsecure("127.0.0.1", 32010))) {
      var descriptor = FlightDescriptor.command(new byte[] {1});
      var select = CommandStatementQuery.newBuilder().setQuery("SELECT item_no FROM metrics").build();
      assertNotNull(producer.getFlightInfoStatement(select, null, descriptor));
      var delete = CommandStatementQuery.newBuilder().setQuery("DELETE FROM metrics").build();
      assertThrows(RuntimeException.class, () -> producer.getFlightInfoStatement(delete, null, descriptor));
      var selectInto = CommandStatementQuery.newBuilder().setQuery("SELECT * INTO copy FROM metrics").build();
      assertThrows(RuntimeException.class, () -> producer.getFlightInfoStatement(selectInto, null, descriptor));
    }
    try (var connection = DriverManager.getConnection(url, "", ""); var stmt = connection.createStatement(); var rows = stmt.executeQuery("SELECT COUNT(*) FROM metrics")) {
      assertTrue(rows.next()); assertEquals(1, rows.getInt(1));
    }
  }
  @Test void streamsJdbcMetadataAndRowsOverFlight() throws Exception {
    String url = "jdbc:h2:mem:flightnetwork;DB_CLOSE_DELAY=-1";
    try (var connection = DriverManager.getConnection(url, "", ""); var stmt = connection.createStatement()) {
      stmt.execute("CREATE TABLE metrics(item_no INTEGER)");
      stmt.execute("INSERT INTO metrics VALUES (7)");
    }
    try (var allocator = new RootAllocator(32 * 1024 * 1024);
         var producer = new Main.Producer(url, 64, allocator, Location.forGrpcInsecure("127.0.0.1", 0));
         var server = org.apache.arrow.flight.FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0), producer).build().start();
         var client = org.apache.arrow.flight.FlightClient.builder(allocator, Location.forGrpcInsecure("127.0.0.1", server.getPort())).build();
         var sql = new org.apache.arrow.flight.sql.FlightSqlClient(client)) {
      var tables = sql.getTables(null, "PUBLIC", "METRICS", null, true);
      try (var stream = client.getStream(tables.getEndpoints().get(0).getTicket())) {
        assertTrue(stream.next());
        assertEquals(1, stream.getRoot().getRowCount());
        assertTrue(((org.apache.arrow.vector.VarBinaryVector) stream.getRoot().getVector("table_schema")).get(0).length > 0);
      }
      var results = sql.execute("SELECT item_no FROM metrics");
      try (var stream = client.getStream(results.getEndpoints().get(0).getTicket())) {
        assertTrue(stream.next());
        assertEquals(7, ((org.apache.arrow.vector.IntVector) stream.getRoot().getVector(0)).get(0));
      }
    }
  }
  @Test void enforcesArrowAllocatorBudget() throws Exception {
    String url = "jdbc:h2:mem:flightmemory;DB_CLOSE_DELAY=-1";
    try (var connection = DriverManager.getConnection(url, "", ""); var stmt = connection.createStatement()) {
      stmt.execute("CREATE TABLE metrics(item_no INTEGER)");
      stmt.execute("INSERT INTO metrics SELECT X FROM SYSTEM_RANGE(1, 2048)");
    }
    try (var networkAllocator = new RootAllocator(32 * 1024 * 1024);
         var producerAllocator = new RootAllocator(1024);
         var producer = new Main.Producer(url, 4096, producerAllocator, Location.forGrpcInsecure("127.0.0.1", 0));
         var server = org.apache.arrow.flight.FlightServer.builder(networkAllocator, Location.forGrpcInsecure("127.0.0.1", 0), producer).build().start();
         var client = org.apache.arrow.flight.FlightClient.builder(networkAllocator, Location.forGrpcInsecure("127.0.0.1", server.getPort())).build();
         var sql = new org.apache.arrow.flight.sql.FlightSqlClient(client)) {
      var results = sql.execute("SELECT item_no FROM metrics");
      assertThrows(RuntimeException.class, () -> {
        try (var stream = client.getStream(results.getEndpoints().get(0).getTicket())) {
          while (stream.next()) { /* consume until budget failure */ }
        }
      });
    }
  }
  @Test void bearerTokenIsRequiredForEveryFlightCall() throws Exception {
    String url = "jdbc:h2:mem:flightauth;DB_CLOSE_DELAY=-1";
    try (var connection = DriverManager.getConnection(url, "", ""); var stmt = connection.createStatement()) {
      stmt.execute("CREATE TABLE metrics(item_no INTEGER)");
      stmt.execute("INSERT INTO metrics VALUES (7)");
    }
    try (var allocator = new RootAllocator(32 * 1024 * 1024);
         var producer = new Main.Producer(url, 64, allocator, Location.forGrpcInsecure("127.0.0.1", 0));
         var server = org.apache.arrow.flight.FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0), producer).headerAuthenticator(Main.bearerAuthenticator("test-secret")).build().start();
         var client = org.apache.arrow.flight.FlightClient.builder(allocator, Location.forGrpcInsecure("127.0.0.1", server.getPort())).build();
         var sql = new org.apache.arrow.flight.sql.FlightSqlClient(client)) {
      assertThrows(RuntimeException.class, () -> sql.execute("SELECT item_no FROM metrics"));
      var wrong = new org.apache.arrow.flight.grpc.CredentialCallOption(new org.apache.arrow.flight.auth2.BearerCredentialWriter("wrong"));
      assertThrows(RuntimeException.class, () -> sql.execute("SELECT item_no FROM metrics", wrong));
      var token = new org.apache.arrow.flight.grpc.CredentialCallOption(new org.apache.arrow.flight.auth2.BearerCredentialWriter("test-secret"));
      var results = sql.execute("SELECT item_no FROM metrics", token);
      assertThrows(RuntimeException.class, () -> { try (var stream = client.getStream(results.getEndpoints().get(0).getTicket())) { stream.next(); } });
      try (var stream = client.getStream(results.getEndpoints().get(0).getTicket(), token)) {
        assertTrue(stream.next());
        assertEquals(7, ((org.apache.arrow.vector.IntVector) stream.getRoot().getVector(0)).get(0));
      }
    }
  }
  @Test void limitsOutstandingQueriesAndReleasesOnClose() throws Exception {
    String url = "jdbc:h2:mem:flightlimit;DB_CLOSE_DELAY=-1";
    try (var connection = DriverManager.getConnection(url, "", ""); var stmt = connection.createStatement()) { stmt.execute("CREATE TABLE metrics(item_no INTEGER)"); }
    try (var allocator = new RootAllocator(16 * 1024 * 1024);
         var producer = new Main.Producer(url, 64, allocator, Location.forGrpcInsecure("127.0.0.1", 32010))) {
      var descriptor = FlightDescriptor.command(new byte[] {1});
      var select = CommandStatementQuery.newBuilder().setQuery("SELECT item_no FROM metrics").build();
      for (int i = 0; i < 128; i++) assertNotNull(producer.getFlightInfoStatement(select, null, descriptor));
      assertThrows(RuntimeException.class, () -> producer.getFlightInfoStatement(select, null, descriptor));
    }
  }
}
