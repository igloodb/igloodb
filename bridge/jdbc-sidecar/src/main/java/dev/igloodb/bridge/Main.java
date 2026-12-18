package dev.igloodb.bridge;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Calendar;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import net.sf.jsqlparser.statement.select.Select;
import org.apache.arrow.adapter.jdbc.ArrowVectorIterator;
import org.apache.arrow.adapter.jdbc.JdbcToArrow;
import org.apache.arrow.adapter.jdbc.JdbcToArrowConfigBuilder;
import org.apache.arrow.adapter.jdbc.JdbcToArrowUtils;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.flight.sql.NoOpFlightSqlProducer;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandStatementQuery;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetTables;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetCatalogs;
import org.apache.arrow.flight.sql.impl.FlightSql.TicketStatementQuery;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorLoader;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.types.pojo.Schema;

public final class Main {
  private Main() {}
  private static String env(String key, String fallback) { return System.getenv().getOrDefault(key, fallback); }
  public static void main(String[] args) throws Exception {
    String url = System.getenv("JDBC_URL");
    if (url == null || url.isBlank()) throw new IllegalArgumentException("JDBC_URL is required");
    int batchSize = Integer.parseInt(env("FETCH_BATCH_SIZE", "65536"));
    long memory = Long.parseLong(env("ARROW_MEMORY_BYTES", "268435456"));
    if (batchSize < 1 || memory < 1) throw new IllegalArgumentException("Invalid limits");
    String host = env("FLIGHT_HOST", "127.0.0.1");
    String token = System.getenv("FLIGHT_BEARER_TOKEN");
    String cert = System.getenv("FLIGHT_TLS_CERT"), key = System.getenv("FLIGHT_TLS_KEY"), ca = System.getenv("FLIGHT_TLS_CA");
    if ((cert == null) != (key == null) || (ca != null && cert == null)) throw new IllegalArgumentException("TLS certificate and key must be configured together; mTLS requires TLS");
    if (token != null && token.isBlank()) throw new IllegalArgumentException("Empty bearer token");
    boolean local = host.equals("127.0.0.1") || host.equals("::1") || host.equals("localhost");
    if (!local && (cert == null || token == null)) throw new IllegalArgumentException("Non-loopback Flight requires TLS and a bearer token");
    int port = Integer.parseInt(env("FLIGHT_PORT", "32010"));
    Location location = cert == null ? Location.forGrpcInsecure(host, port) : Location.forGrpcTls(host, port);
    try (RootAllocator allocator = new RootAllocator(memory);
         Producer producer = new Producer(url, batchSize, allocator, location)) {
      var builder = FlightServer.builder(allocator, location, producer);
      if (token != null) builder.headerAuthenticator(bearerAuthenticator(token));
      if (cert != null) builder.useTls(new java.io.File(cert), new java.io.File(key));
      if (ca != null) builder.useMTlsClientVerification(new java.io.File(ca));
      try (FlightServer server = builder.build().start()) { server.awaitTermination(); }
    }
  }

  static org.apache.arrow.flight.auth2.CallHeaderAuthenticator bearerAuthenticator(String token) {
    byte[] expected = ("Bearer " + token).getBytes(StandardCharsets.UTF_8);
    return headers -> {
      var values = headers.getAll("authorization").iterator();
      if (!values.hasNext()) throw CallStatus.UNAUTHENTICATED.withDescription("Authentication required").toRuntimeException();
      String value = values.next();
      if (values.hasNext() || !java.security.MessageDigest.isEqual(expected, value.getBytes(StandardCharsets.UTF_8))) throw CallStatus.UNAUTHENTICATED.withDescription("Authentication required").toRuntimeException();
      return () -> "team";
    };
  }

  private record Pending(Connection connection, Statement statement, ResultSet result, long created, java.util.concurrent.Semaphore slots) implements AutoCloseable {
    public void close() { try { result.close(); } catch (Exception ignored) {} try { statement.close(); } catch (Exception ignored) {} try { connection.close(); } catch (Exception ignored) {} slots.release(); }
  }

  static final class Producer extends NoOpFlightSqlProducer implements AutoCloseable {
    private final String url; private final int batchSize; private final RootAllocator allocator; private final Location location;
    private final ConcurrentHashMap<String, Pending> pending = new ConcurrentHashMap<>();
    private final java.util.concurrent.Semaphore slots = new java.util.concurrent.Semaphore(128);
    private final java.util.concurrent.ScheduledExecutorService cleaner = Executors.newSingleThreadScheduledExecutor();
    Producer(String url, int batchSize, RootAllocator allocator, Location location) {
      this.url = url; this.batchSize = batchSize; this.allocator = allocator; this.location = location;
      cleaner.scheduleAtFixedRate(() -> pending.forEach((key, value) -> { if (System.nanoTime() - value.created() > TimeUnit.MINUTES.toNanos(5) && pending.remove(key, value)) value.close(); }), 1, 1, TimeUnit.MINUTES);
    }
    private Connection open() throws Exception {
      Connection connection = DriverManager.getConnection(url, env("JDBC_USER", ""), env("JDBC_PASSWORD", ""));
      try { connection.setReadOnly(true); return connection; } catch (Exception failure) { connection.close(); throw failure; }
    }
    private FlightInfo metadataInfo(com.google.protobuf.Message command, Schema schema, FlightDescriptor descriptor) {
      return new FlightInfo(schema, descriptor, List.of(new FlightEndpoint(new Ticket(Any.pack(command).toByteArray()), location)), -1, -1);
    }
    @Override public FlightInfo getFlightInfoCatalogs(CommandGetCatalogs command, CallContext context, FlightDescriptor descriptor) {
      return metadataInfo(command, Schemas.GET_CATALOGS_SCHEMA, descriptor);
    }
    @Override public void getStreamCatalogs(CallContext context, ServerStreamListener listener) {
      try (Connection connection = open(); ResultSet catalogs = connection.getMetaData().getCatalogs(); VectorSchemaRoot root = VectorSchemaRoot.create(Schemas.GET_CATALOGS_SCHEMA, allocator)) {
        root.allocateNew(); var names = (org.apache.arrow.vector.VarCharVector) root.getVector("catalog_name"); int row = 0;
        while (catalogs.next()) { String name = catalogs.getString(1); if (name == null) continue; names.setSafe(row++, name.getBytes(StandardCharsets.UTF_8)); }
        root.setRowCount(row); listener.start(root); listener.putNext(); listener.completed();
      } catch (Exception failure) { listener.error(CallStatus.INTERNAL.withDescription("JDBC catalog discovery failed").toRuntimeException()); }
    }
    @Override public FlightInfo getFlightInfoTables(CommandGetTables command, CallContext context, FlightDescriptor descriptor) {
      return metadataInfo(command, command.getIncludeSchema() ? Schemas.GET_TABLES_SCHEMA : Schemas.GET_TABLES_SCHEMA_NO_SCHEMA, descriptor);
    }
    private String quote(java.sql.DatabaseMetaData metadata, String value) throws Exception {
      String q = metadata.getIdentifierQuoteString();
      if (q == null || q.isBlank() || value == null || value.isBlank()) throw new IllegalArgumentException("Identifier cannot be quoted");
      return q + value.replace(q, q + q) + q;
    }
    private byte[] tableSchema(Connection connection, String catalog, String schema, String table) throws Exception {
      var metadata = connection.getMetaData(); var parts = new java.util.ArrayList<String>();
      if (catalog != null && !catalog.isEmpty() && metadata.supportsCatalogsInDataManipulation()) parts.add(quote(metadata, catalog));
      if (schema != null && !schema.isEmpty() && metadata.supportsSchemasInDataManipulation()) parts.add(quote(metadata, schema));
      parts.add(quote(metadata, table));
      try (Statement statement = connection.createStatement(); ResultSet result = statement.executeQuery("SELECT * FROM " + String.join(".", parts) + " WHERE 1=0")) {
        Schema arrowSchema = JdbcToArrowUtils.jdbcToArrowSchema(result.getMetaData(), JdbcToArrowUtils.getUtcCalendar());
        var output = new java.io.ByteArrayOutputStream();
        org.apache.arrow.vector.ipc.message.MessageSerializer.serialize(new org.apache.arrow.vector.ipc.WriteChannel(java.nio.channels.Channels.newChannel(output)), arrowSchema);
        return output.toByteArray();
      }
    }
    private static void setString(org.apache.arrow.vector.VarCharVector vector, int row, String value) {
      if (value == null) vector.setNull(row); else vector.setSafe(row, value.getBytes(StandardCharsets.UTF_8));
    }
    @Override public void getStreamTables(CommandGetTables command, CallContext context, ServerStreamListener listener) {
      try (Connection connection = open(); ResultSet tables = connection.getMetaData().getTables(command.hasCatalog() ? command.getCatalog() : null, command.hasDbSchemaFilterPattern() ? command.getDbSchemaFilterPattern() : null, command.hasTableNameFilterPattern() ? command.getTableNameFilterPattern() : null, command.getTableTypesCount() == 0 ? null : command.getTableTypesList().toArray(String[]::new)); VectorSchemaRoot root = VectorSchemaRoot.create(command.getIncludeSchema() ? Schemas.GET_TABLES_SCHEMA : Schemas.GET_TABLES_SCHEMA_NO_SCHEMA, allocator)) {
        root.allocateNew(); listener.start(root); int row = 0;
        while (tables.next()) {
          String catalog = tables.getString("TABLE_CAT"), schema = tables.getString("TABLE_SCHEM"), table = tables.getString("TABLE_NAME"), type = tables.getString("TABLE_TYPE");
          setString((org.apache.arrow.vector.VarCharVector) root.getVector("catalog_name"), row, catalog);
          setString((org.apache.arrow.vector.VarCharVector) root.getVector("db_schema_name"), row, schema);
          setString((org.apache.arrow.vector.VarCharVector) root.getVector("table_name"), row, table);
          setString((org.apache.arrow.vector.VarCharVector) root.getVector("table_type"), row, type);
          if (command.getIncludeSchema()) ((org.apache.arrow.vector.VarBinaryVector) root.getVector("table_schema")).setSafe(row, tableSchema(connection, catalog, schema, table));
          row++; if (row == batchSize) { root.setRowCount(row); listener.putNext(); root.clear(); root.allocateNew(); row = 0; }
        }
        if (row > 0) { root.setRowCount(row); listener.putNext(); }
        listener.completed();
      } catch (Exception failure) { listener.error(CallStatus.INTERNAL.withDescription("JDBC table discovery failed").toRuntimeException()); }
    }
    @Override public FlightInfo getFlightInfoStatement(CommandStatementQuery command, CallContext context, FlightDescriptor descriptor) {
      Connection connection = null; Statement statement = null; ResultSet result = null; boolean reserved = false;
      try {
        String sql = command.getQuery();
        if (java.util.regex.Pattern.compile("\\b(insert|update|delete|merge|into|call|copy|execute|create|drop|alter|grant|revoke)\\b", java.util.regex.Pattern.CASE_INSENSITIVE).matcher(sql).find()) throw CallStatus.INVALID_ARGUMENT.withDescription("Potential write rejected").toRuntimeException();
        var statements = CCJSqlParserUtil.parseStatements(sql).getStatements();
        if (statements.size() != 1 || !(statements.get(0) instanceof Select)) throw CallStatus.INVALID_ARGUMENT.withDescription("Only one SELECT is accepted").toRuntimeException();
        if (!slots.tryAcquire()) throw CallStatus.RESOURCE_EXHAUSTED.withDescription("Too many pending queries").toRuntimeException();
        reserved = true;
        connection = open(); statement = connection.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY); statement.setFetchSize(batchSize);
        result = statement.executeQuery(command.getQuery());
        Schema schema = JdbcToArrowUtils.jdbcToArrowSchema(result.getMetaData(), JdbcToArrowUtils.getUtcCalendar());
        String handle = UUID.randomUUID().toString();
        TicketStatementQuery query = TicketStatementQuery.newBuilder().setStatementHandle(ByteString.copyFrom(handle, StandardCharsets.UTF_8)).build();
        Ticket ticket = new Ticket(Any.pack(query).toByteArray());
        FlightInfo info = new FlightInfo(schema, descriptor, List.of(new FlightEndpoint(ticket, location)), -1, -1);
        pending.put(handle, new Pending(connection, statement, result, System.nanoTime(), slots));
        reserved = false;
        return info;
      } catch (Exception failure) {
        if (result != null) try { result.close(); } catch (Exception ignored) {} if (statement != null) try { statement.close(); } catch (Exception ignored) {} if (connection != null) try { connection.close(); } catch (Exception ignored) {} if (reserved) slots.release();
        throw CallStatus.INTERNAL.withDescription("JDBC query failed").toRuntimeException();
      }
    }
    @Override public void getStreamStatement(TicketStatementQuery query, CallContext context, ServerStreamListener listener) {
      Pending item = pending.remove(query.getStatementHandle().toStringUtf8());
      if (item == null) { listener.error(CallStatus.NOT_FOUND.withDescription("Unknown or expired ticket").toRuntimeException()); return; }
      try (item) {
        Schema schema = JdbcToArrowUtils.jdbcToArrowSchema(item.result().getMetaData(), JdbcToArrowUtils.getUtcCalendar());
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator);
             ArrowVectorIterator iterator = JdbcToArrow.sqlToArrowVectorIterator(item.result(), new JdbcToArrowConfigBuilder(allocator, JdbcToArrowUtils.getUtcCalendar()).setTargetBatchSize(batchSize).build())) {
          VectorLoader loader = new VectorLoader(root); listener.start(root);
          while (iterator.hasNext()) {
            try (VectorSchemaRoot input = iterator.next(); ArrowRecordBatch batch = new VectorUnloader(input).getRecordBatch()) { loader.load(batch); listener.putNext(); root.clear(); }
          }
        }
        listener.completed();
      } catch (Exception failure) { listener.error(CallStatus.INTERNAL.withDescription("JDBC stream failed").toRuntimeException()); }
    }
    public void close() { cleaner.shutdownNow(); pending.forEach((key, value) -> { if (pending.remove(key, value)) value.close(); }); }
  }
}
