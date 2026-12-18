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
    Location location = Location.forGrpcInsecure(env("FLIGHT_HOST", "127.0.0.1"), Integer.parseInt(env("FLIGHT_PORT", "32010")));
    try (RootAllocator allocator = new RootAllocator(memory);
         Producer producer = new Producer(url, batchSize, allocator, location);
         FlightServer server = FlightServer.builder(allocator, location, producer).build().start()) {
      server.awaitTermination();
    }
  }

  private record Pending(Connection connection, Statement statement, ResultSet result, long created) implements AutoCloseable {
    public void close() { try { result.close(); } catch (Exception ignored) {} try { statement.close(); } catch (Exception ignored) {} try { connection.close(); } catch (Exception ignored) {} }
  }

  private static final class Producer extends NoOpFlightSqlProducer implements AutoCloseable {
    private final String url; private final int batchSize; private final RootAllocator allocator; private final Location location;
    private final ConcurrentHashMap<String, Pending> pending = new ConcurrentHashMap<>();
    private final java.util.concurrent.ScheduledExecutorService cleaner = Executors.newSingleThreadScheduledExecutor();
    Producer(String url, int batchSize, RootAllocator allocator, Location location) {
      this.url = url; this.batchSize = batchSize; this.allocator = allocator; this.location = location;
      cleaner.scheduleAtFixedRate(() -> pending.forEach((key, value) -> { if (System.nanoTime() - value.created() > TimeUnit.MINUTES.toNanos(5) && pending.remove(key, value)) value.close(); }), 1, 1, TimeUnit.MINUTES);
    }
    private Connection open() throws Exception {
      Connection connection = DriverManager.getConnection(url, env("JDBC_USER", ""), env("JDBC_PASSWORD", ""));
      try { connection.setReadOnly(true); return connection; } catch (Exception failure) { connection.close(); throw failure; }
    }
    @Override public FlightInfo getFlightInfoStatement(CommandStatementQuery command, CallContext context, FlightDescriptor descriptor) {
      Connection connection = null; Statement statement = null; ResultSet result = null;
      try {
        var statements = CCJSqlParserUtil.parseStatements(command.getQuery()).getStatements();
        if (statements.size() != 1 || !(statements.get(0) instanceof Select)) throw CallStatus.INVALID_ARGUMENT.withDescription("Only one SELECT is accepted").toRuntimeException();
        if (pending.size() >= 128) throw CallStatus.RESOURCE_EXHAUSTED.withDescription("Too many pending queries").toRuntimeException();
        connection = open(); statement = connection.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY); statement.setFetchSize(batchSize);
        result = statement.executeQuery(command.getQuery());
        Schema schema = JdbcToArrowUtils.jdbcToArrowSchema(result.getMetaData(), JdbcToArrowUtils.getUtcCalendar());
        String handle = UUID.randomUUID().toString();
        TicketStatementQuery query = TicketStatementQuery.newBuilder().setStatementHandle(ByteString.copyFrom(handle, StandardCharsets.UTF_8)).build();
        Ticket ticket = new Ticket(Any.pack(query).toByteArray());
        FlightInfo info = new FlightInfo(schema, descriptor, List.of(new FlightEndpoint(ticket, location)), -1, -1);
        pending.put(handle, new Pending(connection, statement, result, System.nanoTime()));
        return info;
      } catch (Exception failure) {
        if (result != null) try { result.close(); } catch (Exception ignored) {} if (statement != null) try { statement.close(); } catch (Exception ignored) {} if (connection != null) try { connection.close(); } catch (Exception ignored) {}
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
            try (ArrowRecordBatch batch = new VectorUnloader(iterator.next()).getRecordBatch()) { loader.load(batch); listener.putNext(); root.clear(); }
          }
        }
        listener.completed();
      } catch (Exception failure) { listener.error(CallStatus.INTERNAL.withDescription("JDBC stream failed").toRuntimeException()); }
    }
    public void close() { cleaner.shutdownNow(); pending.forEach((key, value) -> { if (pending.remove(key, value)) value.close(); }); }
  }
}
