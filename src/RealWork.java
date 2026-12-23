import com.fasterxml.jackson.databind.JsonNode;
import java.net.*;
import java.net.http.*;
import java.nio.ByteBuffer;
import java.sql.*;
import java.util.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * The work of the three real applications, one blocking call per record as in ordinary consumer code.
 *   orders  one transaction: an order row and an audit row in PostgreSQL
 *   items   one transaction: an order row and one row for each of its line items, one statement at a time
 *   notify  one HTTP call to a service that limits its callers: "429, retry after" means wait and call again
 * A record starts with 4 bytes, its number of line items. Writes can be repeated safely, because Kafka delivers a lost batch again.
 */
class RealWork implements AutoCloseable {
  final String kind;
  private Connection db;
  private PreparedStatement order, audit, item;
  private HttpClient http;
  private URI service;
  long refused; // answers 429 so far
  private final int reconnect; // calibration only: a new database connection after this many records; 0: never
  private long handled;

  RealWork(JsonNode work, String serviceUrl) throws Exception {
    kind = work.get("app").asText();
    reconnect = work.path("reconnect_every").asInt(0);
    if (kind.equals("notify")) {
      http = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
      service = URI.create(serviceUrl + "/send");
      return;
    }
    open();
  }

  private void open() throws SQLException {
    if (db != null) db.close();
    db = connect();
    db.setAutoCommit(false);
    order = db.prepareStatement("insert into orders (part, pos, customer, body) values (?, ?, ?, ?) on conflict (part, pos) do update set body = excluded.body, tries = orders.tries + 1");
    audit = db.prepareStatement("insert into audit (part, pos, note) values (?, ?, ?)");
    item = db.prepareStatement("insert into items (part, pos, line, product, amount) values (?, ?, ?, ?, ?) on conflict (part, pos, line) do update set amount = excluded.amount");
  }

  static Connection connect() throws SQLException {
    return DriverManager.getConnection(System.getenv("DATABASE_URL"));
  }

  /** Empty tables for one run. */
  static void prepare() throws SQLException {
    try (var c = connect(); var s = c.createStatement()) {
      s.execute("drop table if exists items, audit, orders");
      s.execute("create table orders (part int, pos bigint, customer int, body bytea, tries int default 1, primary key (part, pos))");
      s.execute("create table audit (id bigserial primary key, part int, pos bigint, note text, at timestamptz default now())");
      s.execute("create table items (part int, pos bigint, line int, product int, amount int, primary key (part, pos, line))");
    }
  }

  /** Line items of the record at this offset: always the same for the same run, partition and offset. Most orders have few, some very many. */
  static int lineItems(JsonNode work, long seed, int partition, long offset) {
    if (!work.get("app").asText().equals("items")) return 0;
    Random own = new Random(new SplittableRandom(seed * 1_000_003L + partition * 7919L + offset).nextLong());
    double sigma = work.get("items_sigma").asDouble();
    return (int) Math.min(work.get("items_most").asInt(), Math.max(1, Math.round(work.get("items_median").asDouble() * Math.exp(sigma * own.nextGaussian()))));
  }

  void handle(ConsumerRecord<String, byte[]> r) throws Exception {
    if (kind.equals("notify")) { send(r); return; }
    if (reconnect > 0 && handled > 0 && handled % reconnect == 0) open();
    handled++;
    order.setInt(1, r.partition());
    order.setLong(2, r.offset());
    order.setInt(3, (int) (r.offset() % 1000));
    order.setBytes(4, r.value());
    order.executeUpdate();
    if (kind.equals("orders")) {
      audit.setInt(1, r.partition());
      audit.setLong(2, r.offset());
      audit.setString(3, "order received");
      audit.executeUpdate();
    } else {
      int items = ByteBuffer.wrap(r.value()).getInt();
      for (int i = 0; i < items; i++) {
        item.setInt(1, r.partition());
        item.setLong(2, r.offset());
        item.setInt(3, i);
        item.setInt(4, i * 31 % 997);
        item.setInt(5, 1 + i % 5);
        item.executeUpdate();
      }
    }
    db.commit();
  }

  private void send(ConsumerRecord<String, byte[]> r) throws Exception {
    var request = HttpRequest.newBuilder(service).header("Idempotency-Key", r.partition() + "-" + r.offset()).POST(HttpRequest.BodyPublishers.ofByteArray(r.value())).build();
    while (true) {
      var answer = http.send(request, HttpResponse.BodyHandlers.discarding());
      if (answer.statusCode() == 200) return;
      if (answer.statusCode() != 429) throw new IllegalStateException("the service answered " + answer.statusCode());
      refused++;
      Thread.sleep(Long.parseLong(answer.headers().firstValue("Retry-After-Ms").orElseThrow()));
    }
  }

  @Override public void close() throws Exception {
    if (db != null) db.close();
  }
}
