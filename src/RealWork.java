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
 *   lookup  one or more lookups that can't use an index, so each reads a whole table, then one row written with the result
 *   notify  one HTTP call to a service that limits its callers: "429, retry after" means wait and call again
 * A record starts with 4 bytes, its number of line items. Writes can be repeated safely, because Kafka delivers a lost batch again.
 */
class RealWork implements AutoCloseable {
  final String kind;
  private Connection db;
  private PreparedStatement order, audit, item, result;
  private final List<PreparedStatement> lookups = new ArrayList<>();
  private final List<Integer> rows = new ArrayList<>(); // of the table each lookup reads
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
    for (JsonNode n : work.path("lookup_rows")) rows.add(n.asInt());
    open();
  }

  private void open() throws SQLException {
    if (db != null) db.close();
    db = connect();
    db.setAutoCommit(false);
    if (kind.equals("lookup")) {
      try (var s = db.createStatement()) {
        s.execute("set max_parallel_workers_per_gather = 0"); // one core per lookup, so that times stay steady
        s.execute("set jit = off");
      }
      db.commit();
      for (int n : rows) lookups.add(db.prepareStatement("select id, body from customers_" + n + " where lower(email) = ?"));
      result = db.prepareStatement("insert into results (part, pos, found) values (?, ?, ?) on conflict (part, pos) do update set found = excluded.found, tries = results.tries + 1");
      return;
    }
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

  /** For the lookups: an empty table of results, and a table of customers of every size the case reads, kept for later runs. The only index is on the id. */
  static void prepare(JsonNode cfg) throws SQLException {
    var sizes = new TreeSet<Integer>();
    for (JsonNode list : cfg.findValues("lookup_rows")) list.forEach(n -> sizes.add(n.asInt()));
    try (var c = connect(); var s = c.createStatement()) {
      s.execute("drop table if exists results");
      s.execute("create table results (part int, pos bigint, found bigint, tries int default 1, primary key (part, pos))");
      for (int n : sizes) {
        try (var r = s.executeQuery("select to_regclass('customers_" + n + "')")) {
          r.next();
          if (r.getString(1) != null) continue;
        }
        s.execute("create table customers_" + n + " (id bigint primary key, email text, body text)");
        s.execute("insert into customers_" + n + " select i, 'Customer' || i || '@example.com', repeat('x', 40) from generate_series(1, " + n + ") i");
        s.execute("vacuum analyze customers_" + n);
      }
    }
  }

  private void lookup(ConsumerRecord<String, byte[]> r) throws SQLException {
    long found = 0;
    for (int i = 0; i < lookups.size(); i++) {
      long who = 1 + Math.floorMod(r.partition() * 7919L + r.offset() * 104729L + i, (long) rows.get(i));
      lookups.get(i).setString(1, "customer" + who + "@example.com");
      try (var x = lookups.get(i).executeQuery()) {
        while (x.next()) found += x.getLong(1);
      }
    }
    if (found == 0) throw new IllegalStateException("a lookup found nothing");
    result.setInt(1, r.partition());
    result.setLong(2, r.offset());
    result.setLong(3, found);
    result.executeUpdate();
    db.commit();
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
    if (kind.equals("lookup")) { lookup(r); return; }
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
