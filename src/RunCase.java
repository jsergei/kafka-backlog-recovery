import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import com.sun.net.httpserver.HttpServer;
import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.*;

/**
 * Runs one case: sends records at a fixed rate, runs the consumers (App) as separate processes, applies the
 * disturbance, and logs the records waiting once a second. Args: case.json, output folder.
 * Writes result.json, and events-MEMBER.jsonl from each consumer.
 * The real applications add three things: a table lock as disturbance, a service that limits its callers, and records that carry their number of line items.
 */
public class RunCase {
  static final ObjectMapper JSON = new ObjectMapper();
  static JsonNode cfg;
  static Path out;
  static String topic;
  static final Map<Integer, Process> apps = new ConcurrentSkipListMap<>();
  static final Map<Integer, Integer> starts = new ConcurrentHashMap<>();
  static final short COPIES = Short.parseShort(System.getenv().getOrDefault("REPLICATION", "1")); // copies of each partition; 3 on the AWS cluster
  static volatile double serviceFactor = 1;
  static String service; // address of the stub service, if this case uses it
  static final long EPOCH_US = System.currentTimeMillis() * 1000, NANO = System.nanoTime();

  static double now() { return (EPOCH_US + (System.nanoTime() - NANO) / 1000) / 1000.0; }

  static void start(int member) throws IOException { start(member, out.resolve("case.json")); }

  static void start(int member, Path settings) throws IOException {
    int no = starts.merge(member, 1, Integer::sum);
    var command = new ArrayList<String>(List.of(ProcessHandle.current().info().command().orElse("java"), "-Xmx256m"));
    if (service != null) command.add("-Dservice=" + service);
    command.addAll(List.of(
        "-Dlog4j2.configurationFile=" + System.getProperty("log4j2.configurationFile"), "-cp", System.getProperty("java.class.path"),
        "App", settings.toString(), topic, "" + member, "" + no, out.resolve("events-" + member + ".jsonl").toString()));
    var b = new ProcessBuilder(command);
    File log = out.resolve("app-" + member + ".log").toFile();
    apps.put(member, b.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log)).start());
  }

  static void tell(Process p, String command) throws IOException {
    p.getOutputStream().write((command + "\n").getBytes());
    p.getOutputStream().flush();
  }

  static void tell(String command) throws IOException {
    for (Process p : apps.values()) tell(p, command);
  }

  /** Slows the work: in the stub service if there is one, otherwise in the consumers. */
  static void slow(double factor) throws IOException {
    if (service != null) serviceFactor = factor; else tell("slow " + factor);
  }

  /** The stub service: answers each call after the delay it asks for, times the current slowdown. */
  static String startService() throws IOException {
    System.setProperty("sun.net.httpserver.nodelay", "true");
    var s = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    s.setExecutor(Executors.newCachedThreadPool(r -> { Thread t = new Thread(r); t.setDaemon(true); return t; }));
    s.createContext("/work", x -> {
      long came = System.nanoTime();
      double ms = Double.parseDouble(x.getRequestURI().getQuery().substring(3)) * serviceFactor;
      long due = came + (long) (ms * 1e6);
      try { App.waitUntil(due - 2_000_000); } catch (InterruptedException e) { return; }
      while (System.nanoTime() < due) Thread.onSpinWait(); // late wake-ups would add up over a batch of calls
      byte[] body = ("" + ms).getBytes();
      x.sendResponseHeaders(200, body.length);
      try (var o = x.getResponseBody()) { o.write(body); }
    });
    s.start();
    return "http://127.0.0.1:" + s.getAddress().getPort();
  }

  /**
   * The notification service: allows a set number of calls a second, and answers the rest with 429 and the wait until the next free place.
   * A caller that comes back in time is served, so one caller at a time gets exactly the allowed rate.
   */
  static String startLimitedService(double perSecond, int burst) throws IOException {
    System.setProperty("sun.net.httpserver.nodelay", "true");
    var s = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    s.setExecutor(Executors.newCachedThreadPool(r -> { Thread t = new Thread(r); t.setDaemon(true); return t; }));
    double[] tokens = {burst}, at = {System.nanoTime()};
    s.createContext("/send", x -> {
      x.getRequestBody().readAllBytes();
      double wait;
      synchronized (tokens) {
        double t = System.nanoTime();
        tokens[0] = Math.min(burst, tokens[0] + (t - at[0]) / 1e9 * perSecond);
        at[0] = t;
        wait = tokens[0] >= 1 ? 0 : (1 - tokens[0]) / perSecond;
        if (wait == 0) tokens[0]--;
      }
      if (wait > 0) x.getResponseHeaders().add("Retry-After-Ms", "" + (long) Math.ceil(wait * 1000));
      x.sendResponseHeaders(wait > 0 ? 429 : 200, -1);
      x.close();
    });
    s.start();
    return "http://127.0.0.1:" + s.getAddress().getPort();
  }

  /** A second session holds an exclusive lock on the orders table, as a change of its columns does. */
  static void lockTable(double seconds, ObjectNode res) throws Exception {
    try (var c = RealWork.connect(); var s = c.createStatement()) {
      c.setAutoCommit(false);
      s.execute("lock table orders in access exclusive mode");
      res.put("locked_at", now());
      Thread.sleep((long) (seconds * 1000));
      c.commit();
      res.put("unlocked_at", now());
    }
  }

  static Collection<MemberDescription> members(Admin admin) throws Exception {
    return admin.describeConsumerGroups(List.of(topic)).describedGroups().get(topic).get().members();
  }

  /** Who holds what just before the disturbance: the assignor in use, and each member id with its partitions, in id order. */
  static void recordMembers(Admin admin, ObjectNode res) throws Exception {
    var group = admin.describeConsumerGroups(List.of(topic)).describedGroups().get(topic).get();
    res.put("assignor", group.partitionAssignor());
    ArrayNode all = res.putArray("members");
    group.members().stream().sorted(Comparator.comparing(MemberDescription::consumerId)).forEach(m -> {
      ObjectNode one = all.addObject().put("id", m.consumerId()).put("fixed_id", m.groupInstanceId().orElse(null));
      ArrayNode n = one.putArray("partitions");
      m.assignment().topicPartitions().forEach(tp -> n.add(tp.partition()));
    });
  }

  /** True once every member holds its equal share. */
  static boolean allAssigned(Admin admin, int consumers, int each) throws Exception {
    try {
      return members(admin).stream().filter(m -> m.assignment().topicPartitions().stream().filter(tp -> tp.topic().equals(topic)).count() == each).count() == consumers;
    } catch (ExecutionException e) {
      return false; // the group does not exist yet
    }
  }

  /** A healthy member of the same group that reads another topic, so the group is never empty. It takes no partitions of ours. */
  static Thread bystander(AtomicBoolean stop, ConcurrentLinkedQueue<String> errors) {
    Thread t = new Thread(() -> {
      Properties q = new Properties();
      q.put("bootstrap.servers", System.getenv("BOOTSTRAP"));
      q.put("group.id", topic);
      q.put("group.protocol", cfg.get("protocol").asText());
      q.put("max.poll.interval.ms", cfg.get("poll_limit_ms").asText());
      if (cfg.get("protocol").asText().equals("classic")) {
        q.put("heartbeat.interval.ms", cfg.get("heartbeat_ms").asText());
        q.put("session.timeout.ms", cfg.get("session_timeout_ms").asText());
      }
      try (var c = new KafkaConsumer<>(q, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
        c.subscribe(List.of(topic + "-other"));
        while (!stop.get()) c.poll(java.time.Duration.ofMillis(50));
      } catch (Exception e) {
        errors.add("bystander: " + e);
      }
    });
    t.start();
    return t;
  }

  public static void main(String[] args) throws Exception {
    cfg = JSON.readTree(new File(args[0]));
    out = Path.of(args[1]);
    topic = cfg.get("id").asText() + "-" + cfg.get("seed").asText() + "-" + System.currentTimeMillis();
    int consumers = cfg.get("consumers").asInt(), partitions = consumers * cfg.get("partitions_per_consumer").asInt();
    double rate = cfg.get("rate_per_consumer").asDouble() * consumers;
    JsonNode dist = cfg.get("disturbance"), slow = cfg.get("slowdown");
    String kind = dist.get("type").asText();
    double seconds = dist.path("seconds").asDouble(0), observe = cfg.get("observe_s").asDouble(), settle = cfg.get("settle_s").asDouble();

    double stall = cfg.path("stall_s").asDouble(0); // stop early once nothing was saved for this long; 0: never
    if (cfg.path("service").asBoolean(false)) service = startService();
    JsonNode work = cfg.get("work");
    String app = work.path("app").asText("");
    if (app.equals("notify")) service = startLimitedService(work.get("calls_per_s").asDouble(), work.get("burst").asInt());
    else if (!app.isEmpty()) RealWork.prepare();

    Properties p = new Properties();
    p.put("bootstrap.servers", System.getenv("BOOTSTRAP"));
    ObjectNode res = JSON.createObjectNode().put("topic", topic).put("started", now());
    ArrayNode lags = res.putArray("lag"), positions = res.putArray("positions"); // positions: seconds, saved offset and end offset of each partition
    ConcurrentLinkedQueue<String> errors = new ConcurrentLinkedQueue<>();
    AtomicBoolean stop = new AtomicBoolean();
    AtomicLong sent = new AtomicLong();
    double[] maxLate = {0};
    Runtime.getRuntime().addShutdownHook(new Thread(() -> apps.values().forEach(Process::destroyForcibly)));

    Properties pp = new Properties();
    pp.putAll(p);
    pp.put("linger.ms", "0");
    pp.put("max.request.size", "2097152");
    try (Admin admin = Admin.create(p); var producer = new KafkaProducer<>(pp, new StringSerializer(), new ByteArraySerializer())) {
      admin.createTopics(List.of(new NewTopic(topic, partitions, COPIES).configs(Map.of("max.message.bytes", "2097152")))).all().get();
      if (cfg.get("protocol").asText().equals("consumer")) {
        var group = new ConfigResource(ConfigResource.Type.GROUP, topic);
        admin.incrementalAlterConfigs(Map.of(group, List.of(
            new AlterConfigOp(new ConfigEntry("consumer.heartbeat.interval.ms", cfg.get("heartbeat_ms").asText()), AlterConfigOp.OpType.SET),
            new AlterConfigOp(new ConfigEntry("consumer.session.timeout.ms", cfg.get("session_timeout_ms").asText()), AlterConfigOp.OpType.SET)))).all().get();
      }
      byte[] value = new byte[cfg.get("record_bytes").asInt()];
      new Random(1).nextBytes(value);
      long[] nextOffset = new long[partitions]; // one producer that never retries out of order, so the count is the offset
      java.util.function.IntFunction<byte[]> make = part -> {
        if (app.isEmpty()) return value;
        byte[] v = value.clone();
        java.nio.ByteBuffer.wrap(v).putInt(RealWork.lineItems(work, cfg.get("seed").asLong(), part, nextOffset[part]++));
        return v;
      };
      Callback sentOk = (m, x) -> { if (x != null) errors.add("producer: " + x); else sent.incrementAndGet(); };
      int prefill = dist.path("records").asInt(0) * consumers; // "backlog": records already waiting at the first start
      for (int i = 0; i < prefill; i++) producer.send(new ProducerRecord<>(topic, i % partitions, null, make.apply(i % partitions)), sentOk);
      producer.flush();

      Thread sender = new Thread(() -> {
        long begin = System.nanoTime();
        for (long n = 0; !stop.get(); n++) {
          long due = begin + (long) (n * 1e9 / rate);
          try { App.waitUntil(due); } catch (InterruptedException e) { return; }
          maxLate[0] = Math.max(maxLate[0], (System.nanoTime() - due) / 1e6);
          producer.send(new ProducerRecord<>(topic, (int) (n % partitions), null, make.apply((int) (n % partitions))), sentOk);
        }
      });
      if (slow.get("factor").asDouble() != 1 && kind.equals("backlog")) res.put("slow_from_start", true);
      double disturbedAt = now();
      Thread bystander = null;
      if (cfg.get("bystander").asBoolean()) {
        admin.createTopics(List.of(new NewTopic(topic + "-other", 1, COPIES))).all().get();
        bystander = bystander(stop, errors);
      }
      for (int m = 0; m < consumers; m++) start(m);
      if (!kind.equals("backlog")) {
        for (long limit = System.nanoTime() + 40_000_000_000L; !allAssigned(admin, consumers, partitions / consumers); Thread.sleep(100))
          if (apps.values().stream().anyMatch(a -> !a.isAlive())) throw new IllegalStateException("a consumer ended early, see its app log");
          else if (System.nanoTime() > limit) throw new IllegalStateException("not all partitions were assigned within 40 s");
      }
      if (rate > 0) sender.start();
      if (!kind.equals("backlog")) Thread.sleep((long) (cfg.get("warmup_s").asDouble() * 1000));

      double factor = slow.get("factor").asDouble();
      if (kind.equals("pause")) {
        disturbedAt = now();
        tell("pause");
        Thread.sleep((long) (seconds * 1000));
        if (factor != 1) slow(factor);
        tell("resume");
      } else if (kind.equals("freeze")) { // one member stops polling; the others take over its partitions
        recordMembers(admin, res);
        disturbedAt = now();
        Process one = apps.get(0);
        tell(one, "freeze");
        Thread.sleep((long) (seconds * 1000));
        tell(one, "thaw");
      } else if (kind.equals("hang")) {
        disturbedAt = now();
        tell("hang");
      } else if (kind.equals("lock")) { // every write waits until the lock is gone; the consumers keep running
        disturbedAt = now();
        lockTable(seconds, res);
      } else if (kind.equals("kill")) { // the process dies in the middle of its work, and a new one starts later
        disturbedAt = now();
        for (Process a : apps.values()) a.destroyForcibly();
        for (Process a : apps.values()) a.waitFor();
        Thread.sleep(Math.max(0, (long) (seconds * 1000 - (now() - disturbedAt))));
        for (int m = 0; m < consumers; m++) start(m);
      } else if (kind.equals("restart")) {
        disturbedAt = now();
        tell("stop");
        for (Process a : apps.values()) if (!a.waitFor(30, TimeUnit.SECONDS)) throw new IllegalStateException("a consumer did not stop");
        res.put("stopped_after_s", (now() - disturbedAt) / 1000);
        Thread.sleep(Math.max(0, (long) (seconds * 1000 - (now() - disturbedAt))));
        for (int m = 0; m < consumers; m++) start(m);
        if (factor != 1) slow(factor);
      } else if (factor != 1) { // "backlog", or "slowdown", where the slow work itself makes the backlog
        slow(factor);
      }
      double from = now(), recoveredAt = -1, slowUntil = slow.path("seconds").asDouble(0) > 0 ? from + slow.get("seconds").asDouble() * 1000 : -1;
      res.put("disturbed_at", disturbedAt).put("observed_from", from);
      if (kind.equals("hang")) {
        while (now() - from < observe * 1000 && !members(admin).isEmpty()) Thread.sleep(20);
        if (now() - from < observe * 1000) res.put("group_empty_at", now());
      }

      Map<TopicPartition, OffsetSpec> ends = new HashMap<>();
      for (int i = 0; i < partitions; i++) ends.put(new TopicPartition(topic, i), OffsetSpec.latest());
      long savedBefore = -1, savedMost = -1;
      double movedAt = from;
      for (int s = 0; now() - from < observe * 1000 && !kind.equals("hang"); s++) {
        Thread.sleep(Math.max(0, (long) (from + s * 1000 - now())));
        if (slowUntil > 0 && now() >= slowUntil) { slow(1); slowUntil = -1; res.put("slow_ended", now()); }
        var saved = admin.listConsumerGroupOffsets(topic).partitionsToOffsetAndMetadata().get();
        var end = admin.listOffsets(ends).all().get();
        long lag = 0, savedNow = 0;
        long[] savedAt = new long[partitions], endAt = new long[partitions];
        for (var e : end.entrySet()) {
          long done = saved.get(e.getKey()) == null ? 0 : saved.get(e.getKey()).offset();
          savedAt[e.getKey().partition()] = done;
          endAt[e.getKey().partition()] = e.getValue().offset();
          savedNow += done;
          lag += e.getValue().offset() - done;
        }
        if (savedBefore < 0) savedBefore = savedNow;
        if (res.has("slow_ended") && !res.has("saved_while_slow")) res.put("saved_while_slow", savedNow - savedBefore);
        if (savedNow > savedMost) { savedMost = savedNow; movedAt = now(); }
        double at = Math.round(now() - from) / 1000.0;
        lags.addArray().add(at).add(lag);
        ArrayNode position = positions.addArray().add(at), savedList = position.addArray(), endList = position.addArray();
        for (int i = 0; i < partitions; i++) { savedList.add(savedAt[i]); endList.add(endAt[i]); }
        for (var a : apps.entrySet()) if (!a.getValue().isAlive()) errors.add("consumer " + a.getKey() + " ended with code " + a.getValue().exitValue());
        if (!errors.isEmpty()) break;
        if (recoveredAt < 0 && s > 0 && lag < Math.max(rate, 1) && !kind.equals("none") && !(kind.equals("slowdown") && slowUntil > 0)) recoveredAt = now();
        if (recoveredAt < 0 && stall > 0 && now() - movedAt > stall * 1000) { res.put("stopped_early", true); break; }
        if (recoveredAt > 0 && settle >= 0 && now() - recoveredAt > settle * 1000) break;
      }
      res.put("ended", now());
      if (recoveredAt > 0) res.put("recovered_after_s", (recoveredAt - from) / 1000);
      stop.set(true);
      sender.join();
      apps.values().forEach(Process::destroyForcibly);
      for (Process a : apps.values()) a.waitFor();
      producer.flush();
      if (bystander != null) {
        bystander.join();
        admin.deleteTopics(List.of(topic + "-other")).all().get();
      }
      admin.deleteTopics(List.of(topic)).all().get();
    } catch (Exception e) {
      errors.add("runner: " + e);
      e.printStackTrace();
    }
    res.put("sent", sent.get()).put("max_send_late_ms", maxLate[0]);
    ArrayNode errs = res.putArray("errors");
    errors.forEach(errs::add);
    JSON.writeValue(out.resolve("result.json").toFile(), res);
    System.exit(errors.isEmpty() ? 0 : 1);
  }
}
