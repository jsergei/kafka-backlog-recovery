import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.apache.kafka.common.utils.AppInfoParser;

/**
 * The consumer under test, in its own process so that a restart is a real one.
 * Args: case.json, topic (also the group), member number, start number, events file.
 * Takes these commands on standard input: pause and resume (stop fetching but keep polling), freeze and thaw (stop
 * polling), slow FACTOR, hang (the next record never finishes), stop. Writes one JSON event per line.
 *
 * Work is a timed wait. Each record is due a set time after the one before it, so late wake-ups don't add up.
 * With "service" set, each record is instead a blocking call to the stub service in RunCase, which does the waiting.
 * With an "app" named in "work", each record is real work instead, done by RealWork, and record_ms holds the measured times.
 */
public class App {
  static final ObjectMapper JSON = new ObjectMapper();
  static final long EPOCH_US = System.currentTimeMillis() * 1000, NANO = System.nanoTime();
  static PrintWriter events;
  static volatile boolean paused, frozen, hang, stop;
  static volatile double slow = 1;

  /** Milliseconds since 1970, from a clock that never steps back within this process. */
  static double now() { return (EPOCH_US + (System.nanoTime() - NANO) / 1000) / 1000.0; }

  /** Sleeps to a set time. Long sleeps wake up to 5 ms late on macOS, so the last few ms are slept in short steps. */
  static void waitUntil(long nanoTime) throws InterruptedException {
    for (long left; (left = nanoTime - System.nanoTime()) > 0; )
      TimeUnit.NANOSECONDS.sleep(left > 8_000_000 ? left - 6_000_000 : Math.min(left, 1_000_000));
  }

  static ObjectNode event(String kind) { return JSON.createObjectNode().put("e", kind).put("t", now()); }

  static synchronized void write(ObjectNode e) { events.println(e); events.flush(); }

  static double gamma(Random r, double shape) {
    if (shape < 1) return gamma(r, shape + 1) * Math.pow(r.nextDouble(), 1 / shape);
    double d = shape - 1.0 / 3, c = 1 / Math.sqrt(9 * d);
    while (true) {
      double x = r.nextGaussian(), v = Math.pow(1 + c * x, 3);
      if (v > 0 && Math.log(r.nextDouble()) < .5 * x * x + d - d * v + d * Math.log(v)) return d * v;
    }
  }

  /** Processing time of one record in ms, before any slowdown. */
  static double workMs(JsonNode work, Random fresh, long seed, ConsumerRecord<?, ?> r) {
    double mean = work.path("mean_ms").asDouble(), cv = work.path("cv").asDouble(0);
    switch (work.get("times").asText()) {
      case "steady": return mean;
      case "fresh": return cv == 0 ? mean : gamma(fresh, 1 / (cv * cv)) * mean * cv * cv; // new draw on every attempt
      case "fixed": // same draw every time this record is processed
        Random own = new Random(new SplittableRandom(seed * 1_000_003L + r.partition() * 7919L + r.offset()).nextLong());
        return cv == 0 ? mean : gamma(own, 1 / (cv * cv)) * mean * cv * cv;
      case "range": return work.get("from_ms").asDouble() + fresh.nextDouble() * (work.get("to_ms").asDouble() - work.get("from_ms").asDouble());
      default: throw new IllegalArgumentException("unknown times: " + work.get("times"));
    }
  }

  /** One blocking call to the stub service. Returns the delay the service added, which includes any slowdown. */
  static double call(String service, double ms) throws IOException {
    var c = (HttpURLConnection) new URL(service + "/work?ms=" + ms).openConnection(); // the connection is kept open and reused
    try (var in = c.getInputStream()) {
      return Double.parseDouble(new String(in.readAllBytes()));
    }
  }

  static ObjectNode offsets(Map<TopicPartition, Long> m) {
    ObjectNode o = JSON.createObjectNode();
    m.forEach((tp, v) -> o.put("" + tp.partition(), v));
    return o;
  }

  public static void main(String[] args) throws Exception {
    JsonNode cfg = JSON.readTree(new File(args[0]));
    String topic = args[1], bootstrap = System.getenv("BOOTSTRAP");
    int member = Integer.parseInt(args[2]), startNo = Integer.parseInt(args[3]);
    events = new PrintWriter(Files.newBufferedWriter(Path.of(args[4]), StandardOpenOption.CREATE, StandardOpenOption.APPEND));
    JsonNode work = cfg.get("work");
    String save = cfg.get("save").asText();
    boolean guarded = cfg.get("guard_share").asDouble() > 0, selfFeed = cfg.path("self_feed").asBoolean(false);
    boolean pausePoll = cfg.path("pause_poll").asBoolean(false);
    String service = System.getProperty("service"); // null: work is a timed wait
    long seed = cfg.get("seed").asLong(), limitMs = cfg.get("poll_limit_ms").asLong();
    RealWork real = work.has("app") ? new RealWork(work, service) : null;
    Random fresh = new Random(new SplittableRandom(seed * 1009 + member * 101L + startNo).nextLong());

    Thread commands = new Thread(() -> {
      try (var in = new BufferedReader(new InputStreamReader(System.in))) {
        for (String line; (line = in.readLine()) != null; ) {
          String[] w = line.trim().split(" ");
          switch (w[0]) {
            case "pause" -> paused = true;
            case "resume" -> paused = false;
            case "freeze" -> frozen = true;
            case "thaw" -> frozen = false;
            case "hang" -> hang = true;
            case "slow" -> slow = Double.parseDouble(w[1]);
            case "stop" -> stop = true;
          }
          write(event("command").put("command", line.trim()));
        }
      } catch (IOException e) { /* the test runner is gone */ }
      if (!stop) Runtime.getRuntime().halt(3); // never outlive the test runner
    });
    commands.setDaemon(true);
    commands.start();

    Properties p = new Properties();
    p.put("bootstrap.servers", bootstrap);
    p.put("group.id", topic);
    p.put("auto.offset.reset", "earliest");
    p.put("max.poll.records", cfg.get("max_poll_records").asText());
    p.put("max.poll.interval.ms", "" + limitMs);
    p.put("max.partition.fetch.bytes", cfg.get("max_partition_fetch_bytes").asText());
    p.put("enable.auto.commit", "" + save.equals("auto"));
    p.put("auto.commit.interval.ms", cfg.get("auto_commit_interval_ms").asText());
    p.put("group.protocol", cfg.get("protocol").asText());
    if (cfg.has("assignor")) p.put("partition.assignment.strategy", cfg.get("assignor").asText());
    if (cfg.path("fixed_ids").asBoolean(false)) p.put("group.instance.id", "consumer-" + member); // static membership
    if (cfg.get("protocol").asText().equals("classic")) {
      p.put("heartbeat.interval.ms", cfg.get("heartbeat_ms").asText());
      p.put("session.timeout.ms", cfg.get("session_timeout_ms").asText());
    } // the newer protocol takes both from the broker's group settings

    Properties a = new Properties();
    a.put("bootstrap.servers", bootstrap);
    ObjectNode began = event("start").put("member", member).put("start_no", startNo).put("client_version", AppInfoParser.getVersion())
        .put("client_commit", AppInfoParser.getCommitId()).put("java", System.getProperty("java.runtime.version"));
    ObjectNode settings = began.putObject("consumer_settings");
    p.stringPropertyNames().stream().sorted().filter(k -> !k.equals("bootstrap.servers")).forEach(k -> settings.put(k, p.getProperty(k)));
    write(began);
    try (Admin admin = Admin.create(a);
         var feeder = selfFeed ? new KafkaProducer<>(a, new StringSerializer(), new ByteArraySerializer()) : null;
         var consumer = new KafkaConsumer<>(p, new StringDeserializer(), new ByteArrayDeserializer())) {
      var later = Executors.newSingleThreadScheduledExecutor(r -> { Thread t = new Thread(r); t.setDaemon(true); return t; });
      Runnable feed = () -> later.schedule(() -> feeder.send(new ProducerRecord<>(topic, 0, null, new byte[1])), 150, TimeUnit.MILLISECONDS);
      BatchGuard<String, byte[]> guard = guarded ? new BatchGuard<>(Duration.ofMillis(limitMs), cfg.get("guard_share").asDouble()) : null;

      // With a listener, Kafka's newer consumer keeps a removed member's partitions until the next poll(), so that
      // onPartitionsLost can run. Without one it drops them at once. That changes what a late save does.
      if (!cfg.get("listener").asBoolean()) consumer.subscribe(List.of(topic));
      else consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() {
        void log(String kind, Collection<TopicPartition> tps) {
          ObjectNode e = event(kind);
          ArrayNode n = e.putArray("partitions");
          tps.forEach(tp -> n.add(tp.partition()));
          write(e);
        }
        public void onPartitionsAssigned(Collection<TopicPartition> tps) { log("assigned", tps); }
        public void onPartitionsRevoked(Collection<TopicPartition> tps) { log("revoked", tps); }
        public void onPartitionsLost(Collection<TopicPartition> tps) { log("lost", tps); }
      });

      if (selfFeed) feed.run();
      long batchNo = 0;
      boolean wasPaused = false;
      Set<TopicPartition> held = Set.of();
      Map<TopicPartition, Long> unchecked = null; // offsets the last batch should have saved, for the modes that save later
      ExecutorService worker = Executors.newSingleThreadExecutor(r -> { Thread t = new Thread(r); t.setDaemon(true); return t; });
      while (!stop) {
        while (frozen) Thread.sleep(1);
        if (paused) {
          consumer.pause(consumer.assignment());
          wasPaused = true;
        } else if (wasPaused) {
          consumer.resume(consumer.paused());
          wasPaused = false;
          write(event("resumed"));
        }
        double polledAt = now();
        var batch = consumer.poll(Duration.ofMillis(50));
        if (!consumer.assignment().equals(held)) {
          held = Set.copyOf(consumer.assignment());
          ObjectNode e = event("holds").put("count", held.size()).put("member_id", consumer.groupMetadata().memberId());
          ArrayNode n = e.putArray("partitions");
          held.forEach(tp -> n.add(tp.partition()));
          write(e);
        }
        if (batch.isEmpty()) continue;
        double got = now();
        long no = batchNo++;
        write(event("got").put("batch", no).put("polled_at", polledAt).put("size", batch.count()));

        Map<TopicPartition, Long> first = new HashMap<>(), next = new HashMap<>();
        double[] planned = {0};
        long[] due = {System.nanoTime()};
        int[] handled = {0};
        double[] each = new double[batch.count()]; // planned time of each record, for the log
        double[] workedUntil = {got};
        BatchGuard.Handler<String, byte[]> handler = r -> {
          TopicPartition tp = new TopicPartition(r.topic(), r.partition());
          first.putIfAbsent(tp, r.offset());
          if (hang) {
            write(event("hung"));
            Thread.sleep(Long.MAX_VALUE);
          }
          if (real != null) {
            double from = now();
            real.handle(r);
            next.put(tp, r.offset() + 1);
            workedUntil[0] = now();
            planned[0] += each[handled[0]++] = workedUntil[0] - from;
            return;
          }
          double ms = workMs(work, fresh, seed, r) * slow;
          if (service != null) {
            planned[0] += call(service, ms);
          } else {
            planned[0] += ms;
            due[0] += (long) (ms * 1e6);
            waitUntil(due[0]);
          }
          next.put(tp, r.offset() + 1);
          each[handled[0]++] = ms;
          workedUntil[0] = now();
        };

        ObjectNode e = event("batch").put("batch", no).put("polled_at", polledAt).put("got_at", got).put("size", batch.count());
        String result = "ok";
        boolean cut = false;
        int assigned;
        if (guarded) {
          assigned = consumer.assignment().size();
          try {
            cut = guard.process(consumer, batch, handler).cut();
          } catch (CommitFailedException | org.apache.kafka.common.errors.RetriableException x) {
            result = x.getClass().getSimpleName();
          }
        } else if (pausePoll) { // Kafka's documented pattern: pause, work on another thread, keep polling, save, resume
          Future<?> job = worker.submit(() -> { for (var r : batch) handler.handle(r); return null; });
          while (!job.isDone()) {
            consumer.pause(consumer.assignment()); // again each time, in case partitions were added
            if (!consumer.poll(Duration.ofMillis(20)).isEmpty()) throw new IllegalStateException("records arrived while paused");
          }
          job.get();
          assigned = consumer.assignment().size();
          try {
            Map<TopicPartition, OffsetAndMetadata> m = new HashMap<>();
            next.forEach((tp, o) -> m.put(tp, new OffsetAndMetadata(o)));
            consumer.commitSync(m);
          } catch (CommitFailedException | org.apache.kafka.common.errors.RetriableException x) {
            result = x.getClass().getSimpleName();
          }
          consumer.resume(consumer.paused());
        } else {
          for (var r : batch) handler.handle(r);
          assigned = consumer.assignment().size();
          try {
            switch (save) {
              case "sync" -> consumer.commitSync();
              case "sync_offsets" -> {
                Map<TopicPartition, OffsetAndMetadata> m = new HashMap<>();
                next.forEach((tp, o) -> m.put(tp, new OffsetAndMetadata(o)));
                consumer.commitSync(m);
              }
              case "async" -> consumer.commitAsync((o, x) -> write(event("async_result").put("batch", no)
                  .put("result", x == null ? "ok" : x.getClass().getSimpleName()).put("partitions", o == null ? -1 : o.size())));
              case "auto" -> result = "none"; // poll() saves in the background
              default -> throw new IllegalArgumentException("unknown save: " + save);
            }
          } catch (CommitFailedException | org.apache.kafka.common.errors.RetriableException x) {
            result = x.getClass().getSimpleName();
          }
        }
        double end = now();
        e.put("handled", handled[0]).put("cut", cut).put("planned_ms", planned[0]).put("work_ms", workedUntil[0] - got)
            .put("save_from", workedUntil[0]).put("save_to", end).put("save_result", result).put("assigned_at_save", assigned);
        e.set("first", offsets(first));
        e.set("next", offsets(next));
        if (real != null) {
          e.put("refused", real.refused);
          if (real.kind.equals("items")) {
            ArrayNode n = e.putArray("line_items"); // of each record, in the order handled
            int i = 0;
            for (var r : batch) if (i++ < handled[0]) n.add(java.nio.ByteBuffer.wrap(r.value()).getInt());
          }
        }
        if (!work.get("times").asText().equals("steady")) {
          ArrayNode n = e.putArray("record_ms");
          for (int i = 0; i < handled[0]; i++) n.add(Math.round(each[i] * 1000) / 1000.0);
        }
        write(e);

        // Did saved progress really move? Ask the broker, on a separate connection.
        boolean immediate = save.startsWith("sync") || guarded || pausePoll;
        Map<TopicPartition, Long> target = immediate ? next : unchecked;
        long about = immediate ? no : no - 1;
        unchecked = next;
        if (target != null) {
          var query = admin.listConsumerGroupOffsets(topic).partitionsToOffsetAndMetadata();
          var written = new CompletableFuture<Boolean>();
          query.whenComplete((m, x) -> {
            boolean moved = x == null && target.entrySet().stream().allMatch(t -> m.get(t.getKey()) != null && m.get(t.getKey()).offset() >= t.getValue());
            ObjectNode c = event("checked").put("batch", about).put("moved", moved);
            if (x != null) c.put("error", x.toString());
            write(c);
            written.complete(moved);
          });
          if (selfFeed && written.get()) feed.run();
        }
      }
    } catch (Throwable x) {
      write(event("crashed").put("error", x.toString()));
      x.printStackTrace();
      System.exit(2);
    }
    write(event("stopped"));
    System.exit(0);
  }
}
