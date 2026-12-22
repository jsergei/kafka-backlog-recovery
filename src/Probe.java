import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import java.io.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.*;

/**
 * Setup check: send at a fixed rate, read back with one consumer group, count
 * lost and repeated records, and time each one. Args: config.json, output dir.
 * Any Kafka client setting can go under "producer" or "consumer" in the config.
 */
public class Probe {
  record Row(long seq, int partition, long offset, long latencyUs) {}

  static Properties client(String bootstrap, JsonNode extra) {
    Properties p = new Properties();
    p.put("bootstrap.servers", bootstrap);
    if (extra != null) extra.properties().forEach(e -> p.put(e.getKey(), e.getValue().asText()));
    return p;
  }

  public static void main(String[] args) throws Exception {
    ObjectMapper json = new ObjectMapper();
    JsonNode cfg = json.readTree(new File(args[0]));
    Path out = Path.of(args[1]);
    String bootstrap = System.getenv("BOOTSTRAP");
    int partitions = cfg.get("partitions").asInt(), consumers = cfg.get("consumers").asInt();
    double rate = cfg.get("records_per_second").asDouble();
    long total = Math.round(rate * cfg.get("duration_s").asDouble());
    int size = cfg.get("record_bytes").asInt();
    String topic = cfg.get("name").asText() + "-" + System.currentTimeMillis();

    ConcurrentLinkedQueue<Row> rows = new ConcurrentLinkedQueue<>();
    ConcurrentLinkedQueue<String> errors = new ConcurrentLinkedQueue<>();
    AtomicLong received = new AtomicLong();
    AtomicBoolean stop = new AtomicBoolean();
    Set<Integer> assigned = ConcurrentHashMap.newKeySet();
    long maxSendLate = 0;

    try (Admin admin = Admin.create(client(bootstrap, null))) {
      admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
      List<Thread> threads = new ArrayList<>();
      for (int i = 0; i < consumers; i++) {
        Thread t = new Thread(() -> {
          Properties p = client(bootstrap, cfg.get("consumer"));
          p.put("group.id", topic);
          p.putIfAbsent("auto.offset.reset", "earliest");
          p.putIfAbsent("enable.auto.commit", "false");
          try (var c = new KafkaConsumer<>(p, new StringDeserializer(), new StringDeserializer())) {
            c.subscribe(List.of(topic));
            while (!stop.get()) {
              var batch = c.poll(Duration.ofMillis(50));
              c.assignment().forEach(tp -> assigned.add(tp.partition()));
              long now = System.nanoTime();
              for (var r : batch) {
                String[] v = r.value().split(",", 3);
                rows.add(new Row(Long.parseLong(v[0]), r.partition(), r.offset(), (now - Long.parseLong(v[1])) / 1000));
                received.incrementAndGet();
              }
              if (!batch.isEmpty()) c.commitSync();
            }
          } catch (Exception e) {
            errors.add("consumer: " + e);
          }
        });
        threads.add(t);
        t.start();
      }
      long limit = System.nanoTime() + 30_000_000_000L;
      while (assigned.size() < partitions && errors.isEmpty() && System.nanoTime() < limit) Thread.sleep(50);
      if (assigned.size() < partitions) errors.add("not all partitions were assigned within 30 s");

      if (errors.isEmpty()) {
        try (var producer = new KafkaProducer<>(client(bootstrap, cfg.get("producer")), new StringSerializer(), new StringSerializer())) {
          long start = System.nanoTime();
          for (long n = 0; n < total; n++) {
            // Latency counts from the planned send time, so a stalled sender is not hidden.
            long due = start + (long) (n * 1e9 / rate), wait = due - System.nanoTime();
            if (wait > 0) TimeUnit.NANOSECONDS.sleep(wait);
            maxSendLate = Math.max(maxSendLate, System.nanoTime() - due);
            String head = n + "," + due + ",";
            producer.send(new ProducerRecord<>(topic, (int) (n % partitions), null, head + "x".repeat(Math.max(0, size - head.length()))),
                (m, e) -> { if (e != null) errors.add("producer: " + e); });
          }
          producer.flush();
        }
        limit = System.nanoTime() + 10_000_000_000L;
        while (received.get() < total && System.nanoTime() < limit) Thread.sleep(50);
        Thread.sleep(500); // leave time for repeats to show up
      }
      stop.set(true);
      for (Thread t : threads) t.join();
      admin.deleteTopics(List.of(topic)).all().get();
    }

    try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(out.resolve("records.csv")))) {
      w.println("seq,partition,offset,latency_us");
      rows.stream().sorted(Comparator.comparingLong(Row::seq))
          .forEach(r -> w.println(r.seq() + "," + r.partition() + "," + r.offset() + "," + r.latencyUs()));
    }
    long unique = rows.stream().mapToLong(Row::seq).distinct().count();
    ObjectNode res = json.createObjectNode();
    res.put("ok", errors.isEmpty() && unique == total && rows.size() == total);
    res.put("sent", total).put("received", rows.size()).put("missing", total - unique).put("repeated", rows.size() - unique);
    res.put("max_send_delay_ms", maxSendLate / 1e6);
    ObjectNode per = res.putObject("latency_ms_by_partition");
    for (int i = 0; i < partitions; i++) {
      final int part = i;
      long[] l = rows.stream().filter(r -> r.partition() == part).mapToLong(Row::latencyUs).sorted().toArray();
      ObjectNode o = per.putObject("" + i).put("records", l.length);
      if (l.length > 0) o.put("p50", l[l.length / 2] / 1e3).put("p99", l[(int) (l.length * .99)] / 1e3).put("max", l[l.length - 1] / 1e3);
    }
    ArrayNode errs = res.putArray("errors");
    errors.forEach(errs::add);
    json.writerWithDefaultPrettyPrinter().writeValue(out.resolve("result.json").toFile(), res);
    System.exit(res.get("ok").asBoolean() ? 0 : 1);
  }
}
