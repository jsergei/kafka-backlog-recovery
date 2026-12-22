import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import java.io.*;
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
 */
public class RunCase {
  static final ObjectMapper JSON = new ObjectMapper();
  static JsonNode cfg;
  static Path out;
  static String topic;
  static final Map<Integer, Process> apps = new TreeMap<>();
  static final Map<Integer, Integer> starts = new HashMap<>();
  static final long EPOCH_US = System.currentTimeMillis() * 1000, NANO = System.nanoTime();

  static double now() { return (EPOCH_US + (System.nanoTime() - NANO) / 1000) / 1000.0; }

  static void start(int member) throws IOException {
    int no = starts.merge(member, 1, Integer::sum);
    var b = new ProcessBuilder(ProcessHandle.current().info().command().orElse("java"), "-Xmx256m",
        "-Dlog4j2.configurationFile=" + System.getProperty("log4j2.configurationFile"), "-cp", System.getProperty("java.class.path"),
        "App", out.resolve("case.json").toString(), topic, "" + member, "" + no, out.resolve("events-" + member + ".jsonl").toString());
    File log = out.resolve("app-" + member + ".log").toFile();
    apps.put(member, b.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.appendTo(log)).start());
  }

  static void tell(String command) throws IOException {
    for (Process p : apps.values()) {
      p.getOutputStream().write((command + "\n").getBytes());
      p.getOutputStream().flush();
    }
  }

  static boolean allAssigned(Admin admin, int partitions) throws Exception {
    try {
      var d = admin.describeConsumerGroups(List.of(topic)).describedGroups().get(topic).get();
      return d.members().stream().flatMap(m -> m.assignment().topicPartitions().stream()).filter(tp -> tp.topic().equals(topic)).count() == partitions;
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

    Properties p = new Properties();
    p.put("bootstrap.servers", System.getenv("BOOTSTRAP"));
    ObjectNode res = JSON.createObjectNode().put("topic", topic).put("started", now());
    ArrayNode lags = res.putArray("lag");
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
      admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1).configs(Map.of("max.message.bytes", "2097152")))).all().get();
      if (cfg.get("protocol").asText().equals("consumer")) {
        var group = new ConfigResource(ConfigResource.Type.GROUP, topic);
        admin.incrementalAlterConfigs(Map.of(group, List.of(
            new AlterConfigOp(new ConfigEntry("consumer.heartbeat.interval.ms", cfg.get("heartbeat_ms").asText()), AlterConfigOp.OpType.SET),
            new AlterConfigOp(new ConfigEntry("consumer.session.timeout.ms", cfg.get("session_timeout_ms").asText()), AlterConfigOp.OpType.SET)))).all().get();
      }
      byte[] value = new byte[cfg.get("record_bytes").asInt()];
      new Random(1).nextBytes(value);
      Callback sentOk = (m, x) -> { if (x != null) errors.add("producer: " + x); else sent.incrementAndGet(); };
      int prefill = dist.path("records").asInt(0) * consumers; // "backlog": records already waiting at the first start
      for (int i = 0; i < prefill; i++) producer.send(new ProducerRecord<>(topic, i % partitions, null, value), sentOk);
      producer.flush();

      Thread sender = new Thread(() -> {
        long begin = System.nanoTime();
        for (long n = 0; !stop.get(); n++) {
          long due = begin + (long) (n * 1e9 / rate);
          try { App.waitUntil(due); } catch (InterruptedException e) { return; }
          maxLate[0] = Math.max(maxLate[0], (System.nanoTime() - due) / 1e6);
          producer.send(new ProducerRecord<>(topic, (int) (n % partitions), null, value), sentOk);
        }
      });
      if (slow.get("factor").asDouble() != 1 && kind.equals("backlog")) res.put("slow_from_start", true);
      double disturbedAt = now();
      Thread bystander = null;
      if (cfg.get("bystander").asBoolean()) {
        admin.createTopics(List.of(new NewTopic(topic + "-other", 1, (short) 1))).all().get();
        bystander = bystander(stop, errors);
      }
      for (int m = 0; m < consumers; m++) start(m);
      if (!kind.equals("backlog")) {
        for (long limit = System.nanoTime() + 40_000_000_000L; !allAssigned(admin, partitions); Thread.sleep(100))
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
        if (factor != 1) tell("slow " + factor);
        tell("resume");
      } else if (kind.equals("restart")) {
        disturbedAt = now();
        tell("stop");
        for (Process a : apps.values()) if (!a.waitFor(30, TimeUnit.SECONDS)) throw new IllegalStateException("a consumer did not stop");
        res.put("stopped_after_s", (now() - disturbedAt) / 1000);
        Thread.sleep(Math.max(0, (long) (seconds * 1000 - (now() - disturbedAt))));
        for (int m = 0; m < consumers; m++) start(m);
        if (factor != 1) tell("slow " + factor);
      } else if (factor != 1) {
        tell("slow " + factor);
      }
      double from = now(), recoveredAt = -1, slowUntil = slow.path("seconds").asDouble(0) > 0 ? from + slow.get("seconds").asDouble() * 1000 : -1;
      res.put("disturbed_at", disturbedAt).put("observed_from", from);

      Map<TopicPartition, OffsetSpec> ends = new HashMap<>();
      for (int i = 0; i < partitions; i++) ends.put(new TopicPartition(topic, i), OffsetSpec.latest());
      for (int s = 0; now() - from < observe * 1000; s++) {
        Thread.sleep(Math.max(0, (long) (from + s * 1000 - now())));
        if (slowUntil > 0 && now() >= slowUntil) { tell("slow 1"); slowUntil = -1; res.put("slow_ended", now()); }
        var saved = admin.listConsumerGroupOffsets(topic).partitionsToOffsetAndMetadata().get();
        var end = admin.listOffsets(ends).all().get();
        long lag = 0;
        for (var e : end.entrySet()) lag += e.getValue().offset() - (saved.get(e.getKey()) == null ? 0 : saved.get(e.getKey()).offset());
        lags.addArray().add(Math.round(now() - from) / 1000.0).add(lag);
        for (var a : apps.entrySet()) if (!a.getValue().isAlive()) errors.add("consumer " + a.getKey() + " ended with code " + a.getValue().exitValue());
        if (!errors.isEmpty()) break;
        if (recoveredAt < 0 && s > 0 && lag < Math.max(rate, 1) && !kind.equals("none")) recoveredAt = now();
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
