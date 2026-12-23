import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

/**
 * Runs one case of the round built from public reports. Same consumers (App), same logs and same result.json as RunCase, but whole groups at Kafka's
 * real five-minute limit. Args: case.json, output folder. The disturbance is one of
 *   down    every consumer is killed. Once the group has noticed, the records of the whole downtime are there, and the consumers start again, start_gap_s apart
 *   spike   a number of records lands on partition 0 at once
 *   deploy  consumers are replaced one after another by a version with other work. Later, if asked for: more consumers, then other settings for all
 * A run ends when the lag is back under recovered_lag_s seconds of arrivals, when one partition fails to save give_up full batches in a row, or when the time is over.
 */
public class RunReport {
  static final ObjectMapper JSON = RunCase.JSON;
  static double grace = 30; // seconds: a consumer told to stop finishes its batch, and is killed after this time, as Kubernetes does by default
  static final Set<Integer> meantToBeDown = ConcurrentHashMap.newKeySet();
  static ArrayNode actions;

  static synchronized void did(String what, int member) { actions.addObject().put("t", RunCase.now()).put("what", what).put("member", member); }

  /** The case with some settings changed, as its own file. */
  static Path version(JsonNode cfg, JsonNode changes, String name) throws IOException {
    ObjectNode c = cfg.deepCopy();
    c.setAll((ObjectNode) changes);
    Path f = RunCase.out.resolve(name);
    JSON.writerWithDefaultPrettyPrinter().writeValue(f.toFile(), c);
    return f;
  }

  static void start(int member, Path file) throws IOException {
    RunCase.start(member, file);
    meantToBeDown.remove(member);
    did("start", member);
  }

  static void stop(int member) throws Exception {
    meantToBeDown.add(member);
    did("stop", member);
    Process p = RunCase.apps.get(member);
    RunCase.tell(p, "stop");
    if (!p.waitFor((long) (grace * 1000), TimeUnit.MILLISECONDS)) {
      p.destroyForcibly().waitFor();
      did("killed", member);
    } else did("stopped", member);
  }

  static void sleepUntil(double at) throws InterruptedException { Thread.sleep(Math.max(0, (long) (at - RunCase.now()))); }

  /** Reads what the consumers have logged since the last look, and counts full batches in a row that were not saved, by partition. */
  static class Failures {
    final Map<Integer, Long> read = new HashMap<>();
    final Map<String, Integer> inARow = new HashMap<>();
    final double from;
    final int full;
    Failures(double from, int full) { this.from = from; this.full = full; }

    int most(int consumers) throws IOException {
      List<JsonNode> batches = new ArrayList<>();
      for (int m = 0; m < consumers; m++) {
        Path f = RunCase.out.resolve("events-" + m + ".jsonl");
        if (!Files.exists(f)) continue;
        try (var in = new RandomAccessFile(f.toFile(), "r")) {
          in.seek(read.getOrDefault(m, 0L));
          byte[] b = new byte[(int) (in.length() - in.getFilePointer())];
          in.readFully(b);
          int end = b.length;
          while (end > 0 && b[end - 1] != '\n') end--; // the last line may not be complete yet
          read.merge(m, (long) end, Long::sum);
          for (String line : new String(b, 0, end).split("\n")) {
            if (!line.contains("\"e\":\"batch\"")) continue;
            JsonNode e = JSON.readTree(line);
            if (e.get("polled_at").asDouble() >= from) batches.add(e);
          }
        }
      }
      batches.sort(Comparator.comparingDouble(e -> e.get("save_to").asDouble()));
      for (JsonNode e : batches) {
        boolean ok = e.get("save_result").asText().equals("ok");
        if (ok) e.get("next").fieldNames().forEachRemaining(p -> inARow.put(p, 0));
        else if (e.get("size").asInt() >= full) e.get("next").fieldNames().forEachRemaining(p -> inARow.merge(p, 1, Integer::sum));
      }
      return inARow.values().stream().max(Integer::compare).orElse(0);
    }
  }

  public static void main(String[] args) throws Exception {
    JsonNode cfg = RunCase.cfg = JSON.readTree(new File(args[0]));
    Path out = RunCase.out = Path.of(args[1]);
    String topic = RunCase.topic = cfg.get("id").asText() + "-" + cfg.get("seed").asText() + "-" + System.currentTimeMillis();
    int consumers = cfg.get("consumers").asInt(), partitions = cfg.get("partitions").asInt();
    double rate = cfg.get("rate_per_partition").asDouble() * partitions, observe = cfg.get("observe_s").asDouble();
    JsonNode dist = cfg.get("disturbance");
    String kind = dist.get("type").asText();
    int giveUp = kind.equals("deploy") ? 0 : cfg.path("give_up").asInt(0);
    grace = cfg.path("grace_s").asDouble(30);
    double enough = kind.equals("deploy") ? 0 : cfg.path("recovered_lag_s").asDouble(0) * rate; // a deployment is watched to the end
    if (cfg.get("work").has("app")) RealWork.prepare(cfg);

    ObjectNode res = JSON.createObjectNode().put("topic", topic).put("started", RunCase.now());
    ArrayNode lags = res.putArray("lag"), positions = res.putArray("positions");
    actions = res.putArray("actions");
    ConcurrentLinkedQueue<String> errors = new ConcurrentLinkedQueue<>();
    AtomicBoolean over = new AtomicBoolean();
    AtomicLong sent = new AtomicLong();
    double[] maxLate = {0};
    Runtime.getRuntime().addShutdownHook(new Thread(() -> RunCase.apps.values().forEach(Process::destroyForcibly)));

    Properties p = new Properties();
    p.put("bootstrap.servers", System.getenv("BOOTSTRAP"));
    Properties pp = new Properties();
    pp.putAll(p);
    pp.put("linger.ms", "0");
    Path first = Path.of(args[0]);
    int[] running = {consumers};
    try (Admin admin = Admin.create(p); var producer = new KafkaProducer<>(pp, new StringSerializer(), new ByteArraySerializer())) {
      admin.createTopics(List.of(new NewTopic(topic, partitions, RunCase.COPIES))).all().get();
      byte[] value = new byte[cfg.get("record_bytes").asInt()];
      new Random(1).nextBytes(value);
      Callback sentOk = (m, x) -> { if (x != null) errors.add("producer: " + x); else sent.incrementAndGet(); };
      Thread sender = new Thread(() -> {
        long begin = System.nanoTime();
        for (long n = 0; !over.get(); n++) {
          long due = begin + (long) (n * 1e9 / rate);
          try { App.waitUntil(due); } catch (InterruptedException e) { return; }
          maxLate[0] = Math.max(maxLate[0], (System.nanoTime() - due) / 1e6);
          producer.send(new ProducerRecord<>(topic, (int) (n % partitions), null, value), sentOk);
        }
      });
      int prefill = kind.equals("none") ? dist.path("records").asInt(0) : 0; // calibration: records for every partition, sent at once when the group is complete
      for (int m = 0; m < consumers; m++) start(m, first);
      for (long limit = System.nanoTime() + 90_000_000_000L; !RunCase.allAssigned(admin, consumers, partitions / consumers); Thread.sleep(200))
        if (RunCase.apps.values().stream().anyMatch(a -> !a.isAlive())) throw new IllegalStateException("a consumer ended early, see its app log");
        else if (System.nanoTime() > limit) throw new IllegalStateException("not all partitions were assigned within 90 s");
      if (rate > 0) sender.start();
      for (int i = 0; i < prefill * partitions; i++) producer.send(new ProducerRecord<>(topic, i % partitions, null, value), sentOk);
      producer.flush();
      double from = RunCase.now(), disturbedAt = from;
      if (!kind.equals("none")) {
        Thread.sleep((long) (cfg.get("warmup_s").asDouble() * 1000));
        RunCase.recordMembers(admin, res);
        from = disturbedAt = RunCase.now();
      }

      Thread operator = null;
      if (kind.equals("down")) {
        for (int m = 0; m < consumers; m++) { meantToBeDown.add(m); did("kill", m); }
        for (Process a : RunCase.apps.values()) a.destroyForcibly();
        for (Process a : RunCase.apps.values()) a.waitFor();
        for (long limit = System.nanoTime() + 180_000_000_000L; !RunCase.members(admin).isEmpty(); Thread.sleep(500))
          if (System.nanoTime() > limit) throw new IllegalStateException("the group still has members 180 s after the kill");
        res.put("group_empty_after_s", (RunCase.now() - disturbedAt) / 1000);
        long missing = Math.max(0, Math.round((dist.get("seconds").asDouble() * 1000 - (RunCase.now() - disturbedAt)) / 1000 * rate));
        for (long i = 0; i < missing; i++) producer.send(new ProducerRecord<>(topic, (int) (i % partitions), null, value), sentOk);
        producer.flush();
        res.put("sent_at_once", missing);
        from = RunCase.now();
        double gap = cfg.path("start_gap_s").asDouble(0) * 1000, begin = from;
        start(0, first);
        operator = new Thread(() -> {
          try {
            for (int m = 1; m < consumers; m++) { sleepUntil(begin + m * gap); start(m, first); }
          } catch (InterruptedException e) { /* the run is over */ } catch (Exception e) { errors.add("operator: " + e); }
        });
      } else if (kind.equals("spike")) {
        for (int i = 0; i < dist.get("records").asInt(); i++) producer.send(new ProducerRecord<>(topic, 0, null, value), sentOk);
        producer.flush();
        did("spike", -1);
      } else if (kind.equals("deploy")) {
        Path second = version(cfg, dist.get("version"), "case-2.json");
        double begin = from, every = dist.get("every_s").asDouble() * 1000, down = dist.get("down_s").asDouble() * 1000;
        operator = new Thread(() -> {
          try {
            Thread more = null;
            if (dist.has("scale_at_s")) {
              int to = dist.get("scale_to").asInt();
              more = new Thread(() -> {
                try {
                  sleepUntil(begin + dist.get("scale_at_s").asDouble() * 1000);
                  for (int m = consumers; m < to; m++) start(m, second);
                  running[0] = to;
                } catch (InterruptedException e) { /* the run is over */ } catch (Exception e) { errors.add("operator: " + e); }
              });
              more.start();
            }
            for (int m = 0; m < consumers; m++) {
              sleepUntil(begin + m * every);
              stop(m);
              Thread.sleep((long) down);
              start(m, second);
            }
            did("deployed", -1);
            if (more != null) more.join();
            if (dist.has("fix_at_s")) {
              sleepUntil(begin + dist.get("fix_at_s").asDouble() * 1000);
              Path third = version(JSON.readTree(second.toFile()), dist.get("fix"), "case-3.json");
              did("fix", -1);
              var stopping = new ArrayList<Thread>();
              for (int m = 0; m < running[0]; m++) {
                int one = m;
                stopping.add(new Thread(() -> { try { stop(one); } catch (Exception e) { errors.add("operator: " + e); } }));
              }
              stopping.forEach(Thread::start);
              for (Thread t : stopping) t.join();
              while (!RunCase.members(admin).isEmpty()) Thread.sleep(200); // the old and the new assignor can't be in one group
              for (int m = 0; m < running[0]; m++) start(m, third);
              did("fixed", -1);
            }
          } catch (InterruptedException e) { /* the run is over */ } catch (Exception e) { errors.add("operator: " + e); }
        });
      }
      if (operator != null) { operator.setDaemon(true); operator.start(); }
      res.put("disturbed_at", disturbedAt).put("observed_from", from);

      Map<TopicPartition, OffsetSpec> ends = new HashMap<>();
      for (int i = 0; i < partitions; i++) ends.put(new TopicPartition(topic, i), OffsetSpec.latest());
      Failures failures = new Failures(from, cfg.get("max_poll_records").asInt());
      double recoveredAt = -1;
      for (int s = 0; RunCase.now() - from < observe * 1000; s++) {
        sleepUntil(from + s * 1000);
        var saved = admin.listConsumerGroupOffsets(topic).partitionsToOffsetAndMetadata().get();
        var end = admin.listOffsets(ends).all().get();
        long lag = 0;
        long[] savedAt = new long[partitions], endAt = new long[partitions];
        for (var e : end.entrySet()) {
          int part = e.getKey().partition();
          savedAt[part] = saved.get(e.getKey()) == null ? 0 : saved.get(e.getKey()).offset();
          endAt[part] = e.getValue().offset();
          lag += endAt[part] - savedAt[part];
        }
        double at = Math.round(RunCase.now() - from) / 1000.0;
        lags.addArray().add(at).add(lag);
        ArrayNode position = positions.addArray().add(at), savedList = position.addArray(), endList = position.addArray();
        for (int i = 0; i < partitions; i++) { savedList.add(savedAt[i]); endList.add(endAt[i]); }
        for (var a : RunCase.apps.entrySet())
          if (!a.getValue().isAlive() && !meantToBeDown.contains(a.getKey())) errors.add("consumer " + a.getKey() + " ended with code " + a.getValue().exitValue());
        if (!errors.isEmpty()) break;
        if (recoveredAt < 0 && s > 0 && enough > 0 && lag < enough) recoveredAt = RunCase.now();
        if (recoveredAt > 0 && RunCase.now() - recoveredAt > cfg.get("settle_s").asDouble() * 1000) break;
        if (recoveredAt < 0 && giveUp > 0 && s % 5 == 0 && failures.most(consumers) >= giveUp) { res.put("gave_up_after_s", at); break; }
        if (kind.equals("none") && prefill > 0 && s > 5 && lag <= dist.path("leave").asInt(0)) break;
      }
      res.put("ended", RunCase.now());
      if (recoveredAt > 0) res.put("recovered_after_s", (recoveredAt - from) / 1000);
      over.set(true);
      if (operator != null) { operator.interrupt(); operator.join(5000); }
      if (rate > 0) sender.join();
      RunCase.apps.values().forEach(Process::destroyForcibly);
      for (Process a : RunCase.apps.values()) a.waitFor();
      producer.flush();
      admin.deleteTopics(List.of(topic)).all().get();
    } catch (Exception e) {
      errors.add("runner: " + e);
      e.printStackTrace();
    }
    res.put("sent", sent.get()).put("max_send_late_ms", maxLate[0]);
    ArrayNode errs = res.putArray("errors");
    errors.forEach(errs::add);
    synchronized (RunReport.class) { JSON.writeValue(out.resolve("result.json").toFile(), res); }
    System.exit(errors.isEmpty() ? 0 : 1);
  }
}
