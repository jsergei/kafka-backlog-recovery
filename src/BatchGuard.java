import java.time.Duration;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;

/**
 * Keeps a consumer inside its poll limit without choosing a batch size.
 *
 * <p>It handles records until a share of max.poll.interval.ms is used up, saves exactly the records it
 * handled, and rewinds so the next poll returns the rest. The check runs after each record, so one record
 * must still fit in the time left over. Needs enable.auto.commit=false.
 *
 * <pre>
 *   var guard = new BatchGuard<String, String>(Duration.ofMinutes(5), 0.7);
 *   while (running) guard.process(consumer, consumer.poll(timeout), record -> handle(record));
 * </pre>
 */
public final class BatchGuard<K, V> {
  public interface Handler<K, V> { void handle(ConsumerRecord<K, V> record) throws Exception; }

  /** What happened to one batch. {@code cut} is true if some records were left for the next poll. */
  public record Outcome(int handled, boolean cut, Map<TopicPartition, OffsetAndMetadata> saved) {}

  private final long budgetNanos;

  public BatchGuard(Duration pollLimit, double share) {
    if (share <= 0 || share >= 1) throw new IllegalArgumentException("share must be between 0 and 1");
    budgetNanos = (long) (pollLimit.toNanos() * share);
  }

  /** Throws CommitFailedException, without rewinding, if the consumer was removed from its group anyway. */
  public Outcome process(Consumer<K, V> consumer, ConsumerRecords<K, V> batch, Handler<K, V> handler) throws Exception {
    long start = System.nanoTime();
    int handled = 0;
    boolean full = false;
    Map<TopicPartition, OffsetAndMetadata> done = new HashMap<>();
    Map<TopicPartition, Long> rest = new HashMap<>();
    for (ConsumerRecord<K, V> r : batch) {
      TopicPartition tp = new TopicPartition(r.topic(), r.partition());
      if (full) {
        rest.putIfAbsent(tp, r.offset());
        continue;
      }
      handler.handle(r);
      handled++;
      done.put(tp, new OffsetAndMetadata(r.offset() + 1));
      full = System.nanoTime() - start >= budgetNanos;
    }
    if (!done.isEmpty()) consumer.commitSync(done);
    rest.forEach((tp, offset) -> { if (consumer.assignment().contains(tp)) consumer.seek(tp, offset); });
    return new Outcome(handled, !rest.isEmpty(), done);
  }
}
