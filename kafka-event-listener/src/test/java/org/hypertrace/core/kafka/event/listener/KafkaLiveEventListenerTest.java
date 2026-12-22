package org.hypertrace.core.kafka.event.listener;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigException;
import com.typesafe.config.ConfigFactory;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.errors.InterruptException;
import org.junit.jupiter.api.Test;

class KafkaLiveEventListenerTest {

  @Test
  void testThrowOnInvalidInputs() {
    // no topic name
    assertThrows(
        ConfigException.class,
        () ->
            new KafkaLiveEventListener.Builder<String, Long>()
                .build("", ConfigFactory.empty(), new MockConsumer<>(OffsetResetStrategy.LATEST))
                .registerCallback((String k, Long v) -> System.out.println(k + ":" + v)));
  }

  @Test
  void testEventModificationCache() throws Exception {
    // kafka consumer mock setup
    String topicName = "event-update-topic";
    KafkaMockConsumerTestUtil<String, Long> mockConsumerTestUtil =
        new KafkaMockConsumerTestUtil<>(topicName, 4);
    // create instance of event modification cache consuming from this consumer
    EventModificationCache eventModificationCache =
        new EventModificationCache(
            "modification-event-consumer",
            ConfigFactory.parseMap(Map.of("topic.name", topicName, "poll.timeout", "5ms")),
            mockConsumerTestUtil.getMockConsumer());
    Thread.sleep(10);
    assertEquals(10L, eventModificationCache.get(10));
    assertEquals(100L, eventModificationCache.get(100));
    // not present key won't trigger any population but callback function should be called
    mockConsumerTestUtil.addRecordToPartition(0, "32", 89L);
    Thread.sleep(100);
    assertFalse(eventModificationCache.hasKey(32));
    // existing key will be modified based on entry
    mockConsumerTestUtil.addRecordToPartition(3, "10", -3L);
    Thread.sleep(100);
    assertEquals(-3L, eventModificationCache.get(10));
    eventModificationCache.close();
  }

  @Test
  void anInterruptedListenerClosesItsConsumerWithoutTheInterruptFlagSet() throws Exception {
    InterruptedOnPoll consumer = new InterruptedOnPoll();
    consumer.updatePartitions("topic", List.of(new PartitionInfo("topic", 0, null, null, null)));

    KafkaLiveEventListener<String, Long> listener =
        new KafkaLiveEventListener.Builder<String, Long>()
            .build(
                "interrupted-consumer",
                ConfigFactory.parseMap(Map.of("topic.name", "topic", "poll.timeout", "5ms")),
                consumer);

    assertTrue(consumer.closed.await(10, TimeUnit.SECONDS));
    assertFalse(
        consumer.interruptedWhileClosing.get(),
        "a consumer closed with the interrupt flag set fails to close its fetcher");
    listener.close();
  }

  /** Throws from poll the way a consumer does when its thread is interrupted. */
  private static class InterruptedOnPoll extends MockConsumer<String, Long> {
    final CountDownLatch closed = new CountDownLatch(1);
    final AtomicBoolean interruptedWhileClosing = new AtomicBoolean(true);

    InterruptedOnPoll() {
      super(OffsetResetStrategy.LATEST);
    }

    @Override
    public synchronized ConsumerRecords<String, Long> poll(Duration timeout) {
      // Like Kafka's, this constructor sets the thread's interrupt flag.
      throw new InterruptException(new InterruptedException());
    }

    @Override
    public synchronized void close() {
      interruptedWhileClosing.set(Thread.currentThread().isInterrupted());
      super.close();
      closed.countDown();
    }
  }

  static class EventModificationCache {
    private final AsyncLoadingCache<Integer, Long> cache;
    private final KafkaLiveEventListener<String, Long> eventListener;

    EventModificationCache(
        String consumerName, Config kafkaConfig, Consumer<String, Long> consumer) {
      cache =
          Caffeine.newBuilder()
              .maximumSize(10_000)
              .expireAfterAccess(Duration.ofHours(6))
              .refreshAfterWrite(Duration.ofHours(1))
              .buildAsync(this::load);
      eventListener =
          new KafkaLiveEventListener.Builder<String, Long>()
              .build(consumerName, kafkaConfig, consumer)
              .registerCallback(this::actOnEvent)
              .registerCallback(this::log);
    }

    public void close() throws Exception {
      eventListener.close();
    }

    long get(int key) throws Exception {
      return cache.get(key).get(10, TimeUnit.SECONDS);
    }

    boolean hasKey(int key) {
      return cache.asMap().containsKey(key);
    }

    private Long load(Integer key) {
      // ideally this will be remote call, just for sake of dummy test we returned a cast
      return (long) (key);
    }

    public void actOnEvent(String eventKey, Long eventValue) {
      int key = Integer.parseInt(eventKey);
      if (cache.asMap().containsKey(key)) {
        long value = eventValue;
        cache.put(key, CompletableFuture.completedFuture(value));
      }
    }

    // just a dummy logger to showcase multiple callbacks
    public void log(String eventKey, Long eventValue) {
      System.out.println("updated cache with event data from topic " + eventKey + ":" + eventValue);
    }
  }
}
