package org.hypertrace.core.kafka.event.listener;

import static org.hypertrace.core.kafka.event.listener.KafkaConsumerUtils.POLL_TIMEOUT;
import static org.hypertrace.core.kafka.event.listener.KafkaConsumerUtils.TOPIC_NAME;

import com.typesafe.config.Config;
import io.micrometer.core.instrument.Counter;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InterruptException;
import org.hypertrace.core.serviceframework.metrics.PlatformMetricsRegistry;

@Slf4j
class KafkaLiveEventListenerCallable<K, V> implements Callable<Void> {

  private static final String EVENT_CONSUMER_ERROR_COUNT = "event.consumer.error.count";
  private final Consumer<K, V> kafkaConsumer;
  private final Duration pollTimeout;
  private final Counter errorCounter;
  private final String topic;
  private final ConcurrentLinkedQueue<BiConsumer<? super K, ? super V>> callbacks;

  KafkaLiveEventListenerCallable(
      String consumerName,
      Config kafkaConfig,
      Consumer<K, V> kafkaConsumer,
      Collection<BiConsumer<? super K, ? super V>> callbackCollection) {
    this.callbacks = new ConcurrentLinkedQueue<>();
    callbackCollection.forEach(this::addCallback);
    this.pollTimeout =
        kafkaConfig.hasPath(POLL_TIMEOUT)
            ? kafkaConfig.getDuration(POLL_TIMEOUT)
            : Duration.ofSeconds(30);
    this.topic = kafkaConfig.getString(TOPIC_NAME);
    this.kafkaConsumer = kafkaConsumer;

    this.errorCounter =
        PlatformMetricsRegistry.registerCounter(
            consumerName + "." + EVENT_CONSUMER_ERROR_COUNT, Collections.emptyMap());
  }

  void addCallback(BiConsumer<? super K, ? super V> callbackFunction) {
    callbacks.add(callbackFunction);
  }

  private List<TopicPartition> initializePartitions() {
    // fetch partitions and seek to end of partitions to consume live events
    List<TopicPartition> topicPartitions =
        kafkaConsumer.partitionsFor(this.topic).stream()
            .map(p -> new TopicPartition(p.topic(), p.partition()))
            .collect(Collectors.toUnmodifiableList());
    kafkaConsumer.assign(topicPartitions);
    kafkaConsumer.seekToEnd(topicPartitions);
    return topicPartitions;
  }

  @Override
  public Void call() {
    List<TopicPartition> topicPartitions = this.initializePartitions();
    do {
      try {
        ConsumerRecords<K, V> records = kafkaConsumer.poll(pollTimeout);
        records.forEach(
            r -> this.callbacks.forEach(callback -> callback.accept(r.key(), r.value())));
        if (log.isDebugEnabled()) {
          for (TopicPartition partition : topicPartitions) {
            long position = kafkaConsumer.position(partition);
            log.debug(
                "Consumer state topic: {}, partition:{}, offset: {}",
                partition.topic(),
                partition.partition(),
                position);
          }
        }
      } catch (InterruptException interruptedException) {
        log.warn("Received interrupt exception from kafka poll ", interruptedException);
        // Kafka's InterruptException sets the thread's interrupt flag again. With it set, the close
        // fails to close the fetcher: it logs "Failed to close fetcher" at ERROR, skips closing
        // the fetch sessions on the broker and throws once the rest is closed. So clear the flag
        // for the close and restore it after.
        Thread.interrupted();
        try {
          kafkaConsumer.close();
        } finally {
          Thread.currentThread().interrupt();
        }
        return null;
      } catch (Exception ex) {
        this.errorCounter.increment();
        log.error("Consumer Error ", ex);
      }

    } while (true);
  }
}
