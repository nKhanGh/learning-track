package com.khangdev.lab;

import static com.khangdev.events.Topics.*;
import static com.khangdev.lab.Lab.*;

import com.khangdev.events.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

final class Records {
  static void watermark() throws Exception {
    var tp = new TopicPartition(DELIVERY, 1);
    try (var producer =
            new KafkaProducer<String, byte[]>(
                Map.of(
                    "bootstrap.servers", SERVERS, "transactional.id", "lab-" + UUID.randomUUID()),
                new StringSerializer(),
                new ByteArraySerializer());
        var raw = consumer("lab-hw", "read_uncommitted", false);
        var committed = consumer("lab-lso", "read_committed", false)) {
      producer.initTransactions();
      producer.beginTransaction();
      producer.send(new ProducerRecord<>(DELIVERY, 1, "open", new byte[] {1})).get();
      var partitions = List.of(tp);
      System.out.printf(
          "Open HW=%d LSO=%d%n",
          raw.endOffsets(partitions).get(tp), committed.endOffsets(partitions).get(tp));
      producer.abortTransaction();
      System.out.printf(
          "Aborted HW=%d LSO=%d%n",
          raw.endOffsets(partitions).get(tp), committed.endOffsets(partitions).get(tp));
    }
  }

  static void probe() throws Exception {
    try (var p = producer()) {
      for (var topic : List.of(DELIVERY, "lab.isr.v1")) {
        System.out.println(
            "ACK " + p.send(new ProducerRecord<>(topic, 0, "probe", new byte[] {1})).get());
      }
    }
  }

  static final String DELIVERY = "lab.delivery.v1";
  static final String LATEST = "lab.progress.latest.v1";
  static final String RETENTION = "lab.retention.v1";

  static KafkaProducer<String, byte[]> producer() {
    return new KafkaProducer<>(
        Map.of(
            "bootstrap.servers",
            SERVERS,
            "acks",
            "all",
            "enable.idempotence",
            true,
            "delivery.timeout.ms",
            15000,
            "request.timeout.ms",
            5000),
        new StringSerializer(),
        new ByteArraySerializer());
  }

  static KafkaConsumer<String, byte[]> consumer(String group, String isolation, boolean auto) {
    return new KafkaConsumer<>(
        Map.of(
            "bootstrap.servers",
            SERVERS,
            "group.id",
            group,
            "group.protocol",
            "consumer",
            "enable.auto.commit",
            auto,
            "auto.commit.interval.ms",
            500,
            "auto.offset.reset",
            "earliest",
            "max.poll.records",
            100,
            "isolation.level",
            isolation),
        new StringDeserializer(),
        new ByteArrayDeserializer());
  }

  static void inspect(String topic, String isolation, boolean replay) {
    try (var c = consumer("progress-rebuild-" + UUID.randomUUID(), isolation, false);
        var codec = new EventCodec(REGISTRY)) {
      var partitions =
          c.partitionsFor(topic).stream()
              .map(info -> new TopicPartition(topic, info.partition()))
              .toList();
      c.assign(partitions);
      c.seekToBeginning(partitions);
      var end = c.endOffsets(partitions);
      var state = new TreeMap<String, LessonCompleted>();
      var ids = new HashSet<String>();
      long deadline = System.nanoTime() + Duration.ofSeconds(40).toNanos();
      int seen = 0;
      while (partitions.stream().anyMatch(p -> c.position(p) < end.get(p))) {
        if (System.nanoTime() > deadline) throw new IllegalStateException("Snapshot timeout");
        for (var r : c.poll(Duration.ofSeconds(1))) {
          if (r.offset() >= end.get(new TopicPartition(topic, r.partition()))) continue;
          seen++;
          if (replay) {
            var lesson = codec.lesson(r.key(), r.value());
            if (ids.add(lesson.getEventId()))
              state.merge(r.key(), lesson, (a, b) -> a.getVersion() > b.getVersion() ? a : b);
          } else if (seen <= 40) {
            System.out.printf(
                "%s-%d offset=%d key=%s bytes=%d trace=%s%n",
                topic,
                r.partition(),
                r.offset(),
                r.key(),
                r.value() == null ? -1 : r.value().length,
                EventCodec.header(r.headers(), "traceId", "-"));
          }
        }
      }
      System.out.printf(
          "isolation=%s records=%d start=%s end=%s%n",
          isolation, seen, c.beginningOffsets(partitions), end);
      state.forEach(
          (k, v) ->
              System.out.printf(
                  "%s v%d %d/%d%n", k, v.getVersion(), v.getCompletedCount(), v.getTotalLessons()));
    }
  }

  static void redrive(String[] args) throws Exception {
    String topic = args[1];
    String dest =
        switch (topic) {
          case VIEW_DLT -> VIEW_RECOVERY;
          case ROUTER_DLT -> ROUTER_RECOVERY;
          case BADGE_DLT -> COMPLETED;
          default -> throw new IllegalArgumentException("Only LearnTrack DLTs");
        };
    var tp = new TopicPartition(topic, Integer.parseInt(args[2]));
    long offset = Long.parseLong(args[3]);
    try (var c = consumer("lab-redrive", "read_committed", false);
        var codec = new EventCodec(REGISTRY)) {
      c.assign(List.of(tp));
      c.seek(tp, offset);
      var records = c.poll(Duration.ofSeconds(8)).records(tp);
      if (records.isEmpty() || records.getFirst().offset() != offset)
        throw new IllegalArgumentException("No record at offset");
      var r = records.getFirst();
      System.out.printf("%s@%d key=%s -> %s%n", tp, offset, r.key(), dest);
      if (args.length != 5 || !"--send".equals(args[4])) return;
      boolean badge = topic.equals(BADGE_DLT);
      String id =
          badge
              ? codec.course(r.key(), r.value()).getEventId()
              : codec.lesson(r.key(), r.value()).getEventId();
      try (var p = producer()) {
        var out =
            EventCodec.record(
                dest,
                r.key(),
                r.value(),
                badge ? "CourseCompleted" : "LessonCompleted",
                EventCodec.header(r.headers(), "traceId", id),
                EventCodec.header(r.headers(), "correlationId", id));
        System.out.println(p.send(out).get());
      }
    }
  }

  static void delivery(String variant) throws Exception {
    if (!List.of("manual", "auto", "at-most-once").contains(variant))
      throw new IllegalArgumentException(variant);
    String group = "lab-" + variant;
    var tp = new TopicPartition(DELIVERY, 0);
    boolean auto = variant.equals("auto");
    try (var p = producer();
        var c = consumer(group, "read_uncommitted", auto)) {
      long offset =
          p.send(new ProducerRecord<>(DELIVERY, 0, "demo", new byte[] {1})).get().offset();
      c.assign(List.of(tp));
      c.seek(tp, offset);
      var batch = c.poll(Duration.ofSeconds(5));
      if (batch.isEmpty()) throw new IllegalStateException("No data");
      position(c, tp, "after poll");
      if (auto) {
        Thread.sleep(800);
        for (int i = 0; i < 3; i++) c.poll(Duration.ofMillis(400));
        position(c, tp, "work unfinished");
      } else if (variant.equals("at-most-once")) {
        c.commitSync();
        position(c, tp, "stop before processing");
      } else {
        System.out.println("processing successful");
        c.commitSync();
        position(c, tp, "after processing");
      }
    }
    try (var restarted = consumer(group, "read_uncommitted", false)) {
      restarted.assign(List.of(tp));
      position(restarted, tp, "restart");
    }
  }

  static void position(KafkaConsumer<String, byte[]> c, TopicPartition tp, String phase) {
    var committed = c.committed(Set.of(tp)).get(tp);
    long end = c.endOffsets(List.of(tp)).get(tp);
    System.out.printf(
        "%s position=%d committed=%s end=%d lag=%s%n",
        phase,
        c.position(tp),
        committed == null ? "none" : committed.offset(),
        end,
        committed == null ? "unknown" : end - committed.offset());
  }

  static void logs() throws Exception {
    try (var p = producer()) {
      for (String item : List.of("E1:v1", "E2:v1", "E1:v2", "E1:v3", "E2:delete")) {
        String key = item.substring(0, 2);
        byte[] value = item.endsWith("delete") ? null : item.getBytes(StandardCharsets.UTF_8);
        System.out.println(item + " -> " + p.send(new ProducerRecord<>(LATEST, key, value)).get());
      }
      for (String topic : List.of(RETENTION, LATEST)) {
        var futures = new ArrayList<java.util.concurrent.Future<RecordMetadata>>();
        for (int i = 0; i < 240; i++)
          futures.add(
              p.send(new ProducerRecord<>(topic, i % 3, "filler-" + (i % 3), new byte[32768])));
        for (var f : futures) f.get();
      }
    }
  }
}
