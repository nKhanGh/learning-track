package com.khangdev.lab;

import static com.khangdev.events.Topics.*;

import com.khangdev.events.*;
import com.khangdev.events.CourseEvents.CourseCompleted;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import java.time.Instant;
import java.util.*;
import org.apache.kafka.clients.admin.*;

public class Lab {
  static final String SERVERS = System.getenv().getOrDefault("KAFKA_SERVERS", "127.0.0.1:19092");
  static final String REGISTRY =
      System.getenv().getOrDefault("REGISTRY_URL", "http://127.0.0.1:18081");
  static final String ID = "00000000-0000-0000-0000-000000000001";

  public static void main(String[] args) throws Exception {
    try (var admin = Admin.create(Map.of("bootstrap.servers", SERVERS))) {
      switch (args[0]) {
        case "bootstrap" -> bootstrap(admin, args.length > 1 && args[1].equals("ha") ? 3 : 1);
        case "inspect" ->
            Records.inspect(args[1], args.length > 2 ? args[2] : "read_committed", false);
        case "replay" -> Records.inspect(PROGRESS, "read_committed", true);
        case "delivery" -> Records.delivery(args[1]);
        case "logs" -> Records.logs();
        case "watermark" -> Records.watermark();
        case "probe" -> Records.probe();
        case "redrive" -> Records.redrive(args);
        default ->
            throw new IllegalArgumentException(
                "Expected bootstrap, inspect, replay, delivery, logs, watermark, probe or redrive");
      }
    }
  }

  static void bootstrap(Admin admin, int replicas) throws Exception {
    if (admin.describeCluster().nodes().get().size() != replicas)
      throw new IllegalStateException("Unexpected broker count");
    var topics = new ArrayList<NewTopic>();
    var existing = admin.listTopics().names().get();
    for (String name :
        List.of(
            PROGRESS,
            COMPLETED,
            VIEW_DLT,
            ROUTER_DLT,
            BADGE_DLT,
            COMPLETED + "-retry-1000",
            COMPLETED + "-retry-2000",
            COMPLETED + "-retry-4000",
            VIEW_RECOVERY,
            ROUTER_RECOVERY,
            "lab.delivery.v1",
            "lab.retention.v1",
            "lab.progress.latest.v1",
            "lab.isr.v1")) {
      if (existing.contains(name)) continue;
      var cfg = new HashMap<String, String>();
      cfg.put(
          "min.insync.replicas",
          String.valueOf(name.equals("lab.isr.v1") ? replicas : Math.min(replicas, 2)));
      cfg.put(
          "retention.ms",
          String.valueOf(
              86400000L
                  * (name.endsWith("dlt")
                      ? 14
                      : name.contains("retry") || name.startsWith("lab.") ? 1 : 7)));
      if (name.equals("lab.retention.v1") || name.equals("lab.progress.latest.v1")) {
        cfg.put("segment.ms", "30000");
        cfg.put("segment.bytes", "1048576");
        cfg.put("retention.ms", "120000");
        if (name.contains("latest")) {
          cfg.put("cleanup.policy", "compact");
          cfg.put("min.cleanable.dirty.ratio", "0.01");
        }
      }
      topics.add(new NewTopic(name, 3, (short) replicas).configs(cfg));
    }
    if (!topics.isEmpty()) admin.createTopics(topics).all().get();
    try (var registry = new CachedSchemaRegistryClient(REGISTRY, 32);
        var codec = new EventCodec(REGISTRY, true)) {
      registry.updateCompatibility(PROGRESS + "-value", "FULL_TRANSITIVE");
      registry.updateCompatibility(COMPLETED + "-value", "BACKWARD_TRANSITIVE");
      var now = Instant.now().toString();
      var avro = new LessonCompleted(ID, "LessonCompleted", now, ID, ID, ID, 1L, 1, 3);
      var proto =
          CourseCompleted.newBuilder()
              .setEventId(ID)
              .setSourceEventId(ID)
              .setEnrollmentId(ID)
              .setCourseId(ID)
              .setVersion(3)
              .setCompletedAt(now)
              .build();
      if (!codec.lesson(ID, codec.encode(avro)).equals(avro)
          || !codec.course(ID, codec.encode(proto)).equals(proto))
        throw new IllegalStateException("Codec mismatch");
    }
    System.out.println("Topics ready. Both Registry formats verified.");
  }
}
