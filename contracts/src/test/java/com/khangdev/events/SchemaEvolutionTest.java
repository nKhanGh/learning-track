package com.khangdev.events;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.khangdev.events.CourseEvents.CourseCompleted;
import java.io.ByteArrayOutputStream;
import org.apache.avro.Schema;
import org.apache.avro.generic.*;
import org.apache.avro.io.*;
import org.junit.jupiter.api.Test;

class SchemaEvolutionTest {
  @Test
  void avroReadersWorkInBothDirections() throws Exception {
    var old = LessonCompleted.getClassSchema();
    var next = Schema.createRecord(old.getName(), null, old.getNamespace(), false);
    var fields = new java.util.ArrayList<Schema.Field>();
    for (var f : old.getFields()) fields.add(new Schema.Field(f, f.schema()));
    fields.add(
        new Schema.Field(
            "clientSource",
            Schema.createUnion(Schema.create(Schema.Type.NULL), Schema.create(Schema.Type.STRING)),
            null,
            Schema.Field.NULL_DEFAULT_VALUE));
    next.setFields(fields);
    var v1 =
        new LessonCompleted(
            "e", "LessonCompleted", "2026-01-01T00:00:00Z", "en", "c", "l", 1L, 1, 3);
    var v2 = read(v1, next);
    assertThat(v2.get("clientSource")).isNull();
    v2.put("clientSource", "mobile");
    var again = read(v2, old);
    assertThat(again.get("completedCount")).isEqualTo(1);
    assertThat(again.get("eventId").toString()).isEqualTo("e");
  }

  private GenericRecord read(GenericRecord value, Schema target) throws Exception {
    var bytes = new ByteArrayOutputStream();
    var encoder = EncoderFactory.get().binaryEncoder(bytes, null);
    new GenericDatumWriter<GenericRecord>(value.getSchema()).write(value, encoder);
    encoder.flush();
    return new GenericDatumReader<GenericRecord>(value.getSchema(), target)
        .read(null, DecoderFactory.get().binaryDecoder(bytes.toByteArray(), null));
  }

  @Test
  void protobufPreservesUnknownFieldAcrossOldReader() throws Exception {
    var v1 = CourseCompleted.newBuilder().setEventId("course-id").build();
    var file = CourseCompleted.getDescriptor().getFile().toProto().toBuilder();
    file.getMessageTypeBuilder(0)
        .addField(
            FieldDescriptorProto.newBuilder()
                .setName("source")
                .setNumber(7)
                .setType(FieldDescriptorProto.Type.TYPE_STRING)
                .setLabel(FieldDescriptorProto.Label.LABEL_OPTIONAL));
    var descriptor =
        FileDescriptor.buildFrom(file.build(), new FileDescriptor[0])
            .findMessageTypeByName("CourseCompleted");
    var v2 = DynamicMessage.parseFrom(descriptor, v1.toByteArray());
    assertThat(v2.getField(descriptor.findFieldByNumber(1))).isEqualTo("course-id");
    var extended = v2.toBuilder().setField(descriptor.findFieldByNumber(7), "mobile").build();
    var old = CourseCompleted.parseFrom(extended.toByteArray());
    assertThat(old.getEventId()).isEqualTo("course-id");
    assertThat(old.getUnknownFields().hasField(7)).isTrue();
  }
}
