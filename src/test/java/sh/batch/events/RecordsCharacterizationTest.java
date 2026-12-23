package sh.batch.events;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.junit.jupiter.api.Test;
import sh.batch.events.records.Amqp;
import sh.batch.events.records.Generic;
import sh.batch.events.records.Http;
import sh.batch.events.records.Kafka;
import sh.batch.events.records.Sqs;

import static org.junit.jupiter.api.Assertions.*;

class RecordsCharacterizationTest {

    @Test
    void amqpRoundTrip() throws InvalidProtocolBufferException {
        Amqp.AMQPSinkRecord r = Amqp.AMQPSinkRecord.newBuilder()
                .setBody(ByteString.copyFromUtf8("b")).setTimestamp(5L).setType("t")
                .setExchange("ex").setRoutingKey("rk").setContentType("ct").setContentEncoding("ce")
                .setPriority(3).setExpiration("exp").setMessageId("m").setUserId("u")
                .setAppId("a").setReplyTo("rt").setCorrelationId("c").build();
        Amqp.AMQPSinkRecord back = Amqp.AMQPSinkRecord.parseFrom(r.toByteArray());
        assertEquals(r, back);
        assertEquals(r.hashCode(), back.hashCode());
        assertEquals("ex", back.getExchange());
        assertEquals("rk", back.getRoutingKey());
        assertEquals(3, back.getPriority());
        assertEquals(5L, back.getTimestamp());
        assertEquals("b", back.getBody().toStringUtf8());
        assertEquals(r, r.toBuilder().build());
        assertEquals("", Amqp.AMQPSinkRecord.getDefaultInstance().getAppId());
        assertEquals(0, Amqp.AMQPSinkRecord.getDefaultInstance().getSerializedSize());
        assertNotNull(Amqp.getDescriptor());
    }

    @Test
    void sqsRoundTrip() throws InvalidProtocolBufferException {
        Sqs.SQSRecordMessageAttribute attr = Sqs.SQSRecordMessageAttribute.newBuilder()
                .setDatatype("String").setStringvalue("sv").setBinaryvalue(ByteString.copyFromUtf8("bv")).build();
        Sqs.SQSRecord r = Sqs.SQSRecord.newBuilder()
                .putAttributes("k", "v").putMessageattributes("m", attr)
                .setMessageid("id").setReceipt("rc").setBody(ByteString.copyFromUtf8("b")).setTimestamp(9L).build();
        Sqs.SQSRecord back = Sqs.SQSRecord.parseFrom(r.toByteArray());
        assertEquals(r, back);
        assertEquals("v", back.getAttributesOrThrow("k"));
        assertEquals(1, back.getMessageattributesCount());
        assertEquals(attr, back.getMessageattributesOrThrow("m"));
        assertEquals("sv", back.getMessageattributesOrThrow("m").getStringvalue());
        assertEquals("id", back.getMessageid());
        assertEquals("rc", back.getReceipt());
        assertEquals("", back.getAttributesOrDefault("zz", ""));
        assertThrows(IllegalArgumentException.class, () -> back.getAttributesOrThrow("zz"));
        assertEquals(r, r.toBuilder().build());
        assertNotNull(Sqs.getDescriptor());
    }

    @Test
    void httpRoundTrip() throws InvalidProtocolBufferException {
        Http.HTTPRecord r = Http.HTTPRecord.newBuilder().setMethod("POST").putHeaders("h", "1")
                .setPath("/p").setSource("s").setBody(ByteString.copyFromUtf8("b")).setTimestamp(7L).build();
        Http.HTTPRecord back = Http.HTTPRecord.parseFrom(r.toByteArray());
        assertEquals(r, back);
        assertEquals("POST", back.getMethod());
        assertEquals("/p", back.getPath());
        assertEquals("1", back.getHeadersOrThrow("h"));
        assertEquals(r, r.toBuilder().build());
        assertNotNull(Http.getDescriptor());
    }

    @Test
    void genericRoundTrip() throws InvalidProtocolBufferException {
        Generic.GenericRecord r = Generic.GenericRecord.newBuilder().setBody(ByteString.copyFromUtf8("b"))
                .setSource("s").setTimestamp(1L).putMetadata("a", "b").build();
        Generic.GenericRecord back = Generic.GenericRecord.parseFrom(r.toByteArray());
        assertEquals(r, back);
        assertEquals("b", back.getMetadataOrThrow("a"));
        assertEquals("s", back.getSource());
        assertEquals(r, r.toBuilder().build());
        assertNotNull(Generic.getDescriptor());
    }

    @Test
    void kafkaRoundTrip() throws InvalidProtocolBufferException {
        Kafka.KafkaSinkRecord r = Kafka.KafkaSinkRecord.newBuilder().setTopic("t")
                .setKey(ByteString.copyFromUtf8("k")).setValue(ByteString.copyFromUtf8("v"))
                .setTimestamp(2L).setOffset(3L).setPartition(4).build();
        Kafka.KafkaSinkRecord back = Kafka.KafkaSinkRecord.parseFrom(r.toByteArray());
        assertEquals(r, back);
        assertEquals("t", back.getTopic());
        assertEquals(3L, back.getOffset());
        assertEquals(4, back.getPartition());
        assertEquals(r, r.toBuilder().build());
        assertNotNull(Kafka.getDescriptor());
    }

    @Test
    void responseStatusRoundTrip() throws InvalidProtocolBufferException {
        ResponseStatus.Status s = ResponseStatus.Status.newBuilder().setCode(2).setMessage("m").build();
        ResponseStatus.Status back = ResponseStatus.Status.parseFrom(s.toByteArray());
        assertEquals(s, back);
        assertEquals(2, back.getCode());
        assertEquals("m", back.getMessage());
        assertEquals(0, ResponseStatus.Status.getDefaultInstance().getCode());
        assertNotNull(ResponseStatus.getDescriptor());
    }

    @Test
    void invalidBytesFailToParse() {
        assertThrows(InvalidProtocolBufferException.class,
                () -> Kafka.KafkaSinkRecord.parseFrom(new byte[]{0x0a, 0x7f}));
    }
}
