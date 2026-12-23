package sh.batch.services;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.junit.jupiter.api.Test;
import sh.batch.events.ResponseStatus;
import sh.batch.events.records.Amqp;
import sh.batch.events.records.Generic;
import sh.batch.events.records.Kafka;
import sh.batch.events.records.Sqs;

import static org.junit.jupiter.api.Assertions.*;

class ServicesCharacterizationTest {

    private static final ResponseStatus.Status STATUS =
            ResponseStatus.Status.newBuilder().setCode(1).setMessage("x").build();

    @Test
    void amqpRequestAndResponse() throws InvalidProtocolBufferException {
        AMQPRecordRequest req = AMQPRecordRequest.newBuilder()
                .addRecords(Amqp.AMQPSinkRecord.newBuilder().setExchange("e").build()).build();
        assertEquals(req, AMQPRecordRequest.parseFrom(req.toByteArray()));
        assertEquals(1, req.getRecordsCount());
        assertEquals("e", req.getRecords(0).getExchange());
        AMQPRecordResponse resp = AMQPRecordResponse.newBuilder().setNumRecordsProcessed(4).setStatus(STATUS).build();
        AMQPRecordResponse back = AMQPRecordResponse.parseFrom(resp.toByteArray());
        assertEquals(resp, back);
        assertEquals(4L, back.getNumRecordsProcessed());
        assertTrue(back.hasStatus());
        assertEquals(STATUS, back.getStatus());
        assertFalse(AMQPRecordResponse.getDefaultInstance().hasStatus());
    }

    @Test
    void genericRequestAndResponse() throws InvalidProtocolBufferException {
        GenericRecordRequest req = GenericRecordRequest.newBuilder()
                .addRecords(Generic.GenericRecord.newBuilder().setSource("s").build())
                .addRecords(Generic.GenericRecord.newBuilder().setSource("t").build()).build();
        assertEquals(req, GenericRecordRequest.parseFrom(req.toByteArray()));
        assertEquals(2, req.getRecordsCount());
        assertEquals("t", req.getRecords(1).getSource());
        GenericRecordResponse resp = GenericRecordResponse.newBuilder().setNumRecordsProcessed(2).setStatus(STATUS).build();
        assertEquals(resp, GenericRecordResponse.parseFrom(resp.toByteArray()));
        assertEquals(2L, resp.getNumRecordsProcessed());
    }

    @Test
    void kafkaRequestAndResponse() throws InvalidProtocolBufferException {
        KafkaSinkRecordRequest req = KafkaSinkRecordRequest.newBuilder()
                .addRecords(Kafka.KafkaSinkRecord.newBuilder().setTopic("t").setKey(ByteString.copyFromUtf8("k")).build()).build();
        assertEquals(req, KafkaSinkRecordRequest.parseFrom(req.toByteArray()));
        assertEquals("t", req.getRecords(0).getTopic());
        KafkaSinkRecordResponse resp = KafkaSinkRecordResponse.newBuilder().setNumRecordsProcessed(1).setStatus(STATUS).build();
        assertEquals(resp, KafkaSinkRecordResponse.parseFrom(resp.toByteArray()));
    }

    @Test
    void sqsRequestAndResponse() throws InvalidProtocolBufferException {
        SQSRecordRequest req = SQSRecordRequest.newBuilder()
                .addRecords(Sqs.SQSRecord.newBuilder().setMessageid("id").build()).build();
        assertEquals(req, SQSRecordRequest.parseFrom(req.toByteArray()));
        assertEquals("id", req.getRecords(0).getMessageid());
        SQSRecordResponse resp = SQSRecordResponse.newBuilder().setNumRecordsProcessed(1).setStatus(STATUS).build();
        assertEquals(resp, SQSRecordResponse.parseFrom(resp.toByteArray()));
    }

    @Test
    void testRequestAndResponse() throws InvalidProtocolBufferException {
        TestRequest req = TestRequest.newBuilder().build();
        assertEquals(0, req.getSerializedSize());
        assertEquals(req, TestRequest.parseFrom(new byte[0]));
        TestResponse resp = TestResponse.newBuilder().setStatus(STATUS).build();
        TestResponse back = TestResponse.parseFrom(resp.toByteArray());
        assertEquals(resp, back);
        assertEquals(STATUS, back.getStatus());
    }

    @Test
    void grpcServiceDescriptor() {
        assertEquals("services.GRPCCollector", GRPCCollectorGrpc.SERVICE_NAME);
        assertEquals(GRPCCollectorGrpc.SERVICE_NAME, GRPCCollectorGrpc.getServiceDescriptor().getName());
        assertNotNull(GrpcCollector.getDescriptor());
        assertFalse(GRPCCollectorGrpc.getServiceDescriptor().getMethods().isEmpty());
    }
}
