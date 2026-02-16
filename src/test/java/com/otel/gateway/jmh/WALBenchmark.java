package com.otel.gateway.jmh;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import com.otel.gateway.domain.model.DataPoint;
import com.otel.gateway.infra.wal.IWAL;
import com.otel.gateway.infra.wal.MemoryWAL;
import com.otel.gateway.domain.model.Position;
import com.otel.gateway.infra.wal.Record;
import io.opentelemetry.proto.common.v1.KeyValue;
import io.opentelemetry.proto.trace.v1.Span;
import io.opentelemetry.proto.trace.v1.ResourceSpans;
import io.opentelemetry.proto.trace.v1.ScopeSpans;
import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.Blackhole;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 2, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 3, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(value = 0)
@State(Scope.Thread)
public class WALBenchmark {

    private ObjectMapper objectMapper;
    private DataPoint smallDataPoint;
    private DataPoint mediumDataPoint;
    private DataPoint largeDataPoint;
    private MemoryWAL memoryWAL;
    private AtomicInteger counter;

    @Setup(Level.Trial)
    public void setup() {
        objectMapper = new ObjectMapper();
        counter = new AtomicInteger(0);
        
        smallDataPoint = createDataPoint(3);
        mediumDataPoint = createDataPoint(10);
        largeDataPoint = createDataPoint(50);
        
        memoryWAL = new MemoryWAL(1024 * 1024 * 100);
    }

    @TearDown(Level.Trial)
    public void tearDown() throws Exception {
        if (memoryWAL != null) {
            memoryWAL.close().get();
        }
    }

    private DataPoint createDataPoint(int attributeCount) {
        Map<String, String> attributes = new HashMap<>();
        for (int i = 0; i < attributeCount; i++) {
            attributes.put("key" + i, "value" + i);
        }
        byte[] traceData = new byte[256];
        for (int i = 0; i < traceData.length; i++) {
            traceData[i] = (byte) (i % 256);
        }
        
        return DataPoint.builder()
                .attributes(attributes)
                .timestamp(System.currentTimeMillis())
                .traceData(traceData)
                .build();
    }

    @Benchmark
    public void benchmarkJSONSerializationSmall(Blackhole bh) throws JsonProcessingException {
        String json = objectMapper.writeValueAsString(dataPointToMap(smallDataPoint));
        bh.consume(json);
    }

    @Benchmark
    public void benchmarkJSONSerializationMedium(Blackhole bh) throws JsonProcessingException {
        String json = objectMapper.writeValueAsString(dataPointToMap(mediumDataPoint));
        bh.consume(json);
    }

    @Benchmark
    public void benchmarkJSONSerializationLarge(Blackhole bh) throws JsonProcessingException {
        String json = objectMapper.writeValueAsString(dataPointToMap(largeDataPoint));
        bh.consume(json);
    }

    @Benchmark
    public void benchmarkBinarySerializationSmall(Blackhole bh) {
        byte[] bytes = serializeDataPoint(smallDataPoint);
        bh.consume(bytes);
    }

    @Benchmark
    public void benchmarkBinarySerializationMedium(Blackhole bh) {
        byte[] bytes = serializeDataPoint(mediumDataPoint);
        bh.consume(bytes);
    }

    @Benchmark
    public void benchmarkBinarySerializationLarge(Blackhole bh) {
        byte[] bytes = serializeDataPoint(largeDataPoint);
        bh.consume(bytes);
    }

    @Benchmark
    public void benchmarkProtobufSerializationSmall(Blackhole bh) {
        byte[] bytes = serializeDataPointToProtobuf(smallDataPoint);
        bh.consume(bytes);
    }

    @Benchmark
    public void benchmarkProtobufSerializationMedium(Blackhole bh) {
        byte[] bytes = serializeDataPointToProtobuf(mediumDataPoint);
        bh.consume(bytes);
    }

    @Benchmark
    public void benchmarkProtobufSerializationLarge(Blackhole bh) {
        byte[] bytes = serializeDataPointToProtobuf(largeDataPoint);
        bh.consume(bytes);
    }

    @Benchmark
    @OperationsPerInvocation(100)
    public void benchmarkMemoryWALAppend() throws Exception {
        MemoryWAL wal = new MemoryWAL(1024 * 1024 * 100);
        try {
            byte[] data = serializeDataPoint(smallDataPoint);
            for (int i = 0; i < 100; i++) {
                wal.append(data).get();
            }
        } finally {
            wal.close().get();
        }
    }

    @Benchmark
    @OperationsPerInvocation(100)
    public void benchmarkMemoryWALAppendAndRead() throws Exception {
        MemoryWAL wal = new MemoryWAL(1024 * 1024 * 100);
        try {
            byte[] data = serializeDataPoint(smallDataPoint);
            Position pos = null;
            for (int i = 0; i < 100; i++) {
                pos = wal.append(data).get();
            }
            if (pos != null) {
                List<Record> records = wal.read(new Position(pos.getSequence() - 99, 0), 100).get();
            }
        } finally {
            wal.close().get();
        }
    }

    @Benchmark
    @OperationsPerInvocation(100)
    public void benchmarkMemoryWALReadSequential() throws Exception {
        int seq = counter.getAndAdd(100);
        List<Record> records = memoryWAL.read(new Position(seq + 1, 0), 100).get();
    }

    @Benchmark
    @OperationsPerInvocation(50)
    public void benchmarkMemoryWALAck() throws Exception {
        byte[] data = serializeDataPoint(smallDataPoint);
        Position pos = null;
        for (int i = 0; i < 50; i++) {
            pos = memoryWAL.append(data).get();
        }
        if (pos != null) {
            memoryWAL.ack(pos).get();
        }
    }

    private Map<String, Object> dataPointToMap(DataPoint dataPoint) {
        Map<String, Object> map = new HashMap<>();
        map.put("attributes", dataPoint.getAttributes());
        map.put("timestamp", dataPoint.getTimestamp());
        map.put("traceDataLength", dataPoint.getTraceData().length);
        return map;
    }

    private byte[] serializeDataPoint(DataPoint dataPoint) {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        ByteBuffer buffer;
        
        Map<String, String> attributes = dataPoint.getAttributes();
        byte[] traceData = dataPoint.getTraceData();
        
        baos.write(4);
        buffer = ByteBuffer.allocate(4).putInt(attributes.size());
        baos.writeBytes(buffer.array());
        
        for (Map.Entry<String, String> entry : attributes.entrySet()) {
            byte[] keyBytes = entry.getKey().getBytes();
            byte[] valueBytes = entry.getValue().getBytes();
            
            buffer = ByteBuffer.allocate(4).putInt(keyBytes.length);
            baos.writeBytes(buffer.array());
            baos.writeBytes(keyBytes);
            
            buffer = ByteBuffer.allocate(4).putInt(valueBytes.length);
            baos.writeBytes(buffer.array());
            baos.writeBytes(valueBytes);
        }
        
        buffer = ByteBuffer.allocate(8).putLong(dataPoint.getTimestamp());
        baos.writeBytes(buffer.array());
        
        buffer = ByteBuffer.allocate(4).putInt(traceData.length);
        baos.writeBytes(buffer.array());
        baos.writeBytes(traceData);
        
        return baos.toByteArray();
    }

    private byte[] serializeDataPointToProtobuf(DataPoint dataPoint) {
        Span.Builder spanBuilder = Span.newBuilder()
                .setTraceId(ByteString.copyFrom(new byte[16]))
                .setSpanId(ByteString.copyFrom(new byte[8]))
                .setStartTimeUnixNano(dataPoint.getTimestamp() * 1_000_000);
        
        for (Map.Entry<String, String> entry : dataPoint.getAttributes().entrySet()) {
            spanBuilder.addAttributes(KeyValue.newBuilder()
                    .setKey(entry.getKey())
                    .setValue(io.opentelemetry.proto.common.v1.AnyValue.newBuilder()
                            .setStringValue(entry.getValue()))
                    .build());
        }
        
        Span span = spanBuilder.build();
        
        ResourceSpans resourceSpans = ResourceSpans.newBuilder()
                .addScopeSpans(ScopeSpans.newBuilder()
                        .addSpans(span)
                        .build())
                .build();
        
        return resourceSpans.toByteArray();
    }

    public static void main(String[] args) throws Exception {
        org.openjdk.jmh.runner.options.Options opt = new org.openjdk.jmh.runner.options.OptionsBuilder()
                .include(WALBenchmark.class.getSimpleName())
                .build();
        
        new org.openjdk.jmh.runner.Runner(opt).run();
    }
}
