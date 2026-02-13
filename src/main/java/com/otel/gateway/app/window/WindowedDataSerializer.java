package com.otel.gateway.app.window;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
import com.otel.gateway.domain.model.WindowedData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * WindowedData序列化器
 * 将窗口化数据序列化为字节，用于持久化
 */
public class WindowedDataSerializer {
    private static final Logger log = LoggerFactory.getLogger(WindowedDataSerializer.class);
    private static final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new Jdk8Module())
            .disable(SerializationFeature.FAIL_ON_EMPTY_BEANS);

    public static byte[] serialize(WindowedData windowed) {
        if (windowed == null) {
            throw new IllegalArgumentException("WindowedData cannot be null");
        }

        try {
            return objectMapper.writeValueAsBytes(windowed);
        } catch (IOException e) {
            log.error("Failed to serialize WindowedData: {}", windowed.getKey(), e);
            throw new RuntimeException("Serialization failed", e);
        }
    }

    public static WindowedData deserialize(byte[] data) {
        if (data == null || data.length == 0) {
            return null;
        }

        try {
            return objectMapper.readValue(data, WindowedData.class);
        } catch (IOException e) {
            log.error("Failed to deserialize WindowedData", e);
            throw new RuntimeException("Deserialization failed", e);
        }
    }
}
