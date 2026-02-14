package com.otel.gateway.app.window;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
import com.otel.gateway.domain.model.WindowedData;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * WindowedData序列化器。
 *
 * <p>将窗口化数据序列化为字节，用于持久化。</p>
 *
 * @author OpenTelemetry Gateway Team
 * @since 1.0.0
 */
public class WindowedDataSerializer {
    /** 日志记录器. */
    private static final Logger log = LoggerFactory.getLogger(WindowedDataSerializer.class);
    /** JSON映射器. */
    private static final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new Jdk8Module())
            .disable(SerializationFeature.FAIL_ON_EMPTY_BEANS);

    /**
     * 序列化窗口化数据为字节数组。
     *
     * @param windowed 窗口化数据
     * @return 字节数组
     * @throws IllegalArgumentException 如果windowed为null
     * @throws RuntimeException 如果序列化失败
     */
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

    /**
     * 从字节数组反序列化窗口化数据。
     *
     * @param data 字节数组
     * @return 窗口化数据，如果data为null或空则返回null
     * @throws RuntimeException 如果反序列化失败
     */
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
