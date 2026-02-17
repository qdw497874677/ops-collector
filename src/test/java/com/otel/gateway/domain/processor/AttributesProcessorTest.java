package com.otel.gateway.domain.processor;

import com.otel.gateway.domain.model.DataPoint;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class AttributesProcessorTest {

    @Test
    @DisplayName("should insert new attribute")
    void shouldInsertNewAttribute() {
        AttributesProcessor<DataPoint> processor = AttributesProcessor.<DataPoint>builder()
            .attributeExtractor(DataPoint::getAttributes)
            .attributeSetter((dp, attrs) -> DataPoint.builder()
                .traceData(dp.getTraceData())
                .timestamp(dp.getTimestamp())
                .attributes(attrs)
                .build())
            .insert("environment", "production")
            .build();

        DataPoint input = DataPoint.builder()
            .timestamp(System.currentTimeMillis())
            .build();

        DataPoint result = processor.process(input).block();
        
        assertEquals("production", result.getAttributes().get("environment"));
    }

    @Test
    @DisplayName("should update existing attribute")
    void shouldUpdateExistingAttribute() {
        AttributesProcessor<DataPoint> processor = AttributesProcessor.<DataPoint>builder()
            .attributeExtractor(DataPoint::getAttributes)
            .attributeSetter((dp, attrs) -> DataPoint.builder()
                .traceData(dp.getTraceData())
                .timestamp(dp.getTimestamp())
                .attributes(attrs)
                .build())
            .update("service", "new-service")
            .build();

        DataPoint input = DataPoint.builder()
            .timestamp(System.currentTimeMillis())
            .addAttribute("service", "old-service")
            .build();

        DataPoint result = processor.process(input).block();
        
        assertEquals("new-service", result.getAttributes().get("service"));
    }

    @Test
    @DisplayName("should delete attribute")
    void shouldDeleteAttribute() {
        AttributesProcessor<DataPoint> processor = AttributesProcessor.<DataPoint>builder()
            .attributeExtractor(DataPoint::getAttributes)
            .attributeSetter((dp, attrs) -> DataPoint.builder()
                .traceData(dp.getTraceData())
                .timestamp(dp.getTimestamp())
                .attributes(attrs)
                .build())
            .delete("sensitive")
            .build();

        DataPoint input = DataPoint.builder()
            .timestamp(System.currentTimeMillis())
            .addAttribute("sensitive", "secret")
            .addAttribute("public", "value")
            .build();

        DataPoint result = processor.process(input).block();
        
        assertFalse(result.getAttributes().containsKey("sensitive"));
        assertTrue(result.getAttributes().containsKey("public"));
    }

    @Test
    @DisplayName("should hash attribute value")
    void shouldHashAttributeValue() {
        AttributesProcessor<DataPoint> processor = AttributesProcessor.<DataPoint>builder()
            .attributeExtractor(DataPoint::getAttributes)
            .attributeSetter((dp, attrs) -> DataPoint.builder()
                .traceData(dp.getTraceData())
                .timestamp(dp.getTimestamp())
                .attributes(attrs)
                .build())
            .hash("email")
            .build();

        DataPoint input = DataPoint.builder()
            .timestamp(System.currentTimeMillis())
            .addAttribute("email", "user@example.com")
            .build();

        DataPoint result = processor.process(input).block();
        
        assertNotEquals("user@example.com", result.getAttributes().get("email"));
        assertTrue(result.getAttributes().get("email").length() > 0);
    }

    @Test
    @DisplayName("should support multiple actions")
    void shouldSupportMultipleActions() {
        AttributesProcessor<DataPoint> processor = AttributesProcessor.<DataPoint>builder()
            .attributeExtractor(DataPoint::getAttributes)
            .attributeSetter((dp, attrs) -> DataPoint.builder()
                .traceData(dp.getTraceData())
                .timestamp(dp.getTimestamp())
                .attributes(attrs)
                .build())
            .insert("env", "prod")
            .delete("password")
            .update("version", "2.0")
            .build();

        DataPoint input = DataPoint.builder()
            .timestamp(System.currentTimeMillis())
            .addAttribute("password", "secret")
            .addAttribute("version", "1.0")
            .build();

        DataPoint result = processor.process(input).block();
        
        assertEquals("prod", result.getAttributes().get("env"));
        assertFalse(result.getAttributes().containsKey("password"));
        assertEquals("2.0", result.getAttributes().get("version"));
    }
}
