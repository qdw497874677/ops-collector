package com.otel.gateway.domain.model;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class MetricsBatchTest {

    @Nested
    @DisplayName("empty()")
    class EmptyTests {

        @Test
        @DisplayName("should create empty batch")
        void shouldCreateEmptyBatch() {
            MetricsBatch batch = MetricsBatch.empty();

            assertTrue(batch.isEmpty());
            assertEquals(0, batch.size());
        }

        @Test
        @DisplayName("should return same singleton instance")
        void shouldReturnSameSingletonInstance() {
            MetricsBatch batch1 = MetricsBatch.empty();
            MetricsBatch batch2 = MetricsBatch.empty();

            assertSame(batch1, batch2);
        }
    }

    @Nested
    @DisplayName("of(MetricData...)")
    class OfTests {

        @Test
        @DisplayName("should create batch with metrics")
        void shouldCreateBatchWithMetrics() {
            MetricData m1 = MetricData.gauge("cpu", 80.0);
            MetricData m2 = MetricData.counter("requests", 100);

            MetricsBatch batch = MetricsBatch.of(m1, m2);

            assertFalse(batch.isEmpty());
            assertEquals(2, batch.size());
            assertEquals(List.of(m1, m2), batch.getMetrics());
        }

        @Test
        @DisplayName("should create empty batch with no args")
        void shouldCreateEmptyBatchWithNoArgs() {
            MetricsBatch batch = MetricsBatch.of();

            assertTrue(batch.isEmpty());
            assertEquals(0, batch.size());
        }
    }

    @Nested
    @DisplayName("add(MetricData)")
    class AddTests {

        @Test
        @DisplayName("should return new instance without modifying original")
        void shouldReturnNewInstanceWithoutModifyingOriginal() {
            MetricData m1 = MetricData.gauge("cpu", 80.0);
            MetricData m2 = MetricData.counter("requests", 100);

            MetricsBatch original = MetricsBatch.of(m1);
            MetricsBatch modified = original.add(m2);

            assertNotSame(original, modified);
            assertEquals(1, original.size());
            assertEquals(2, modified.size());
        }

        @Test
        @DisplayName("should add metric to empty batch")
        void shouldAddMetricToEmptyBatch() {
            MetricData m1 = MetricData.gauge("cpu", 80.0);

            MetricsBatch batch = MetricsBatch.empty().add(m1);

            assertEquals(1, batch.size());
            assertEquals(m1, batch.getMetrics().get(0));
        }
    }

    @Nested
    @DisplayName("merge(MetricsBatch)")
    class MergeTests {

        @Test
        @DisplayName("should merge two batches")
        void shouldMergeTwoBatches() {
            MetricData m1 = MetricData.gauge("cpu", 80.0);
            MetricData m2 = MetricData.counter("requests", 100);
            MetricData m3 = MetricData.histogram("latency", 50.0);

            MetricsBatch batch1 = MetricsBatch.of(m1, m2);
            MetricsBatch batch2 = MetricsBatch.of(m3);

            MetricsBatch merged = batch1.merge(batch2);

            assertEquals(3, merged.size());
            assertEquals(List.of(m1, m2, m3), merged.getMetrics());
        }

        @Test
        @DisplayName("should return new instance without modifying originals")
        void shouldReturnNewInstanceWithoutModifyingOriginals() {
            MetricData m1 = MetricData.gauge("cpu", 80.0);
            MetricData m2 = MetricData.counter("requests", 100);

            MetricsBatch batch1 = MetricsBatch.of(m1);
            MetricsBatch batch2 = MetricsBatch.of(m2);

            MetricsBatch merged = batch1.merge(batch2);

            assertNotSame(merged, batch1);
            assertNotSame(merged, batch2);
            assertEquals(1, batch1.size());
            assertEquals(1, batch2.size());
        }

        @Test
        @DisplayName("should return original when merging with empty")
        void shouldReturnOriginalWhenMergingWithEmpty() {
            MetricData m1 = MetricData.gauge("cpu", 80.0);

            MetricsBatch batch = MetricsBatch.of(m1);
            MetricsBatch merged = batch.merge(MetricsBatch.empty());

            assertEquals(1, merged.size());
        }
    }

    @Nested
    @DisplayName("Immutability")
    class ImmutabilityTests {

        @Test
        @DisplayName("getMetrics() should return unmodifiable list")
        void getMetricsShouldReturnUnmodifiableList() {
            MetricData m1 = MetricData.gauge("cpu", 80.0);
            MetricData m2 = MetricData.counter("requests", 100);

            MetricsBatch batch = MetricsBatch.of(m1);
            List<MetricData> metrics = batch.getMetrics();

            assertThrows(UnsupportedOperationException.class, () -> metrics.add(m2));
        }
    }

    @Nested
    @DisplayName("size() and isEmpty()")
    class SizeAndEmptyTests {

        @Test
        @DisplayName("size() should return correct count")
        void sizeShouldReturnCorrectCount() {
            MetricData m1 = MetricData.gauge("cpu", 80.0);
            MetricData m2 = MetricData.counter("requests", 100);

            MetricsBatch batch = MetricsBatch.of(m1, m2);

            assertEquals(2, batch.size());
        }

        @Test
        @DisplayName("isEmpty() should return true for empty batch")
        void isEmptyShouldReturnTrueForEmptyBatch() {
            assertTrue(MetricsBatch.empty().isEmpty());
            assertTrue(MetricsBatch.of().isEmpty());
        }

        @Test
        @DisplayName("isEmpty() should return false for non-empty batch")
        void isEmptyShouldReturnFalseForNonEmptyBatch() {
            MetricData m1 = MetricData.gauge("cpu", 80.0);
            assertFalse(MetricsBatch.of(m1).isEmpty());
        }
    }
}
