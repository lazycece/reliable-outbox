package com.lazycece.outbox.micrometer;

import static org.assertj.core.api.Assertions.assertThat;

import com.lazycece.outbox.core.model.OutboxStatus;
import com.lazycece.outbox.core.monitoring.OutboxStatsProvider;
import com.lazycece.outbox.core.monitoring.OutboxStatsRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.LocalDateTime;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class MicrometerOutboxStatsBinderTest {

    static final class StubRepository implements OutboxStatsRepository {
        final Map<OutboxStatus, Long> counts = new EnumMap<>(OutboxStatus.class);
        LocalDateTime oldest;
        final Map<Integer, Long> retries = new HashMap<>();

        @Override
        public Map<OutboxStatus, Long> countByStatus() {
            return counts;
        }

        @Override
        public LocalDateTime oldestPendingCreatedAt() {
            return oldest;
        }

        @Override
        public Map<Integer, Long> pendingRetryDistribution() {
            return retries;
        }
    }

    @Test
    void bindsGaugesFromSnapshot() {
        StubRepository repo = new StubRepository();
        repo.counts.put(OutboxStatus.PENDING, 5L);
        repo.counts.put(OutboxStatus.SENT, 7L);
        repo.counts.put(OutboxStatus.DEAD, 2L);
        repo.oldest = LocalDateTime.now().minusSeconds(30);
        repo.retries.put(0, 3L);
        repo.retries.put(2, 2L);
        OutboxStatsProvider provider = new OutboxStatsProvider(repo);
        provider.refresh();

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        new MicrometerOutboxStatsBinder(provider, registry, 5);

        assertThat(registry.get("outbox.messages").tag("status", "pending").gauge().value())
                .isEqualTo(5.0);
        assertThat(registry.get("outbox.messages").tag("status", "sent").gauge().value())
                .isEqualTo(7.0);
        assertThat(registry.get("outbox.messages").tag("status", "dead").gauge().value())
                .isEqualTo(2.0);
        assertThat(registry.get("outbox.pending.retries").tag("retry_count", "0").gauge().value())
                .isEqualTo(3.0);
        assertThat(registry.get("outbox.pending.retries").tag("retry_count", "2").gauge().value())
                .isEqualTo(2.0);
        assertThat(registry.get("outbox.pending.oldest.age.seconds").gauge().value())
                .isBetween(29.0, 32.0);
    }

    @Test
    void oldestAgeIsZeroWithoutPending() {
        OutboxStatsProvider provider = new OutboxStatsProvider(new StubRepository());
        provider.refresh();

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        new MicrometerOutboxStatsBinder(provider, registry, 5);

        assertThat(registry.get("outbox.pending.oldest.age.seconds").gauge().value())
                .isZero();
    }
}
