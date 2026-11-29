package com.lazycece.outbox.monitoring;

import static org.assertj.core.api.Assertions.assertThat;

import com.lazycece.outbox.core.model.OutboxStatus;
import com.lazycece.outbox.core.monitoring.OutboxStats;
import com.lazycece.outbox.core.monitoring.OutboxStatsProvider;
import com.lazycece.outbox.core.monitoring.OutboxStatsRepository;
import java.time.LocalDateTime;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;

class OutboxStatsProviderTest {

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
    void emptySnapshotBeforeFirstRefresh() {
        OutboxStatsProvider provider = new OutboxStatsProvider(new StubRepository());
        OutboxStats stats = provider.snapshot();
        assertThat(stats.refreshedAt()).isNull();
        assertThat(stats.count(OutboxStatus.PENDING)).isZero();
        assertThat(stats.oldestPendingCreatedAt()).isNull();
        assertThat(stats.pendingRetryDistribution()).isEmpty();
    }

    @Test
    void refreshReplacesSnapshot() {
        StubRepository repo = new StubRepository();
        repo.counts.put(OutboxStatus.PENDING, 3L);
        repo.counts.put(OutboxStatus.DEAD, 1L);
        repo.oldest = LocalDateTime.now().minusMinutes(2);
        repo.retries.put(0, 2L);
        repo.retries.put(1, 1L);
        OutboxStatsProvider provider = new OutboxStatsProvider(repo);

        OutboxStats stats = provider.refresh();

        assertThat(stats.refreshedAt()).isNotNull();
        assertThat(stats.count(OutboxStatus.PENDING)).isEqualTo(3L);
        assertThat(stats.count(OutboxStatus.SENT)).isZero();
        assertThat(stats.oldestPendingCreatedAt()).isEqualTo(repo.oldest);
        assertThat(stats.pendingRetryDistribution()).containsEntry(1, 1L);
        assertThat(provider.snapshot()).isSameAs(stats);
    }
}
