package com.lazycece.outbox.micrometer;

import static org.assertj.core.api.Assertions.assertThat;

import com.lazycece.outbox.core.model.OutboxStatus;
import com.lazycece.outbox.core.monitoring.OutboxStats;
import com.lazycece.outbox.core.monitoring.OutboxStatsProvider;
import com.lazycece.outbox.core.monitoring.OutboxStatsRepository;
import com.lazycece.outbox.micrometer.autoconfigure.OutboxMonitoringProperties;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;

class OutboxHealthIndicatorTest {

    static final class StubRepository implements OutboxStatsRepository {
        OutboxStats fixed;

        @Override
        public Map<OutboxStatus, Long> countByStatus() {
            return fixed.countByStatus();
        }

        @Override
        public LocalDateTime oldestPendingCreatedAt() {
            return fixed.oldestPendingCreatedAt();
        }

        @Override
        public Map<Integer, Long> pendingRetryDistribution() {
            return fixed.pendingRetryDistribution();
        }
    }

    /** Provider subclass returning a crafted snapshot so staleness can be tested. */
    static final class FixedProvider extends OutboxStatsProvider {
        private final OutboxStats stats;

        FixedProvider(OutboxStats stats) {
            super(new StubRepository());
            this.stats = stats;
        }

        @Override
        public OutboxStats snapshot() {
            return stats;
        }
    }

    private OutboxMonitoringProperties properties() {
        OutboxMonitoringProperties p = new OutboxMonitoringProperties();
        p.getHealth().setOldestPendingThreshold(Duration.ofMinutes(5));
        p.getHealth().setStaleThreshold(Duration.ofSeconds(60));
        return p;
    }

    @Test
    void unknownWhenNeverRefreshed() {
        OutboxStatsProvider provider = new OutboxStatsProvider(new StubRepository());
        Health health = new OutboxHealthIndicator(provider, properties()).health();
        assertThat(health.getStatus()).isEqualTo(Status.UNKNOWN);
    }

    @Test
    void upWhenFreshAndNoBacklog() {
        OutboxStats stats = new OutboxStats(
                Map.of(OutboxStatus.PENDING, 1L), LocalDateTime.now().minusSeconds(5),
                Map.of(), LocalDateTime.now());
        Health health = new OutboxHealthIndicator(new FixedProvider(stats), properties()).health();
        assertThat(health.getStatus()).isEqualTo(Status.UP);
    }

    @Test
    void degradedWhenOldestPendingExceedsThreshold() {
        OutboxStats stats = new OutboxStats(
                Map.of(OutboxStatus.PENDING, 1L), LocalDateTime.now().minusMinutes(10),
                Map.of(), LocalDateTime.now());
        Health health = new OutboxHealthIndicator(new FixedProvider(stats), properties()).health();
        assertThat(health.getStatus().getCode()).isEqualTo("DEGRADED");
    }

    @Test
    void degradedWhenSnapshotStale() {
        OutboxStats stats = new OutboxStats(
                Map.of(), null, Map.of(), LocalDateTime.now().minusMinutes(5));
        Health health = new OutboxHealthIndicator(new FixedProvider(stats), properties()).health();
        assertThat(health.getStatus().getCode()).isEqualTo("DEGRADED");
    }
}
