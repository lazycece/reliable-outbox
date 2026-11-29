package com.lazycece.outbox.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import com.lazycece.outbox.core.model.OutboxStatus;
import com.lazycece.outbox.core.monitoring.OutboxStatsProvider;
import com.lazycece.outbox.core.monitoring.OutboxStatsRepository;
import java.time.LocalDateTime;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class ReliableOutboxMonitoringAutoConfigurationTest {

    private static final class StubStatsRepository implements OutboxStatsRepository {
        @Override
        public Map<OutboxStatus, Long> countByStatus() {
            return Map.of();
        }

        @Override
        public LocalDateTime oldestPendingCreatedAt() {
            return null;
        }

        @Override
        public Map<Integer, Long> pendingRetryDistribution() {
            return Map.of();
        }
    }

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    ReliableOutboxMonitoringAutoConfiguration.class));

    @Test
    void registersProviderWhenStatsRepositoryPresent() {
        runner.withBean(OutboxStatsRepository.class, StubStatsRepository::new)
                .run(context -> assertThat(context).hasSingleBean(OutboxStatsProvider.class));
    }

    @Test
    void noProviderWhenStatsRepositoryAbsent() {
        runner.run(context -> assertThat(context).doesNotHaveBean(OutboxStatsProvider.class));
    }
}
