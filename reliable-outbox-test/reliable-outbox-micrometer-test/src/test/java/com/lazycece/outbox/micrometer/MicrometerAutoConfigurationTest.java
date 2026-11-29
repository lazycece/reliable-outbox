package com.lazycece.outbox.micrometer;

import static org.assertj.core.api.Assertions.assertThat;

import com.lazycece.outbox.core.model.OutboxMessage;
import com.lazycece.outbox.core.model.OutboxStatus;
import com.lazycece.outbox.core.monitoring.OutboxStatsProvider;
import com.lazycece.outbox.core.monitoring.OutboxStatsRepository;
import com.lazycece.outbox.core.spi.MessageListener;
import com.lazycece.outbox.micrometer.autoconfigure.MicrometerHealthAutoConfiguration;
import com.lazycece.outbox.micrometer.autoconfigure.MicrometerListenerAutoConfiguration;
import com.lazycece.outbox.micrometer.autoconfigure.MicrometerStatsAutoConfiguration;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.LocalDateTime;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class MicrometerAutoConfigurationTest {

    static final class StubStatsRepository implements OutboxStatsRepository {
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

    private static OutboxMessage message() {
        OutboxMessage message = new OutboxMessage();
        message.setMsgId("m1");
        message.setBizCode("order");
        message.setTopic("order-events");
        message.setStatus(OutboxStatus.PENDING);
        return message;
    }

    @Test
    void listenerIsSkippedWithoutMeterRegistry() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        MicrometerListenerAutoConfiguration.class))
                .run(context -> assertThat(context).doesNotHaveBean(MessageListener.class));
    }

    @Test
    void listenerComposesLoggingAndMetricsWhenRegistryPresent() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        MicrometerListenerAutoConfiguration.class))
                .withBean(SimpleMeterRegistry.class)
                .run(context -> {
                    assertThat(context).hasSingleBean(MessageListener.class);
                    context.getBean(MessageListener.class).onSent(message());
                    assertThat(context.getBean(SimpleMeterRegistry.class)
                            .get("outbox.dispatched")
                            .tags("biz_code", "order", "topic", "order-events")
                            .counter().count()).isEqualTo(1.0);
                });
    }

    @Test
    void listenerIsSkippedWhenMonitoringDisabled() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        MicrometerListenerAutoConfiguration.class))
                .withBean(SimpleMeterRegistry.class)
                .withPropertyValues("reliable-outbox.monitoring.enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean(MessageListener.class));
    }

    @Test
    void statsBinderRequiresProviderAndRegistry() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        MicrometerStatsAutoConfiguration.class))
                .withBean(OutboxStatsProvider.class,
                        () -> new OutboxStatsProvider(new StubStatsRepository()))
                .withBean(SimpleMeterRegistry.class)
                .run(context -> assertThat(context)
                        .hasSingleBean(MicrometerOutboxStatsBinder.class));
    }

    @Test
    void statsBinderSkippedWithoutRegistry() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        MicrometerStatsAutoConfiguration.class))
                .withBean(OutboxStatsProvider.class,
                        () -> new OutboxStatsProvider(new StubStatsRepository()))
                .run(context -> assertThat(context)
                        .doesNotHaveBean(MicrometerOutboxStatsBinder.class));
    }

    @Test
    void healthIndicatorRequiresOptIn() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        MicrometerHealthAutoConfiguration.class))
                .withBean(OutboxStatsProvider.class,
                        () -> new OutboxStatsProvider(new StubStatsRepository()))
                .run(context -> assertThat(context)
                        .doesNotHaveBean(OutboxHealthIndicator.class));

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        MicrometerHealthAutoConfiguration.class))
                .withBean(OutboxStatsProvider.class,
                        () -> new OutboxStatsProvider(new StubStatsRepository()))
                .withPropertyValues("reliable-outbox.monitoring.health.enabled=true")
                .run(context -> assertThat(context)
                        .hasSingleBean(OutboxHealthIndicator.class));
    }

    @Test
    void healthIndicatorSkippedWhenMonitoringDisabled() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                        MicrometerHealthAutoConfiguration.class))
                .withBean(OutboxStatsProvider.class,
                        () -> new OutboxStatsProvider(new StubStatsRepository()))
                .withPropertyValues(
                        "reliable-outbox.monitoring.health.enabled=true",
                        "reliable-outbox.monitoring.enabled=false")
                .run(context -> assertThat(context)
                        .doesNotHaveBean(OutboxHealthIndicator.class));
    }
}
