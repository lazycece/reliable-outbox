package com.lazycece.outbox.micrometer;

import static org.assertj.core.api.Assertions.assertThat;

import com.lazycece.outbox.core.model.OutboxMessage;
import com.lazycece.outbox.core.model.OutboxStatus;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

class MicrometerMessageListenerTest {

    private OutboxMessage message() {
        OutboxMessage m = new OutboxMessage();
        m.setMsgId("m1");
        m.setBizCode("order");
        m.setTopic("order-events");
        m.setStatus(OutboxStatus.PENDING);
        return m;
    }

    @Test
    void countsLifecycleEvents() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerMessageListener listener = new MicrometerMessageListener(registry, true, true);

        listener.onSent(message());
        listener.onFailed(message(), 2, new RuntimeException("boom"));
        listener.onDead(message());
        listener.onLeaseLost(message(), "lease-lost-before-publish");

        assertThat(registry.get("outbox.dispatched")
                .tags("biz_code", "order", "topic", "order-events").counter().count())
                .isEqualTo(1.0);
        assertThat(registry.get("outbox.publish.failed")
                .tags("biz_code", "order", "topic", "order-events", "retry_count", "2")
                .counter().count()).isEqualTo(1.0);
        assertThat(registry.get("outbox.dead")
                .tags("biz_code", "order", "topic", "order-events").counter().count())
                .isEqualTo(1.0);
        assertThat(registry.get("outbox.lease.lost")
                .tag("reason", "lease-lost-before-publish").counter().count()).isEqualTo(1.0);
    }

    @Test
    void omitsTagsWhenDisabled() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerMessageListener listener = new MicrometerMessageListener(registry, false, false);

        listener.onSent(message());

        assertThat(registry.get("outbox.dispatched").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("outbox.dispatched").counter().getId().getTags()).isEmpty();
    }
}
