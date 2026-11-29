/*
 *    Copyright (C) $YEAR lazycece<lazycece@gmail.com>. All rights reserved.
 *
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */
package com.lazycece.outbox.micrometer;

import com.lazycece.outbox.core.model.OutboxMessage;
import com.lazycece.outbox.core.spi.MessageListener;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;

/**
 * Maps outbox lifecycle events to Micrometer counters. Thread-safe; may be called concurrently by
 * dispatch threads.
 *
 * @author lazycece
 */
public class MicrometerMessageListener implements MessageListener {

    private final MeterRegistry registry;
    private final boolean tagBizCode;
    private final boolean tagTopic;

    public MicrometerMessageListener(MeterRegistry registry, boolean tagBizCode,
            boolean tagTopic) {
        this.registry = registry;
        this.tagBizCode = tagBizCode;
        this.tagTopic = tagTopic;
    }

    @Override
    public void onSent(OutboxMessage message) {
        counter("outbox.dispatched", message, Tags.empty()).increment();
    }

    @Override
    public void onFailed(OutboxMessage message, int retryCount, Throwable error) {
        counter("outbox.publish.failed", message,
                Tags.of("retry_count", Integer.toString(retryCount))).increment();
    }

    @Override
    public void onDead(OutboxMessage message) {
        counter("outbox.dead", message, Tags.empty()).increment();
    }

    @Override
    public void onLeaseLost(OutboxMessage message, String reason) {
        registry.counter("outbox.lease.lost", "reason", reason == null ? "unknown" : reason)
                .increment();
    }

    private Counter counter(String name, OutboxMessage message, Tags extra) {
        Tags tags = Tags.empty();
        if (tagBizCode) {
            tags = tags.and("biz_code", message.getBizCode());
        }
        if (tagTopic) {
            tags = tags.and("topic", message.getTopic());
        }
        return registry.counter(name, tags.and(extra));
    }
}
