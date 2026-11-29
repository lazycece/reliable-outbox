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
package com.lazycece.outbox.micrometer.autoconfigure;

import com.lazycece.outbox.core.spi.LoggingMessageListener;
import com.lazycece.outbox.core.spi.MessageListener;
import com.lazycece.outbox.micrometer.CompositeMessageListener;
import com.lazycece.outbox.micrometer.MicrometerMessageListener;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Registers a listener that records Micrometer counters while delegating to the default logging
 * listener. Runs before the core auto-configuration so it replaces the default
 * {@code LoggingMessageListener}; it only activates when a {@link MeterRegistry} bean exists (e.g.
 * from Actuator), so the module stays inert otherwise.
 *
 * @author lazycece
 */
@AutoConfiguration(
        beforeName = "com.lazycece.outbox.autoconfigure.ReliableOutboxAutoConfiguration",
        afterName = "org.springframework.boot.micrometer.metrics.autoconfigure.MetricsAutoConfiguration")
@ConditionalOnClass(MeterRegistry.class)
@ConditionalOnBean(MeterRegistry.class)
@ConditionalOnProperty(prefix = "reliable-outbox.monitoring", name = "enabled",
        havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(OutboxMonitoringProperties.class)
public class MicrometerListenerAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(MessageListener.class)
    public MessageListener micrometerMessageListener(MeterRegistry registry,
            OutboxMonitoringProperties properties) {
        return new CompositeMessageListener(
                new LoggingMessageListener(),
                new MicrometerMessageListener(registry,
                        properties.getTags().isBizCode(), properties.getTags().isTopic()));
    }
}
