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

import com.lazycece.outbox.core.monitoring.OutboxStatsProvider;
import com.lazycece.outbox.micrometer.OutboxHealthIndicator;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Opt-in Actuator health indicator; disabled unless reliable-outbox.monitoring.health.enabled.
 *
 * @author lazycece
 */
@AutoConfiguration(afterName =
        "com.lazycece.outbox.autoconfigure.ReliableOutboxMonitoringAutoConfiguration")
@ConditionalOnClass(HealthIndicator.class)
@ConditionalOnBean(OutboxStatsProvider.class)
@ConditionalOnProperty(prefix = "reliable-outbox.monitoring.health", name = "enabled",
        havingValue = "true")
@EnableConfigurationProperties(OutboxMonitoringProperties.class)
public class MicrometerHealthAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "reliable-outbox.monitoring", name = "enabled",
            havingValue = "true", matchIfMissing = true)
    public OutboxHealthIndicator outboxHealthIndicator(OutboxStatsProvider provider,
            OutboxMonitoringProperties properties) {
        return new OutboxHealthIndicator(provider, properties);
    }
}
