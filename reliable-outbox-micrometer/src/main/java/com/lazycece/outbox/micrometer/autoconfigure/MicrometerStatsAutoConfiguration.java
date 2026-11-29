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
import com.lazycece.outbox.micrometer.MicrometerOutboxStatsBinder;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Registers the snapshot gauge binder when a stats provider exists. Runs after the starter's
 * monitoring auto-configuration so the provider bean is already known.
 *
 * @author lazycece
 */
@AutoConfiguration(afterName = {
        "com.lazycece.outbox.autoconfigure.ReliableOutboxMonitoringAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.MetricsAutoConfiguration"})
@ConditionalOnClass(MeterRegistry.class)
@ConditionalOnBean(OutboxStatsProvider.class)
@ConditionalOnProperty(prefix = "reliable-outbox.monitoring", name = "enabled",
        havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(OutboxMonitoringProperties.class)
public class MicrometerStatsAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnBean(MeterRegistry.class)
    public MicrometerOutboxStatsBinder micrometerOutboxStatsBinder(OutboxStatsProvider provider,
            MeterRegistry registry, OutboxMonitoringProperties properties) {
        return new MicrometerOutboxStatsBinder(provider, registry, properties.getRetryBuckets());
    }
}
