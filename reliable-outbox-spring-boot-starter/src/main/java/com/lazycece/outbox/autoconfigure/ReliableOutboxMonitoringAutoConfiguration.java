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
package com.lazycece.outbox.autoconfigure;

import com.lazycece.outbox.core.monitoring.OutboxStatsProvider;
import com.lazycece.outbox.core.monitoring.OutboxStatsRepository;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;

/**
 * Registers the stats provider only when the active repository also implements
 * {@link OutboxStatsRepository}. Runs after the core configuration so the repository bean is
 * already registered.
 *
 * @author lazycece
 */
@AutoConfiguration(after = ReliableOutboxAutoConfiguration.class)
@ConditionalOnBean(OutboxStatsRepository.class)
public class ReliableOutboxMonitoringAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public OutboxStatsProvider outboxStatsProvider(OutboxStatsRepository repository) {
        return new OutboxStatsProvider(repository);
    }
}
