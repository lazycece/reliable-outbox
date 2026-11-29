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

import com.lazycece.outbox.core.model.OutboxStatus;
import com.lazycece.outbox.core.monitoring.OutboxStats;
import com.lazycece.outbox.core.monitoring.OutboxStatsProvider;
import com.lazycece.outbox.micrometer.autoconfigure.OutboxMonitoringProperties;
import java.time.Duration;
import java.time.LocalDateTime;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;

/**
 * Reports backlog/staleness health from the cached snapshot.
 *
 * <p>DEAD is never cleaned, so an absolute DEAD count would pin health to DEGRADED forever; it is
 * shown as detail only.
 *
 * @author lazycece
 */
public class OutboxHealthIndicator implements HealthIndicator {

    private final OutboxStatsProvider provider;
    private final OutboxMonitoringProperties properties;

    public OutboxHealthIndicator(OutboxStatsProvider provider,
            OutboxMonitoringProperties properties) {
        this.provider = provider;
        this.properties = properties;
    }

    @Override
    public Health health() {
        OutboxStats stats = provider.snapshot();
        if (stats.refreshedAt() == null) {
            return Health.unknown().withDetail("reason", "outbox stats not refreshed").build();
        }
        LocalDateTime now = LocalDateTime.now();
        boolean stale = Duration.between(stats.refreshedAt(), now)
                .compareTo(properties.getHealth().getStaleThreshold()) > 0;
        Duration oldestAge = stats.oldestPendingCreatedAt() == null ? Duration.ZERO
                : Duration.between(stats.oldestPendingCreatedAt(), now);
        boolean backlog = oldestAge.compareTo(
                properties.getHealth().getOldestPendingThreshold()) > 0;

        Health.Builder builder = (stale || backlog)
                ? Health.status("DEGRADED") : Health.up();
        return builder
                .withDetail("pending", stats.count(OutboxStatus.PENDING))
                .withDetail("sent", stats.count(OutboxStatus.SENT))
                .withDetail("dead", stats.count(OutboxStatus.DEAD))
                .withDetail("oldestPendingAgeSeconds", Math.max(0L, oldestAge.getSeconds()))
                .withDetail("refreshedAt", stats.refreshedAt())
                .build();
    }
}
