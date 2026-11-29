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
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Locale;

/**
 * Binds the cached outbox snapshot to Micrometer gauges. Gauges read the snapshot on scrape; the
 * snapshot is refreshed by the integrator calling {@link OutboxStatsProvider#refresh()}.
 *
 * @author lazycece
 */
public class MicrometerOutboxStatsBinder {

    public MicrometerOutboxStatsBinder(OutboxStatsProvider provider, MeterRegistry registry,
            int retryBuckets) {
        for (OutboxStatus status : OutboxStatus.values()) {
            Gauge.builder("outbox.messages", provider, p -> p.snapshot().count(status))
                    .tag("status", status.name().toLowerCase(Locale.ROOT))
                    .strongReference(true)
                    .register(registry);
        }
        Gauge.builder("outbox.pending.oldest.age.seconds", provider,
                        p -> oldestAgeSeconds(p.snapshot()))
                .strongReference(true)
                .register(registry);
        for (int i = 0; i <= retryBuckets; i++) {
            final int bucket = i;
            Gauge.builder("outbox.pending.retries", provider,
                            p -> p.snapshot().pendingRetryDistribution().getOrDefault(bucket, 0L))
                    .tag("retry_count", Integer.toString(bucket))
                    .strongReference(true)
                    .register(registry);
        }
    }

    private static double oldestAgeSeconds(OutboxStats stats) {
        if (stats.oldestPendingCreatedAt() == null) {
            return 0d;
        }
        double seconds = Duration.between(stats.oldestPendingCreatedAt(), LocalDateTime.now())
                .toMillis() / 1000.0;
        return Math.max(0d, seconds);
    }
}
