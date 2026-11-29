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
package com.lazycece.outbox.core.monitoring;

import java.time.LocalDateTime;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Holds the latest {@link OutboxStats} snapshot.
 *
 * <p>{@link #refresh()} queries the database and is driven by the integrator's own scheduler;
 * the component embeds no scheduling. {@link #snapshot()} only reads the cache and never queries.
 *
 * @author lazycece
 */
public class OutboxStatsProvider {

    private final OutboxStatsRepository repository;
    private final AtomicReference<OutboxStats> snapshot =
            new AtomicReference<>(OutboxStats.empty());

    public OutboxStatsProvider(OutboxStatsRepository repository) {
        this.repository = repository;
    }

    public OutboxStats snapshot() {
        return snapshot.get();
    }

    public OutboxStats refresh() {
        OutboxStats stats = new OutboxStats(
                repository.countByStatus(),
                repository.oldestPendingCreatedAt(),
                repository.pendingRetryDistribution(),
                LocalDateTime.now());
        snapshot.set(stats);
        return stats;
    }
}
