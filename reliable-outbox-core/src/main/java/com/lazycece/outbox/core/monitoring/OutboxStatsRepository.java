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

import com.lazycece.outbox.core.model.OutboxStatus;
import java.time.LocalDateTime;
import java.util.Map;

/**
 * Read-only aggregate queries for monitoring.
 *
 * <p>Kept separate from {@link com.lazycece.outbox.core.repository.OutboxRepository} so custom
 * repository implementations are not forced to implement it. When the active repository does not
 * implement this interface, state metrics are unavailable and event metrics still work.
 *
 * @author lazycece
 */
public interface OutboxStatsRepository {

    /**
     * Row count per status; missing statuses are not required to be present.
     */
    Map<OutboxStatus, Long> countByStatus();

    /**
     * Smallest {@code created_at} among PENDING rows, or null when there are none.
     */
    LocalDateTime oldestPendingCreatedAt();

    /**
     * PENDING {@code retry_count} to row count.
     */
    Map<Integer, Long> pendingRetryDistribution();
}
