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
 * Immutable point-in-time snapshot of outbox state.
 *
 * @author lazycece
 */
public record OutboxStats(
        Map<OutboxStatus, Long> countByStatus,
        LocalDateTime oldestPendingCreatedAt,
        Map<Integer, Long> pendingRetryDistribution,
        LocalDateTime refreshedAt) {

    public OutboxStats {
        countByStatus = countByStatus == null ? Map.of() : Map.copyOf(countByStatus);
        pendingRetryDistribution =
                pendingRetryDistribution == null ? Map.of() : Map.copyOf(pendingRetryDistribution);
    }

    public static OutboxStats empty() {
        return new OutboxStats(Map.of(), null, Map.of(), null);
    }

    public long count(OutboxStatus status) {
        return countByStatus.getOrDefault(status, 0L);
    }
}
