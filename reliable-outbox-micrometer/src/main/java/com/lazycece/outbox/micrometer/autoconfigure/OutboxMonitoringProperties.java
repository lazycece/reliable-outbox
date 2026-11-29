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

import jakarta.annotation.PostConstruct;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Monitoring settings for the Micrometer integration.
 *
 * @author lazycece
 */
@ConfigurationProperties(prefix = "reliable-outbox.monitoring")
public class OutboxMonitoringProperties {

    /**
     * Master switch for the Micrometer integration; when false no listener, binder, or health
     * indicator is registered.
     */
    private boolean enabled = true;
    private final Tags tags = new Tags();
    private final Health health = new Health();
    /**
     * Highest retry_count bucket exposed as a gauge; larger values are not exported.
     */
    private int retryBuckets = 10;

    @PostConstruct
    public void validate() {
        if (retryBuckets < 0) {
            throw new IllegalStateException(
                    "reliable-outbox.monitoring.retry-buckets must not be negative");
        }
        health.validate();
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public Tags getTags() {
        return tags;
    }

    public Health getHealth() {
        return health;
    }

    public int getRetryBuckets() {
        return retryBuckets;
    }

    public void setRetryBuckets(int retryBuckets) {
        this.retryBuckets = retryBuckets;
    }

    public static class Tags {

        private boolean bizCode = true;
        private boolean topic = true;

        public boolean isBizCode() {
            return bizCode;
        }

        public void setBizCode(boolean bizCode) {
            this.bizCode = bizCode;
        }

        public boolean isTopic() {
            return topic;
        }

        public void setTopic(boolean topic) {
            this.topic = topic;
        }
    }

    public static class Health {

        private boolean enabled = false;
        private Duration oldestPendingThreshold = Duration.ofMinutes(5);
        private Duration staleThreshold = Duration.ofSeconds(60);

        void validate() {
            if (oldestPendingThreshold.isNegative() || oldestPendingThreshold.isZero()) {
                throw new IllegalStateException(
                        "reliable-outbox.monitoring.health.oldest-pending-threshold must be "
                                + "greater than 0");
            }
            if (staleThreshold.isNegative() || staleThreshold.isZero()) {
                throw new IllegalStateException(
                        "reliable-outbox.monitoring.health.stale-threshold must be greater than 0");
            }
        }

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getOldestPendingThreshold() {
            return oldestPendingThreshold;
        }

        public void setOldestPendingThreshold(Duration oldestPendingThreshold) {
            this.oldestPendingThreshold = oldestPendingThreshold;
        }

        public Duration getStaleThreshold() {
            return staleThreshold;
        }

        public void setStaleThreshold(Duration staleThreshold) {
            this.staleThreshold = staleThreshold;
        }
    }
}
