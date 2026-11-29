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

import com.lazycece.outbox.core.model.OutboxMessage;
import com.lazycece.outbox.core.spi.MessageListener;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Fans out lifecycle events to several {@link MessageListener} delegates so the built-in logging
 * listener and the Micrometer listener can coexist. A failure in one delegate does not prevent the
 * others from running.
 *
 * @author lazycece
 */
public class CompositeMessageListener implements MessageListener {

    private static final Logger log = LoggerFactory.getLogger(CompositeMessageListener.class);

    private final List<MessageListener> delegates;

    public CompositeMessageListener(MessageListener... delegates) {
        this.delegates = delegates == null ? List.of() : List.of(delegates);
    }

    @Override
    public void onSent(OutboxMessage message) {
        for (MessageListener delegate : delegates) {
            try {
                delegate.onSent(message);
            } catch (Exception ex) {
                log.warn("outbox listener failed on sent, msgId={}", message.getMsgId(), ex);
            }
        }
    }

    @Override
    public void onFailed(OutboxMessage message, int retryCount, Throwable error) {
        for (MessageListener delegate : delegates) {
            try {
                delegate.onFailed(message, retryCount, error);
            } catch (Exception ex) {
                log.warn("outbox listener failed on failed, msgId={}", message.getMsgId(), ex);
            }
        }
    }

    @Override
    public void onDead(OutboxMessage message) {
        for (MessageListener delegate : delegates) {
            try {
                delegate.onDead(message);
            } catch (Exception ex) {
                log.warn("outbox listener failed on dead, msgId={}", message.getMsgId(), ex);
            }
        }
    }

    @Override
    public void onLeaseLost(OutboxMessage message, String reason) {
        for (MessageListener delegate : delegates) {
            try {
                delegate.onLeaseLost(message, reason);
            } catch (Exception ex) {
                log.warn("outbox listener failed on lease lost, msgId={}", message.getMsgId(), ex);
            }
        }
    }
}
