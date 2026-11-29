package com.lazycece.outbox.repository;

import static org.assertj.core.api.Assertions.assertThat;

import com.lazycece.outbox.core.model.OutboxMessage;
import com.lazycece.outbox.core.model.OutboxStatus;
import com.lazycece.outbox.core.repository.JdbcOutboxRepository;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.UUID;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.DatabasePopulatorUtils;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

class JdbcOutboxRepositoryStatsTest {

    private JdbcTemplate jdbcTemplate;
    private JdbcOutboxRepository repository;

    @BeforeEach
    void setUp() {
        JdbcDataSource dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:" + UUID.randomUUID()
                + ";MODE=MySQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1");
        dataSource.setUser("sa");
        DatabasePopulatorUtils.execute(
                new ResourceDatabasePopulator(new ClassPathResource("schema-h2.sql")), dataSource);
        jdbcTemplate = new JdbcTemplate(dataSource);
        repository = new JdbcOutboxRepository(jdbcTemplate, "t_outbox");
    }

    private void insert(String msgId, LocalDateTime createdAt) {
        LocalDateTime now = LocalDateTime.now();
        OutboxMessage m = new OutboxMessage();
        m.setMsgId(msgId);
        m.setBizCode("order");
        m.setTopic("order-events");
        m.setPayload("{}");
        m.setStatus(OutboxStatus.PENDING);
        m.setNextRetryTime(now.plusSeconds(30));
        m.setCreatedAt(createdAt);
        m.setUpdatedAt(now);
        repository.insert(m);
    }

    @Test
    void aggregatesCountsOldestAndRetryDistribution() {
        LocalDateTime base = LocalDateTime.now().minusHours(1);
        insert("a", base.minusSeconds(100));
        insert("b", base.minusSeconds(50));
        insert("c", base.minusSeconds(10));
        insert("d", base.minusSeconds(5));
        jdbcTemplate.update("UPDATE t_outbox SET retry_count = 2 WHERE msg_id = 'b'");
        jdbcTemplate.update("UPDATE t_outbox SET status = 1 WHERE msg_id = 'c'");
        jdbcTemplate.update("UPDATE t_outbox SET status = 2 WHERE msg_id = 'd'");

        assertThat(repository.countByStatus())
                .containsEntry(OutboxStatus.PENDING, 2L)
                .containsEntry(OutboxStatus.SENT, 1L)
                .containsEntry(OutboxStatus.DEAD, 1L);
        assertThat(Duration.between(base.minusSeconds(100),
                repository.oldestPendingCreatedAt()).abs())
                .isLessThanOrEqualTo(Duration.ofMillis(1));
        assertThat(repository.pendingRetryDistribution())
                .containsEntry(0, 1L)
                .containsEntry(2, 1L);
    }

    @Test
    void emptyTableReportsZeroCountsAndNoOldest() {
        assertThat(repository.countByStatus())
                .containsEntry(OutboxStatus.PENDING, 0L)
                .containsEntry(OutboxStatus.SENT, 0L)
                .containsEntry(OutboxStatus.DEAD, 0L);
        assertThat(repository.oldestPendingCreatedAt()).isNull();
        assertThat(repository.pendingRetryDistribution()).isEmpty();
    }
}
