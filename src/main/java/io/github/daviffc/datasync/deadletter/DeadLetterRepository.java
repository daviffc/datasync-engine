package io.github.daviffc.datasync.deadletter;

import io.github.daviffc.datasync.core.JsonValues;
import io.github.daviffc.datasync.core.RejectedRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.sql.Types;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;

/**
 * Writes rejected records to {@code datasync.dead_letters}. Called inside the same transaction as
 * the batch load, so a batch's good rows and its rejects are committed (or rolled back) together.
 */
@Repository
public class DeadLetterRepository {

    private final JdbcTemplate jdbcTemplate;
    private final JdbcClient jdbcClient;

    public DeadLetterRepository(JdbcTemplate jdbcTemplate, JdbcClient jdbcClient) {
        this.jdbcTemplate = jdbcTemplate;
        this.jdbcClient = jdbcClient;
    }

    public void saveAll(String pipelineName, Long runId, List<RejectedRecord> rejected) {
        if (rejected.isEmpty()) {
            return;
        }
        jdbcTemplate.batchUpdate("""
                        insert into datasync.dead_letters (pipeline_name, run_id, stage, reason, payload)
                        values (?, ?, ?, ?, cast(? as jsonb))
                        """,
                rejected,
                500,
                (statement, record) -> {
                    statement.setString(1, pipelineName);
                    if (runId == null) {
                        statement.setNull(2, Types.BIGINT);
                    } else {
                        statement.setLong(2, runId);
                    }
                    statement.setString(3, record.stage().name());
                    statement.setString(4, record.reason());
                    statement.setString(5, payloadJson(record.payload()));
                });
    }

    public List<DeadLetter> findByPipeline(String pipelineName, int limit) {
        return jdbcClient.sql("""
                        select id, pipeline_name, run_id, stage, reason, payload, created_at
                        from datasync.dead_letters
                        where pipeline_name = :name
                        order by id desc
                        limit :limit
                        """)
                .param("name", pipelineName)
                .param("limit", limit)
                .query((rs, rowNum) -> new DeadLetter(
                        rs.getLong("id"),
                        rs.getString("pipeline_name"),
                        rs.getObject("run_id", Long.class),
                        rs.getString("stage"),
                        rs.getString("reason"),
                        rs.getString("payload"),
                        rs.getObject("created_at", OffsetDateTime.class).toInstant()))
                .list();
    }

    private static String payloadJson(Map<String, Object> payload) {
        if (payload == null) {
            return null;
        }
        try {
            return JsonValues.write(payload);
        } catch (IllegalArgumentException e) {
            return JsonValues.write(Map.of("unserializable", String.valueOf(payload)));
        }
    }
}
