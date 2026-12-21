package io.github.daviffc.datasync.sync;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.OffsetDateTime;
import java.util.Optional;

@Repository
public class SyncStateRepository {

    private final JdbcClient jdbc;

    public SyncStateRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<SyncState> find(String pipelineName) {
        return jdbc.sql("""
                        select pipeline_name, cursor_field, watermark, updated_at
                        from datasync.sync_state
                        where pipeline_name = :name
                        """)
                .param("name", pipelineName)
                .query((rs, rowNum) -> new SyncState(
                        rs.getString("pipeline_name"),
                        rs.getString("cursor_field"),
                        rs.getString("watermark"),
                        rs.getObject("updated_at", OffsetDateTime.class).toInstant()))
                .optional();
    }

    /**
     * Upserts the watermark. Called inside the batch transaction, so it commits with the data.
     */
    public void save(String pipelineName, String cursorField, String watermark) {
        jdbc.sql("""
                        insert into datasync.sync_state (pipeline_name, cursor_field, watermark, updated_at)
                        values (:name, :cursor, :watermark, now())
                        on conflict (pipeline_name) do update
                        set cursor_field = excluded.cursor_field,
                            watermark = excluded.watermark,
                            updated_at = excluded.updated_at
                        """)
                .param("name", pipelineName)
                .param("cursor", cursorField)
                .param("watermark", watermark)
                .update();
    }
}
