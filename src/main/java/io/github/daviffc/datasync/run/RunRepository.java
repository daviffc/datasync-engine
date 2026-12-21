package io.github.daviffc.datasync.run;

import io.github.daviffc.datasync.sync.SyncResult;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;

@Repository
public class RunRepository {

    private static final String COLUMNS = """
            id, pipeline_name, trigger_type, status, started_at, finished_at, duration_ms,
            rows_read, rows_loaded, rows_rejected, rows_filtered, rows_skipped, watermark, error
            """;

    private final JdbcClient jdbc;

    public RunRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Inserts a RUNNING run. The partial unique index on {@code (pipeline_name) where status = 'RUNNING'}
     * makes this the single point where concurrent starts are decided.
     *
     * @throws RunAlreadyActiveException if the pipeline already has a running run
     */
    public Run start(String pipelineName, RunTrigger trigger) {
        try {
            return jdbc.sql("insert into datasync.runs (pipeline_name, trigger_type, status) values (:name, :trigger, 'RUNNING') returning "
                            + COLUMNS)
                    .param("name", pipelineName)
                    .param("trigger", trigger.name())
                    .query(this::mapRow)
                    .single();
        } catch (DuplicateKeyException e) {
            throw new RunAlreadyActiveException(pipelineName);
        }
    }

    public void succeed(long id, SyncResult result) {
        jdbc.sql("""
                        update datasync.runs
                        set status = 'SUCCEEDED', finished_at = now(),
                            duration_ms = (extract(epoch from (now() - started_at)) * 1000)::bigint,
                            rows_read = :read, rows_loaded = :loaded, rows_rejected = :rejected,
                            rows_filtered = :filtered, rows_skipped = :skipped, watermark = :watermark
                        where id = :id
                        """)
                .param("read", result.rowsRead())
                .param("loaded", result.rowsLoaded())
                .param("rejected", result.rowsRejected())
                .param("filtered", result.rowsFiltered())
                .param("skipped", result.rowsSkipped())
                .param("watermark", result.watermark())
                .param("id", id)
                .update();
    }

    public void fail(long id, String error) {
        jdbc.sql("""
                        update datasync.runs
                        set status = 'FAILED', finished_at = now(),
                            duration_ms = (extract(epoch from (now() - started_at)) * 1000)::bigint,
                            error = :error
                        where id = :id
                        """)
                .param("error", error)
                .param("id", id)
                .update();
    }

    /** Marks runs left RUNNING by a previous process as FAILED. */
    public int failInterrupted() {
        return jdbc.sql("""
                        update datasync.runs
                        set status = 'FAILED', finished_at = now(),
                            duration_ms = (extract(epoch from (now() - started_at)) * 1000)::bigint,
                            error = 'Interrupted: the engine stopped before the run finished'
                        where status = 'RUNNING'
                        """)
                .update();
    }

    public Optional<Run> findById(long id) {
        return jdbc.sql("select " + COLUMNS + " from datasync.runs where id = :id")
                .param("id", id)
                .query(this::mapRow)
                .optional();
    }

    public List<Run> findByPipeline(String pipelineName, int limit) {
        return jdbc.sql("select " + COLUMNS + " from datasync.runs where pipeline_name = :name order by id desc limit :limit")
                .param("name", pipelineName)
                .param("limit", limit)
                .query(this::mapRow)
                .list();
    }

    private Run mapRow(ResultSet rs, int rowNum) throws SQLException {
        OffsetDateTime finishedAt = rs.getObject("finished_at", OffsetDateTime.class);
        return new Run(
                rs.getLong("id"),
                rs.getString("pipeline_name"),
                RunTrigger.valueOf(rs.getString("trigger_type")),
                RunStatus.valueOf(rs.getString("status")),
                rs.getObject("started_at", OffsetDateTime.class).toInstant(),
                finishedAt == null ? null : finishedAt.toInstant(),
                rs.getObject("duration_ms", Long.class),
                rs.getLong("rows_read"),
                rs.getLong("rows_loaded"),
                rs.getLong("rows_rejected"),
                rs.getLong("rows_filtered"),
                rs.getLong("rows_skipped"),
                rs.getString("watermark"),
                rs.getString("error"));
    }
}
