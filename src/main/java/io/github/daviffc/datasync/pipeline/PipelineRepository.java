package io.github.daviffc.datasync.pipeline;

import io.github.daviffc.datasync.pipeline.definition.PipelineDefinition;
import io.github.daviffc.datasync.pipeline.definition.PipelineDefinitionParser;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;

/**
 * Stores pipelines in {@code datasync.pipelines}; the definition is kept as JSONB.
 */
@Repository
public class PipelineRepository {

    private final JdbcClient jdbc;
    private final PipelineDefinitionParser parser;

    public PipelineRepository(JdbcClient jdbc, PipelineDefinitionParser parser) {
        this.jdbc = jdbc;
        this.parser = parser;
    }

    /**
     * @throws org.springframework.dao.DuplicateKeyException if a pipeline with the same name exists
     */
    public Pipeline insert(PipelineDefinition definition) {
        return jdbc.sql("""
                        insert into datasync.pipelines (name, definition)
                        values (:name, cast(:definition as jsonb))
                        returning id, name, definition, created_at, updated_at
                        """)
                .param("name", definition.name())
                .param("definition", parser.toJson(definition))
                .query(this::mapRow)
                .single();
    }

    public Optional<Pipeline> findByName(String name) {
        return jdbc.sql("""
                        select id, name, definition, created_at, updated_at
                        from datasync.pipelines
                        where name = :name
                        """)
                .param("name", name)
                .query(this::mapRow)
                .optional();
    }

    public List<Pipeline> findAll() {
        return jdbc.sql("""
                        select id, name, definition, created_at, updated_at
                        from datasync.pipelines
                        order by name
                        """)
                .query(this::mapRow)
                .list();
    }

    private Pipeline mapRow(ResultSet rs, int rowNum) throws SQLException {
        return new Pipeline(
                rs.getLong("id"),
                rs.getString("name"),
                parser.fromStoredJson(rs.getString("definition")),
                rs.getObject("created_at", OffsetDateTime.class).toInstant(),
                rs.getObject("updated_at", OffsetDateTime.class).toInstant());
    }
}
