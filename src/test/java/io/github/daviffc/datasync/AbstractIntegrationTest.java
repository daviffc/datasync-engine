package io.github.daviffc.datasync;

import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.List;

/**
 * Boots the whole application against a throwaway PostgreSQL container. All subclasses share the
 * same Spring context (and therefore the same container); every test starts with empty tables.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(TestcontainersConfiguration.class)
public abstract class AbstractIntegrationTest {

    @Autowired
    protected JdbcTemplate jdbcTemplate;

    @Autowired
    protected TestRestTemplate restTemplate;

    @BeforeEach
    void cleanDatabase() {
        List<String> tables = jdbcTemplate.queryForList("""
                select schemaname || '.' || tablename
                from pg_tables
                where schemaname not in ('pg_catalog', 'information_schema')
                  and tablename <> 'flyway_schema_history'
                """, String.class);
        if (!tables.isEmpty()) {
            jdbcTemplate.execute("truncate table " + String.join(", ", tables) + " restart identity cascade");
        }
    }
}
