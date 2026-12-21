package io.github.daviffc.datasync.destination;

import io.github.daviffc.datasync.AbstractIntegrationTest;
import io.github.daviffc.datasync.core.RejectedRecord;
import io.github.daviffc.datasync.pipeline.definition.PostgresDestinationSpec;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PostgresDestinationIntegrationTest extends AbstractIntegrationTest {

    private static final PostgresDestinationSpec CUSTOMERS = new PostgresDestinationSpec("analytics", "customers", List.of("id"), 500);

    @Autowired
    private PostgresDestination destination;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @BeforeEach
    void dropDestinationSchema() {
        jdbcTemplate.execute("drop schema if exists analytics cascade");
    }

    @Test
    void createsTheTableWithInferredTypesPrimaryKeyAndSyncedAt() {
        LoadResult result = load(CUSTOMERS, List.of(customer(1L, "Ana (fictitious)", "199.90",
                OffsetDateTime.of(2026, 3, 1, 10, 0, 0, 0, ZoneOffset.UTC))));

        assertThat(result.loaded()).isEqualTo(1);
        Map<String, String> types = columnTypes("customers");
        assertThat(types).containsEntry("id", "bigint")
                .containsEntry("name", "text")
                .containsEntry("balance", "numeric")
                .containsEntry("active", "boolean")
                .containsEntry("birth_date", "date")
                .containsEntry("updated_at", "timestamp with time zone")
                .containsEntry("address", "jsonb")
                .containsEntry("_synced_at", "timestamp with time zone");
        assertThat(primaryKey("customers")).containsExactly("id");
        assertThat(jdbcTemplate.queryForObject("select address ->> 'city' from analytics.customers", String.class))
                .isEqualTo("Joinville");
    }

    @Test
    void upsertsByPrimaryKey() {
        load(CUSTOMERS, List.of(customer(1L, "Ana", "10.00", null), customer(2L, "Bruno", "20.00", null)));

        LoadResult second = load(CUSTOMERS, List.of(customer(2L, "Bruno Updated", "25.00", null), customer(3L, "Carla", "30.00", null)));

        assertThat(second.loaded()).isEqualTo(2);
        assertThat(jdbcTemplate.queryForObject("select count(*) from analytics.customers", Integer.class)).isEqualTo(3);
        assertThat(jdbcTemplate.queryForObject("select name from analytics.customers where id = 2", String.class))
                .isEqualTo("Bruno Updated");
    }

    @Test
    void keepsTheLastVersionWhenABatchRepeatsAKey() {
        LoadResult result = load(CUSTOMERS, List.of(customer(1L, "first", "1", null), customer(1L, "last", "2", null)));

        assertThat(result.loaded()).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject("select name from analytics.customers where id = 1", String.class)).isEqualTo("last");
    }

    @Test
    void addsColumnsForNewFields() {
        load(CUSTOMERS, List.of(customer(1L, "Ana", "10.00", null)));
        Map<String, Object> withPhone = customer(2L, "Bruno", "20.00", null);
        withPhone.put("phone", "+55 47 0000-0000 (fictitious)");
        withPhone.put("loyalty_points", 120L);

        load(CUSTOMERS, List.of(withPhone));

        assertThat(columnTypes("customers")).containsEntry("phone", "text").containsEntry("loyalty_points", "bigint");
        assertThat(jdbcTemplate.queryForObject("select phone from analytics.customers where id = 1", String.class)).isNull();
        assertThat(jdbcTemplate.queryForObject("select loyalty_points from analytics.customers where id = 2", Long.class)).isEqualTo(120L);
    }

    @Test
    void normalizesFieldNamesToColumnNames() {
        Map<String, Object> record = new LinkedHashMap<>();
        record.put("ID", 1L);
        record.put("First Name", "Ana");

        load(new PostgresDestinationSpec("analytics", "people", List.of("id"), 500), List.of(record));

        assertThat(columnTypes("people")).containsKeys("id", "first_name");
    }

    @Test
    void rejectsRowsWithoutPrimaryKeyOrWithValuesThatDoNotFitTheColumn() {
        load(CUSTOMERS, List.of(customer(1L, "Ana", "10.00", null)));
        Map<String, Object> noKey = customer(null, "No key", "1.00", null);
        Map<String, Object> badBalance = customer(3L, "Bad", "1.00", null);
        badBalance.put("balance", "a lot");

        LoadResult result = load(CUSTOMERS, List.of(noKey, badBalance, customer(4L, "Good", "4.00", null)));

        assertThat(result.loaded()).isEqualTo(1);
        assertThat(result.rejected()).extracting(RejectedRecord::reason).containsExactly(
                "primary key column 'id' is null or missing",
                "column 'balance': cannot convert 'a lot' to DECIMAL");
        assertThat(result.rejected()).allSatisfy(r -> assertThat(r.stage()).isEqualTo(RejectedRecord.Stage.LOAD));
        assertThat(result.rejected().get(1).payload()).containsEntry("name", "Bad");
    }

    @Test
    void isolatesRowsTheDatabaseRefusesAndLoadsTheRest() {
        jdbcTemplate.execute("create schema analytics");
        jdbcTemplate.execute("""
                create table analytics.payments (
                    id bigint primary key,
                    amount numeric check (amount >= 0),
                    _synced_at timestamptz not null default now()
                )
                """);
        PostgresDestinationSpec payments = new PostgresDestinationSpec("analytics", "payments", List.of("id"), 500);

        LoadResult result = load(payments, List.of(
                Map.of("id", 1L, "amount", new BigDecimal("10")),
                Map.of("id", 2L, "amount", new BigDecimal("-5")),
                Map.of("id", 3L, "amount", new BigDecimal("30"))));

        assertThat(result.loaded()).isEqualTo(2);
        assertThat(result.rejected()).singleElement().satisfies(r -> {
            assertThat(r.reason()).contains("check constraint");
            assertThat(r.payload()).containsEntry("id", 2L);
        });
        assertThat(jdbcTemplate.queryForList("select id from analytics.payments order by id", Long.class)).containsExactly(1L, 3L);
    }

    @Test
    void structuralErrorsFailTheLoadInsteadOfRejectingEveryRow() {
        jdbcTemplate.execute("create schema analytics");
        jdbcTemplate.execute("create table analytics.no_key (id bigint, name text, _synced_at timestamptz default now())");
        PostgresDestinationSpec noKey = new PostgresDestinationSpec("analytics", "no_key", List.of("id"), 500);

        assertThatThrownBy(() -> load(noKey, List.of(Map.of("id", 1L, "name", "x"))))
                .isInstanceOf(DestinationException.class)
                .hasMessageContaining("no unique or exclusion constraint");
    }

    @Test
    void writesInChunksOfBatchSize() {
        PostgresDestinationSpec small = new PostgresDestinationSpec("analytics", "customers", List.of("id"), 2);

        LoadResult result = load(small, List.of(customer(1L, "a", "1", null), customer(2L, "b", "2", null),
                customer(3L, "c", "3", null), customer(4L, "d", "4", null), customer(5L, "e", "5", null)));

        assertThat(result.loaded()).isEqualTo(5);
        assertThat(jdbcTemplate.queryForObject("select count(*) from analytics.customers", Integer.class)).isEqualTo(5);
    }

    @Test
    void concurrentPipelinesCanCreateTablesInTheSameNewSchema() throws Exception {
        int pipelines = 4;
        for (int round = 0; round < 5; round++) {
            jdbcTemplate.execute("drop schema if exists analytics cascade");
            CountDownLatch start = new CountDownLatch(1);
            ExecutorService executor = Executors.newFixedThreadPool(pipelines);
            try {
                List<Future<LoadResult>> results = new ArrayList<>();
                for (int i = 0; i < pipelines; i++) {
                    PostgresDestinationSpec spec = new PostgresDestinationSpec("analytics", "table_" + i, List.of("id"), 500);
                    results.add(executor.submit(() -> {
                        start.await();
                        return load(spec, List.of(customer(1L, "a", "1", null)));
                    }));
                }
                start.countDown();
                for (Future<LoadResult> result : results) {
                    assertThat(result.get(30, TimeUnit.SECONDS).loaded()).isEqualTo(1);
                }
            } finally {
                executor.shutdownNow();
            }
        }
    }

    @Test
    void concurrentBatchesCanAddTheSameNewColumn() throws Exception {
        load(CUSTOMERS, List.of(customer(1L, "a", "1", null)));
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            List<Future<LoadResult>> results = new ArrayList<>();
            for (long id = 2; id <= 5; id++) {
                Map<String, Object> record = customer(id, "b", "1", null);
                record.put("loyalty_tier", "gold");
                results.add(executor.submit(() -> {
                    start.await();
                    return load(CUSTOMERS, List.of(record));
                }));
            }
            start.countDown();
            for (Future<LoadResult> result : results) {
                assertThat(result.get(30, TimeUnit.SECONDS).loaded()).isEqualTo(1);
            }
        } finally {
            executor.shutdownNow();
        }
        assertThat(columnTypes("customers")).containsEntry("loyalty_tier", "text");
    }

    @Test
    void requiresATransaction() {
        assertThatThrownBy(() -> destination.load(CUSTOMERS, List.of(customer(1L, "a", "1", null))))
                .isInstanceOf(IllegalStateException.class);
    }

    private LoadResult load(PostgresDestinationSpec spec, List<Map<String, Object>> records) {
        return transactionTemplate.execute(status -> destination.load(spec, records));
    }

    private Map<String, String> columnTypes(String table) {
        Map<String, String> types = new LinkedHashMap<>();
        jdbcTemplate.query("""
                        select column_name, data_type from information_schema.columns
                        where table_schema = 'analytics' and table_name = ? order by ordinal_position
                        """,
                rs -> {
                    types.put(rs.getString(1), rs.getString(2));
                },
                table);
        return types;
    }

    private List<String> primaryKey(String table) {
        return jdbcTemplate.queryForList("""
                select a.attname
                from pg_index i
                join pg_attribute a on a.attrelid = i.indrelid and a.attnum = any(i.indkey)
                where i.indrelid = ('analytics.' || ?)::regclass and i.indisprimary
                """, String.class, table);
    }

    private static Map<String, Object> customer(Long id, String name, String balance, OffsetDateTime updatedAt) {
        Map<String, Object> record = new LinkedHashMap<>();
        record.put("id", id);
        record.put("name", name);
        record.put("balance", new BigDecimal(balance));
        record.put("active", true);
        record.put("birth_date", LocalDate.of(1990, 5, 17));
        record.put("updated_at", updatedAt == null ? OffsetDateTime.of(2026, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC) : updatedAt);
        record.put("address", Map.of("city", "Joinville"));
        return record;
    }
}
