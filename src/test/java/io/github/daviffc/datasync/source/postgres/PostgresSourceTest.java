package io.github.daviffc.datasync.source.postgres;

import io.github.daviffc.datasync.pipeline.definition.PostgresSourceSpec;
import io.github.daviffc.datasync.source.ReadRequest;
import io.github.daviffc.datasync.source.SourceBatch;
import io.github.daviffc.datasync.source.SourceException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers
class PostgresSourceTest {

    @Container
    static PostgreSQLContainer<?> sourceDb = new PostgreSQLContainer<>("postgres:16-alpine");

    @BeforeAll
    static void createFictitiousShop() throws SQLException {
        try (Connection connection = DriverManager.getConnection(sourceDb.getJdbcUrl(), sourceDb.getUsername(), sourceDb.getPassword());
             Statement statement = connection.createStatement()) {
            statement.execute("create schema shop");
            statement.execute("""
                    create table shop.orders (
                        id          integer primary key,
                        customer    text not null,
                        total       numeric(10, 2),
                        paid        boolean,
                        order_date  date,
                        details     jsonb,
                        external_id uuid,
                        updated_at  timestamptz not null
                    )
                    """);
            statement.execute("""
                    insert into shop.orders values
                      (3, 'Fictitious C', 30.00, true,  '2026-03-03', '{"items": 3}', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a13', '2026-03-03T10:00:00Z'),
                      (1, 'Fictitious A', 10.50, true,  '2026-03-01', '{"items": 1}', null, '2026-03-01T10:00:00Z'),
                      (2, 'Fictitious B', 20.00, false, '2026-03-02', null, null, '2026-03-02T10:00:00Z'),
                      (5, 'Fictitious E', 50.00, true,  '2026-03-05', null, null, '2026-03-05T10:00:00Z'),
                      (4, 'Fictitious D', 40.00, true,  '2026-03-04', null, null, '2026-03-03T10:00:00Z'),
                      (6, 'Fictitious F', 60.00, true,  '2026-03-06', null, null, '2026-03-06T10:00:00Z'),
                      (7, 'Fictitious G', 70.00, true,  '2026-03-07', null, null, '2026-03-07T10:00:00Z')
                    """);
        }
    }

    @Test
    void readsTheWholeTableInBatchesWithJavaTypes() {
        List<SourceBatch> batches = read(spec("orders", 3), ReadRequest.full());

        assertThat(batches).extracting(b -> b.records().size()).containsExactly(3, 3, 1);
        Map<String, Object> order = batches.stream().flatMap(b -> b.records().stream())
                .filter(r -> r.get("id").equals(3L)).findFirst().orElseThrow();
        assertThat((BigDecimal) order.get("total")).isEqualByComparingTo("30.00");
        assertThat(order.get("paid")).isEqualTo(true);
        assertThat(order.get("order_date")).isEqualTo(LocalDate.of(2026, 3, 3));
        assertThat(order.get("details")).isEqualTo(Map.of("items", 3L));
        assertThat(order.get("external_id")).isEqualTo("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a13");
        assertThat(((OffsetDateTime) order.get("updated_at")).toInstant()).hasToString("2026-03-03T10:00:00Z");
    }

    @Test
    void incrementalReadIsOrderedByTheCursor() {
        List<Object> ids = ids(read(spec("orders", 100), new ReadRequest("updated_at", null)));

        assertThat(ids.subList(0, 2)).containsExactly(1L, 2L);
        assertThat(ids.subList(2, 4)).containsExactlyInAnyOrder(3L, 4L);
        assertThat(ids.subList(4, 7)).containsExactly(5L, 6L, 7L);
    }

    @Test
    void incrementalReadStartsAtTheWatermarkInclusive() {
        List<SourceBatch> batches = read(spec("orders", 2), new ReadRequest("updated_at", "2026-03-03T10:00Z"));

        assertThat(ids(batches)).containsExactlyInAnyOrder(3L, 4L, 5L, 6L, 7L);
        assertThat(ids(batches).subList(2, 5)).containsExactly(5L, 6L, 7L);
    }

    @Test
    void watermarkIsCastToTheCursorColumnType() {
        List<SourceBatch> batches = read(spec("orders", 100), new ReadRequest("id", "6"));

        assertThat(ids(batches)).containsExactly(6L, 7L);
    }

    @Test
    void sourceReportsOrderedBatches() {
        assertThat(new PostgresSource(spec("orders", 10), name -> sourceDb.getPassword()).orderedByCursor()).isTrue();
    }

    @Test
    void failsWhenTheCursorColumnDoesNotExist() {
        assertThatThrownBy(() -> read(spec("orders", 10), new ReadRequest("modified_on", "2026-01-01")))
                .isInstanceOf(SourceException.class)
                .hasMessageContaining("'modified_on' does not exist");
    }

    @Test
    void failsWhenThePasswordReferenceIsNotSet() {
        PostgresSource source = new PostgresSource(spec("orders", 10), name -> null);

        assertThatThrownBy(() -> source.read(ReadRequest.full(), batch -> { }))
                .isInstanceOf(SourceException.class)
                .hasMessageContaining("SHOP_DB_PASSWORD");
    }

    @Test
    void failsWhenTheTableDoesNotExist() {
        assertThatThrownBy(() -> read(spec("refunds", 10), ReadRequest.full()))
                .isInstanceOf(SourceException.class)
                .hasMessageContaining("\"shop\".\"refunds\"");
    }

    private static PostgresSourceSpec spec(String table, int batchSize) {
        return new PostgresSourceSpec(sourceDb.getJdbcUrl(), sourceDb.getUsername(), "SHOP_DB_PASSWORD", "shop", table, batchSize);
    }

    private static List<SourceBatch> read(PostgresSourceSpec spec, ReadRequest request) {
        List<SourceBatch> batches = new ArrayList<>();
        new PostgresSource(spec, name -> name.equals("SHOP_DB_PASSWORD") ? sourceDb.getPassword() : null)
                .read(request, batches::add);
        return batches;
    }

    private static List<Object> ids(List<SourceBatch> batches) {
        return batches.stream().flatMap(b -> b.records().stream()).map(r -> r.get("id")).toList();
    }
}
