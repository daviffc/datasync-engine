package io.github.daviffc.datasync.destination;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ColumnNamesTest {

    @Test
    void normalizesFieldNamesIntoSafeColumnNames() {
        assertThat(ColumnNames.normalize("First Name")).isEqualTo("first_name");
        assertThat(ColumnNames.normalize("createdAt")).isEqualTo("createdat");
        assertThat(ColumnNames.normalize("e-mail")).isEqualTo("e_mail");
        assertThat(ColumnNames.normalize("2fa_enabled")).isEqualTo("_2fa_enabled");
        assertThat(ColumnNames.normalize("x\"; drop table t; --")).isEqualTo("x___drop_table_t____");
        assertThat(ColumnNames.normalize("a".repeat(80))).hasSize(63);
    }
}
