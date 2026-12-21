package io.github.daviffc.datasync.source;

import io.github.daviffc.datasync.pipeline.definition.PaginationSpec;
import io.github.daviffc.datasync.pipeline.definition.RestSourceSpec;
import io.github.daviffc.datasync.source.rest.RestSource;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class SourceFactoryTest {

    @Test
    void createsRestSourceForRestSpec() {
        SourceFactory factory = new SourceFactory(new MockEnvironment());
        RestSourceSpec spec = new RestSourceSpec("https://api.example.com/x", Map.of(), Map.of(), "",
                PaginationSpec.none(), null, null, null, null);

        assertThat(factory.create(spec)).isInstanceOf(RestSource.class);
    }
}
