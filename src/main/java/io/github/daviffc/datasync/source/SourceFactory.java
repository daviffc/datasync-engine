package io.github.daviffc.datasync.source;

import io.github.daviffc.datasync.pipeline.definition.CsvSourceSpec;
import io.github.daviffc.datasync.pipeline.definition.PostgresSourceSpec;
import io.github.daviffc.datasync.pipeline.definition.RestSourceSpec;
import io.github.daviffc.datasync.pipeline.definition.SourceSpec;
import io.github.daviffc.datasync.source.csv.CsvSource;
import io.github.daviffc.datasync.source.postgres.PostgresSource;
import io.github.daviffc.datasync.source.rest.RestSource;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

import java.time.Clock;

/**
 * Builds the connector that matches a source specification.
 */
@Component
public class SourceFactory {

    private final Environment environment;

    public SourceFactory(Environment environment) {
        this.environment = environment;
    }

    public Source create(SourceSpec spec) {
        return switch (spec) {
            case RestSourceSpec rest ->
                    new RestSource(rest, Sleeper.SYSTEM, Clock.systemUTC(), environment::resolveRequiredPlaceholders);
            case CsvSourceSpec csv -> new CsvSource(csv);
            case PostgresSourceSpec postgres -> new PostgresSource(postgres, environment::getProperty);
        };
    }
}
