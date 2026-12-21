package io.github.daviffc.datasync.sync;

import io.github.daviffc.datasync.pipeline.definition.PostgresSourceSpec;
import io.github.daviffc.datasync.pipeline.definition.SourceSpec;
import io.github.daviffc.datasync.source.ReadRequest;
import io.github.daviffc.datasync.source.Source;
import io.github.daviffc.datasync.source.SourceBatch;
import io.github.daviffc.datasync.source.SourceException;
import io.github.daviffc.datasync.source.SourceFactory;
import io.github.daviffc.datasync.source.postgres.PostgresSource;
import org.springframework.core.env.Environment;

import java.util.function.Consumer;

/**
 * Source factory for tests: resolves the source database password directly and can make the
 * source crash right before it delivers the N-th batch, as if the process died or the network
 * dropped in the middle of a run.
 */
class FaultInjectingSourceFactory extends SourceFactory {

    private final String sourcePassword;
    private int failBeforeBatch = -1;

    FaultInjectingSourceFactory(Environment environment, String sourcePassword) {
        super(environment);
        this.sourcePassword = sourcePassword;
    }

    void failBeforeBatch(int batchNumber) {
        this.failBeforeBatch = batchNumber;
    }

    void healthy() {
        this.failBeforeBatch = -1;
    }

    @Override
    public Source create(SourceSpec spec) {
        Source real = spec instanceof PostgresSourceSpec postgres
                ? new PostgresSource(postgres, ref -> sourcePassword)
                : super.create(spec);
        int failAt = failBeforeBatch;
        if (failAt < 0) {
            return real;
        }
        return new Source() {
            @Override
            public void read(ReadRequest request, Consumer<SourceBatch> consumer) {
                int[] delivered = {0};
                real.read(request, batch -> {
                    if (delivered[0] + 1 == failAt) {
                        throw new SourceException("simulated failure before batch " + failAt);
                    }
                    delivered[0]++;
                    consumer.accept(batch);
                });
            }

            @Override
            public boolean orderedByCursor() {
                return real.orderedByCursor();
            }
        };
    }
}
