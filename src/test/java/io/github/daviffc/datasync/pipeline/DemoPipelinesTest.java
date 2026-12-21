package io.github.daviffc.datasync.pipeline;

import io.github.daviffc.datasync.pipeline.definition.PipelineDefinition;
import io.github.daviffc.datasync.pipeline.definition.PipelineDefinitionParser;
import jakarta.validation.Validation;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The demo pipelines are seeded by docker-compose; a broken example should fail the build, not the demo.
 */
class DemoPipelinesTest {

    @Test
    void everyDemoPipelineIsValid() throws IOException {
        List<Path> files;
        try (Stream<Path> stream = Files.list(Path.of("demo", "pipelines"))) {
            files = stream.filter(path -> path.toString().endsWith(".yml")).sorted().toList();
        }
        try (ValidatorFactory factory = Validation.buildDefaultValidatorFactory()) {
            PipelineDefinitionParser parser = new PipelineDefinitionParser(factory.getValidator());

            List<String> names = files.stream()
                    .map(file -> parse(parser, file))
                    .map(PipelineDefinition::name)
                    .toList();

            assertThat(names).containsExactly("customers-api", "orders-csv", "shop-products");
        }
    }

    private static PipelineDefinition parse(PipelineDefinitionParser parser, Path file) {
        try {
            return parser.parse(Files.readString(file), PipelineDefinitionParser.Format.YAML);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
