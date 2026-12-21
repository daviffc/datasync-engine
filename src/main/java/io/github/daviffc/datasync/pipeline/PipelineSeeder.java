package io.github.daviffc.datasync.pipeline;

import io.github.daviffc.datasync.pipeline.definition.PipelineDefinitionParser.Format;
import io.github.daviffc.datasync.run.RunAlreadyActiveException;
import io.github.daviffc.datasync.run.RunService;
import io.github.daviffc.datasync.run.RunTrigger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.stream.Stream;

/**
 * Creates the pipelines found in {@code datasync.pipelines.seed-dir} ({@code *.yml}, {@code *.yaml},
 * {@code *.json}) at startup. Existing pipelines are left untouched, so restarts are harmless.
 * An invalid file stops the startup: a broken example should be loud, not silently skipped.
 * With {@code datasync.pipelines.run-on-seed=true}, every seeded pipeline also gets a first run.
 */
@Component
@Order(10)
public class PipelineSeeder implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(PipelineSeeder.class);

    private final PipelineService pipelines;
    private final RunService runs;
    private final String seedDir;
    private final boolean runOnSeed;

    public PipelineSeeder(PipelineService pipelines, RunService runs,
                          @Value("${datasync.pipelines.seed-dir:}") String seedDir,
                          @Value("${datasync.pipelines.run-on-seed:false}") boolean runOnSeed) {
        this.pipelines = pipelines;
        this.runs = runs;
        this.seedDir = seedDir;
        this.runOnSeed = runOnSeed;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (seedDir == null || seedDir.isBlank()) {
            return;
        }
        Path dir = Path.of(seedDir);
        if (!Files.isDirectory(dir)) {
            log.warn("Pipeline seed directory {} does not exist; nothing to seed", dir);
            return;
        }
        for (Path file : definitionFiles(dir)) {
            seed(file);
        }
    }

    private void seed(Path file) {
        String name = file.getFileName().toString().toLowerCase(Locale.ROOT);
        Format format = name.endsWith(".json") ? Format.JSON : Format.YAML;
        Pipeline pipeline;
        try {
            pipeline = pipelines.create(Files.readString(file), format);
            log.info("Seeded pipeline '{}' from {}", pipeline.name(), file);
        } catch (PipelineAlreadyExistsException e) {
            log.info("Pipeline from {} already exists; keeping the stored version", file);
            return;
        } catch (IOException e) {
            throw new UncheckedIOException("Could not read pipeline seed " + file, e);
        }
        if (runOnSeed) {
            try {
                runs.trigger(pipeline.name(), RunTrigger.MANUAL);
            } catch (RunAlreadyActiveException e) {
                log.info("Pipeline '{}' is already running", pipeline.name());
            }
        }
    }

    private static List<Path> definitionFiles(Path dir) {
        try (Stream<Path> files = Files.list(dir)) {
            return files.filter(Files::isRegularFile)
                    .filter(path -> {
                        String name = path.getFileName().toString().toLowerCase(Locale.ROOT);
                        return name.endsWith(".yml") || name.endsWith(".yaml") || name.endsWith(".json");
                    })
                    .sorted()
                    .toList();
        } catch (IOException e) {
            throw new UncheckedIOException("Could not list pipeline seeds in " + dir, e);
        }
    }
}
