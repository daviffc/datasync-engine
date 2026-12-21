package io.github.daviffc.datasync.pipeline.definition;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Declarative description of a pipeline, as written by users in YAML or JSON.
 */
public record PipelineDefinition(
        @NotBlank
        @Pattern(regexp = PipelineDefinition.NAME_PATTERN,
                message = "must start with a lowercase letter and contain only lowercase letters, digits, '-' or '_' (2-63 chars)")
        String name,
        @Size(max = 500) String description,
        @NotNull @Valid SourceSpec source,
        List<@NotNull @Valid TransformSpec> transforms,
        @NotNull @Valid DestinationSpec destination,
        @NotNull @Valid SyncSpec sync,
        @Valid ScheduleSpec schedule) {

    public static final String NAME_PATTERN = "^[a-z][a-z0-9_-]{1,62}$";

    public PipelineDefinition {
        transforms = transforms == null ? List.of() : Collections.unmodifiableList(new ArrayList<>(transforms));
    }
}
