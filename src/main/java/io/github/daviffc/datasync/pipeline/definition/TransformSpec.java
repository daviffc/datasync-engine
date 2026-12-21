package io.github.daviffc.datasync.pipeline.definition;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import io.github.daviffc.datasync.core.FieldType;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;

import java.util.List;

/**
 * One declarative transformation rule. Rules are applied in the order they are declared.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.PROPERTY, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = TransformSpec.Rename.class, name = "rename"),
        @JsonSubTypes.Type(value = TransformSpec.Drop.class, name = "drop"),
        @JsonSubTypes.Type(value = TransformSpec.Cast.class, name = "cast"),
        @JsonSubTypes.Type(value = TransformSpec.DefaultValue.class, name = "default"),
        @JsonSubTypes.Type(value = TransformSpec.Filter.class, name = "filter"),
        @JsonSubTypes.Type(value = TransformSpec.Derive.class, name = "derive")
})
public sealed interface TransformSpec {

    /** Renames {@code from} to {@code to}. */
    record Rename(@NotBlank String from, @NotBlank String to) implements TransformSpec {
    }

    /** Removes the listed fields. */
    record Drop(@NotEmpty List<@NotBlank String> fields) implements TransformSpec {

        public Drop {
            fields = fields == null ? List.of() : List.copyOf(fields);
        }
    }

    /** Converts {@code field} to the given type; records whose value cannot be converted are rejected. */
    record Cast(@NotBlank String field, @NotNull FieldType to) implements TransformSpec {
    }

    /** Sets {@code field} to {@code value} when it is missing or null. */
    record DefaultValue(@NotBlank String field, @NotNull Object value) implements TransformSpec {
    }

    /** Keeps only the records for which {@code field op value} holds. */
    record Filter(@NotBlank String field, @NotNull FilterOperator op, Object value) implements TransformSpec {

        @JsonIgnore
        @AssertTrue(message = "value is required for this operator")
        public boolean isValuePresentWhenRequired() {
            return op == null || !op.requiresValue() || value != null;
        }
    }

    /**
     * Sets {@code field} from a template such as {@code "${first_name} ${last_name}"}.
     * Missing or null placeholders render as an empty string.
     */
    record Derive(@NotBlank String field, @NotBlank String template) implements TransformSpec {
    }
}
