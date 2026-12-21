package io.github.daviffc.datasync.pipeline.definition;

import com.fasterxml.jackson.annotation.JsonIgnore;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotNull;

/**
 * @param mode        full or incremental
 * @param cursorField source field that only grows when a record changes (for example {@code updated_at});
 *                    required for incremental mode
 */
public record SyncSpec(@NotNull SyncMode mode, String cursorField) {

    @JsonIgnore
    @AssertTrue(message = "cursorField is required when mode is INCREMENTAL")
    public boolean isCursorFieldPresentForIncremental() {
        return mode != SyncMode.INCREMENTAL || (cursorField != null && !cursorField.isBlank());
    }
}
