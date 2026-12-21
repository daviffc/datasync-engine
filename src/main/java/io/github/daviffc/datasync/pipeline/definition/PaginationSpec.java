package io.github.daviffc.datasync.pipeline.definition;

import com.fasterxml.jackson.annotation.JsonIgnore;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

/**
 * Pagination settings of a REST source. Only the parameters of the selected {@code type} are used.
 */
public record PaginationSpec(
        @NotNull PaginationType type,
        @Positive @Max(10_000) Integer pageSize,
        @NotBlank String pageParam,
        @NotBlank String sizeParam,
        @Min(0) Integer startPage,
        @NotBlank String offsetParam,
        @NotBlank String limitParam,
        @NotBlank String cursorParam,
        String nextCursorPath) {

    public PaginationSpec {
        type = type == null ? PaginationType.NONE : type;
        pageSize = pageSize == null ? 100 : pageSize;
        pageParam = pageParam == null ? "page" : pageParam;
        sizeParam = sizeParam == null ? "size" : sizeParam;
        startPage = startPage == null ? 1 : startPage;
        offsetParam = offsetParam == null ? "offset" : offsetParam;
        limitParam = limitParam == null ? "limit" : limitParam;
        cursorParam = cursorParam == null ? "cursor" : cursorParam;
    }

    public static PaginationSpec none() {
        return new PaginationSpec(PaginationType.NONE, null, null, null, null, null, null, null, null);
    }

    @JsonIgnore
    @AssertTrue(message = "nextCursorPath (a JSON Pointer such as /next_cursor) is required for cursor pagination")
    public boolean isNextCursorPathPresentForCursorPagination() {
        return type != PaginationType.CURSOR || (nextCursorPath != null && nextCursorPath.startsWith("/"));
    }
}
