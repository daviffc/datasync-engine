package io.github.daviffc.datasync.transform;

import io.github.daviffc.datasync.core.RejectedRecord;
import io.github.daviffc.datasync.pipeline.definition.TransformSpec;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Applies a pipeline's rules, in declaration order, to each record of a batch.
 * <p>
 * Every record ends up in exactly one bucket: transformed, filtered out, or rejected. A rejected
 * record keeps its original (pre-transform) content so it can be inspected and replayed.
 */
public final class RecordTransformer {

    private final List<TransformSpec> specs;
    private final List<Transform> transforms;

    private RecordTransformer(List<TransformSpec> specs) {
        this.specs = List.copyOf(specs);
        this.transforms = specs.stream().map(Transforms::compile).toList();
    }

    public static RecordTransformer of(List<TransformSpec> specs) {
        return new RecordTransformer(specs);
    }

    public Result apply(List<Map<String, Object>> records) {
        List<Map<String, Object>> transformed = new ArrayList<>(records.size());
        List<RejectedRecord> rejected = new ArrayList<>();
        int filtered = 0;
        for (Map<String, Object> original : records) {
            Map<String, Object> current = new LinkedHashMap<>(original);
            int index = 0;
            try {
                for (; index < transforms.size() && current != null; index++) {
                    current = transforms.get(index).apply(current);
                }
            } catch (TransformException e) {
                rejected.add(new RejectedRecord(RejectedRecord.Stage.TRANSFORM,
                        "transform #" + (index + 1) + " (" + name(specs.get(index)) + "): " + e.getMessage(),
                        original));
                continue;
            }
            if (current == null) {
                filtered++;
            } else {
                transformed.add(current);
            }
        }
        return new Result(transformed, rejected, filtered);
    }

    private static String name(TransformSpec spec) {
        return switch (spec) {
            case TransformSpec.Rename r -> "rename";
            case TransformSpec.Drop d -> "drop";
            case TransformSpec.Cast c -> "cast";
            case TransformSpec.DefaultValue v -> "default";
            case TransformSpec.Filter f -> "filter";
            case TransformSpec.Derive d -> "derive";
        };
    }

    /**
     * @param filtered number of records removed by filter rules
     */
    public record Result(List<Map<String, Object>> records, List<RejectedRecord> rejected, int filtered) {
    }
}
