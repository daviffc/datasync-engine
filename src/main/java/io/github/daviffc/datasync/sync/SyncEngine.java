package io.github.daviffc.datasync.sync;

import io.github.daviffc.datasync.core.RejectedRecord;
import io.github.daviffc.datasync.core.ValueConversionException;
import io.github.daviffc.datasync.core.Values;
import io.github.daviffc.datasync.deadletter.DeadLetterRepository;
import io.github.daviffc.datasync.destination.LoadResult;
import io.github.daviffc.datasync.destination.PostgresDestination;
import io.github.daviffc.datasync.pipeline.Pipeline;
import io.github.daviffc.datasync.pipeline.definition.PipelineDefinition;
import io.github.daviffc.datasync.pipeline.definition.PostgresDestinationSpec;
import io.github.daviffc.datasync.pipeline.definition.SyncMode;
import io.github.daviffc.datasync.source.ReadRequest;
import io.github.daviffc.datasync.source.Source;
import io.github.daviffc.datasync.source.SourceBatch;
import io.github.daviffc.datasync.source.SourceFactory;
import io.github.daviffc.datasync.transform.RecordTransformer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Runs one synchronization of a pipeline: source, incremental window, transforms, destination.
 * <p>
 * Each batch is committed in its own transaction containing the upserted rows, the batch's dead
 * letters and, for incremental pipelines, the new watermark. Because the watermark and the data
 * share a commit, a crash can never leave a watermark that claims rows that were not loaded.
 * <ul>
 *   <li>Sources ordered by cursor (PostgreSQL) commit the watermark after every batch, so a run that
 *       fails midway resumes from the last committed batch.</li>
 *   <li>Unordered sources (REST, CSV) commit the watermark once, after the last batch; a failed run
 *       re-reads from the previous watermark.</li>
 * </ul>
 * In both cases records at the boundary may be read again; upserts by primary key make that
 * harmless (at-least-once delivery, exactly-once effect on the table).
 */
@Service
public class SyncEngine {

    private static final Logger log = LoggerFactory.getLogger(SyncEngine.class);

    private final SourceFactory sourceFactory;
    private final PostgresDestination destination;
    private final DeadLetterRepository deadLetters;
    private final SyncStateRepository syncState;
    private final TransactionTemplate transactionTemplate;

    public SyncEngine(SourceFactory sourceFactory, PostgresDestination destination, DeadLetterRepository deadLetters,
                      SyncStateRepository syncState, TransactionTemplate transactionTemplate) {
        this.sourceFactory = sourceFactory;
        this.destination = destination;
        this.deadLetters = deadLetters;
        this.syncState = syncState;
        this.transactionTemplate = transactionTemplate;
    }

    /**
     * @param runId run that the dead letters belong to, or {@code null}
     */
    public SyncResult sync(Pipeline pipeline, Long runId) {
        PipelineDefinition definition = pipeline.definition();
        boolean incremental = definition.sync().mode() == SyncMode.INCREMENTAL;
        String cursorField = incremental ? definition.sync().cursorField() : null;
        String startWatermark = incremental ? storedWatermark(pipeline.name(), cursorField) : null;

        Source source = sourceFactory.create(definition.source());
        PostgresDestinationSpec destinationSpec = switch (definition.destination()) {
            case PostgresDestinationSpec postgres -> postgres;
        };
        RunState state = new RunState(pipeline.name(), runId, cursorField, startWatermark, source.orderedByCursor(),
                RecordTransformer.of(definition.transforms()), destinationSpec);

        log.info("Sync of '{}' started ({}, watermark {})", pipeline.name(), definition.sync().mode(), startWatermark);
        source.read(new ReadRequest(cursorField, startWatermark), batch -> processBatch(state, batch));

        if (incremental && !state.commitPerBatch && state.maxCursor != null) {
            String watermark = Values.toText(state.maxCursor);
            transactionTemplate.executeWithoutResult(status -> syncState.save(pipeline.name(), cursorField, watermark));
            state.watermark = watermark;
        }
        SyncResult result = new SyncResult(state.read, state.loaded, state.rejected, state.filtered, state.skipped,
                incremental ? state.watermark : null);
        log.info("Sync of '{}' finished: {}", pipeline.name(), result);
        return result;
    }

    private void processBatch(RunState state, SourceBatch batch) {
        List<RejectedRecord> rejected = new ArrayList<>(batch.rejected());
        List<Map<String, Object>> records = batch.records();
        long skipped = 0;
        Object batchMax = null;

        if (state.cursorField != null) {
            List<Map<String, Object>> inWindow = new ArrayList<>(records.size());
            for (Map<String, Object> record : records) {
                Object cursor = record.get(state.cursorField);
                if (cursor == null) {
                    rejected.add(new RejectedRecord(RejectedRecord.Stage.SOURCE,
                            "cursor field '" + state.cursorField + "' is missing or null", record));
                    continue;
                }
                try {
                    if (state.startWatermark != null && Values.compare(cursor, state.startWatermark) < 0) {
                        skipped++;
                        continue;
                    }
                    batchMax = batchMax == null || Values.compare(cursor, batchMax) > 0 ? cursor : batchMax;
                } catch (ValueConversionException e) {
                    rejected.add(new RejectedRecord(RejectedRecord.Stage.SOURCE,
                            "cursor field '" + state.cursorField + "' cannot be compared with the watermark: " + e.getMessage(),
                            record));
                    continue;
                }
                inWindow.add(record);
            }
            records = inWindow;
        }

        RecordTransformer.Result transformed = state.transformer.apply(records);
        rejected.addAll(transformed.rejected());
        Object newMax = max(state.maxCursor, batchMax);

        LoadResult loadResult = transactionTemplate.execute(status -> {
            LoadResult result = destination.load(state.destination, transformed.records());
            List<RejectedRecord> allRejected = new ArrayList<>(rejected);
            allRejected.addAll(result.rejected());
            deadLetters.saveAll(state.pipelineName, state.runId, allRejected);
            if (state.commitPerBatch && newMax != null) {
                syncState.save(state.pipelineName, state.cursorField, Values.toText(newMax));
            }
            return result;
        });

        state.read += batch.records().size() + batch.rejected().size();
        state.loaded += loadResult.loaded();
        state.rejected += rejected.size() + loadResult.rejected().size();
        state.filtered += transformed.filtered();
        state.skipped += skipped;
        state.maxCursor = newMax;
        if (state.commitPerBatch && newMax != null) {
            state.watermark = Values.toText(newMax);
        }
    }

    private String storedWatermark(String pipelineName, String cursorField) {
        return syncState.find(pipelineName)
                .filter(stored -> {
                    if (!stored.cursorField().equals(cursorField)) {
                        log.warn("Cursor field of '{}' changed from '{}' to '{}'; ignoring the stored watermark",
                                pipelineName, stored.cursorField(), cursorField);
                        return false;
                    }
                    return true;
                })
                .map(SyncState::watermark)
                .orElse(null);
    }

    private static Object max(Object current, Object candidate) {
        if (current == null) {
            return candidate;
        }
        if (candidate == null) {
            return current;
        }
        return Values.compare(candidate, current) > 0 ? candidate : current;
    }

    /** Mutable bookkeeping of one run; only touched by the thread running the sync. */
    private static final class RunState {

        private final String pipelineName;
        private final Long runId;
        private final String cursorField;
        private final String startWatermark;
        private final boolean commitPerBatch;
        private final RecordTransformer transformer;
        private final PostgresDestinationSpec destination;

        private long read;
        private long loaded;
        private long rejected;
        private long filtered;
        private long skipped;
        private Object maxCursor;
        private String watermark;

        private RunState(String pipelineName, Long runId, String cursorField, String startWatermark, boolean orderedSource,
                         RecordTransformer transformer, PostgresDestinationSpec destination) {
            this.pipelineName = pipelineName;
            this.runId = runId;
            this.cursorField = cursorField;
            this.startWatermark = startWatermark;
            this.commitPerBatch = cursorField != null && orderedSource;
            this.transformer = transformer;
            this.destination = destination;
            this.watermark = startWatermark;
            this.maxCursor = null;
        }
    }
}
