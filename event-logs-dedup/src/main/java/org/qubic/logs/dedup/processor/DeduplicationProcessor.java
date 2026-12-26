package org.qubic.logs.dedup.processor;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.Range;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.WindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;
import org.qubic.logs.dedup.model.EventLog;
import org.springframework.util.Assert;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.StringJoiner;

@Slf4j
public class DeduplicationProcessor implements Processor<String, EventLog, String, EventLog> {

    private static final String BLANK = "blank";
    private final String storeName;
    private final MeterRegistry meterRegistry;
    private final Duration retention;
    private final boolean failOnTimestampMismatch;

    private ProcessorContext<String, EventLog> context;
    private WindowStore<String, String> stateStore;

    private final Map<Long, List<Range<Long>>> ignoredKeys;

    private Counter processedCounter;
    private Counter duplicateCounter;
    private Counter uniqueCounter;
    private Counter tickCounter;
    private Counter timestampMismatchCounter;

    private long lastTickNumber = -1;

    public DeduplicationProcessor(String storeName, Map<Long, List<Range<Long>>> ignoredKeys, Duration retention, boolean failOnTimestampMismatch, MeterRegistry meterRegistry) {
        this.storeName = storeName;
        this.meterRegistry = meterRegistry;
        this.retention = retention;
        this.failOnTimestampMismatch = failOnTimestampMismatch;
        this.ignoredKeys = Objects.requireNonNullElseGet(ignoredKeys, Map::of);
        if (!this.ignoredKeys.isEmpty()) {
            log.info("Ignored key ranges: {}.", ignoredKeys);
        }
    }

    @Override
    public void init(ProcessorContext<String, EventLog> context) {
        this.context = context;
        this.stateStore = context.getStateStore(storeName);

        // Initialize metrics
        this.processedCounter = Counter.builder("dedup.messages.processed")
                .tag("type", "event-logs")
                .description("Total messages processed")
                .register(meterRegistry);

        this.duplicateCounter = Counter.builder("dedup.messages.duplicate")
                .tag("type", "event-logs")
                .description("Duplicate messages filtered")
                .register(meterRegistry);

        this.uniqueCounter = Counter.builder("dedup.messages.unique")
                .tag("type", "event-logs")
                .description("Unique messages forwarded")
                .register(meterRegistry);

        this.tickCounter = Counter.builder("dedup.ticks.processed")
                .tag("type", "event-logs")
                .description("Total ticks processed")
                .register(meterRegistry);

        this.timestampMismatchCounter = Counter.builder("dedup.messages.timestamp.mismatch")
                .tag("type", "event-logs")
                .description("Duplicate messages that only differ in the timestamp from the message forwarded first")
                .register(meterRegistry);

        log.info("DeduplicationProcessor initialized for store: [{}].", storeName);
    }

    @Override
    public void process(Record<String, EventLog> record) {
        Record<String, EventLog> result = processRecord(record);
        if (result != null) {
            context.forward(result);
        } // else skip
    }

    public Record<String, EventLog> processRecord(Record<String, EventLog> record) {
        processedCounter.increment();

        EventLog event = record.value();
        Assert.notNull(event, "Received null event.");

        if (event.getTickNumber() > lastTickNumber) {
            tickCounter.increment();
            lastTickNumber = event.getTickNumber();
        }

        String dedupKey = String.format("%d:%d", event.getEpoch(), event.getLogId());
        String dedupValue = String.format("%d:%d:%d:%s:%d", event.getTickNumber(), event.getIndex(), event.getType(), StringUtils.defaultIfBlank(event.getLogDigest(), BLANK), event.getTimestamp());

        Instant recordTime = Instant.ofEpochMilli(record.timestamp());
        // Truncate timestamp to one-minute granularity to enable overwriting within the same minute
        Instant recordKeyTime = recordTime.truncatedTo(ChronoUnit.MINUTES);

        // Check if this key exists in the store (use explicit retention time to allow testing, we could also rely on the store expiry policy)
        boolean isDuplicate;
        try (WindowStoreIterator<String> iterator = stateStore.fetch(dedupKey, recordKeyTime.minus(retention), Instant.ofEpochMilli(Long.MAX_VALUE))) {
            isDuplicate = iterator.hasNext();
            boolean ignorePotentialError = ignoredKeys.containsKey(event.getEpoch())
                    && ignoredKeys.get(event.getEpoch()).stream().anyMatch(range -> range.contains(event.getLogId()));
            validateAgainstStoredDuplicates(iterator, dedupValue, event, dedupKey, ignorePotentialError);
        }

        if (isDuplicate) {

            // Found a duplicate within the retention window
            duplicateCounter.increment();
            if (log.isDebugEnabled()) {
                log.debug("Duplicate found for key: [{}].", dedupKey);
            }
            return null;

        } else {

            // No need to update the store for duplicates. Retention time should be long enough.
            stateStore.put(dedupKey, dedupValue, recordKeyTime.toEpochMilli());

        }

        // Not a duplicate - forward
        uniqueCounter.increment();

        // if record is modified a copy should be forwarded. But as we only filter
        // and do no modifications, it's safe to forward the original record.
        // See ProcessorContext.forward(Record<K,V>) Javadocs.
        return record;
    }

    private void validateAgainstStoredDuplicates(WindowStoreIterator<String> iterator, String dedupValue, EventLog event, String dedupKey, boolean ignore) {
        StringJoiner errors = new StringJoiner(", ");
        boolean onlyTimestampsDiffer = true;
        while (iterator.hasNext()) {
            KeyValue<Long, String> value = iterator.next();
            if (!Strings.CS.equals(value.value, dedupValue)) {
                errors.add(value.value);
                onlyTimestampsDiffer &= Strings.CS.equals(withoutTimestamp(value.value), withoutTimestamp(dedupValue));
                String msg = String.format("Invalid duplicate value: [%s] but expected [%s]. Event: %s.", value.value, dedupValue, event);
                log.error(msg);
            }
        }
        if (ignore || errors.length() == 0) {
            return;
        }
        if (onlyTimestampsDiffer && !failOnTimestampMismatch) {
            // It is the same event. Keep the one that was forwarded first and continue.
            timestampMismatchCounter.increment();
        } else {
            throw new IllegalStateException(String.format("Invalid duplicate(s). Key [%s], value [%s], others: [%s].", dedupKey, dedupValue, errors));
        }
    }

    // The timestamp is the last part of the dedup value.
    private static String withoutTimestamp(String dedupValue) {
        return StringUtils.substringBeforeLast(dedupValue, ":");
    }

    @Override
    public void close() {
        log.info("DeduplicationProcessor closing...");
    }

}