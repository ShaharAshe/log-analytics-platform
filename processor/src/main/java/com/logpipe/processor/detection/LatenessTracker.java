package com.logpipe.processor.detection;

import com.logpipe.processor.config.DetectionProperties;
import com.logpipe.processor.dto.LatenessAction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class LatenessTracker {

    private final Logger logger = LoggerFactory.getLogger(LatenessTracker.class);

    // A partition is late while it is in the map. The value counts its late logs.
    private final Map<Integer, Long> lateCounts = new ConcurrentHashMap<>();
    private final Duration window;

    public LatenessTracker(DetectionProperties properties) {
        this.window = properties.window();
    }

    public void track(int partition, long timestampMillis, long nowMillis) {
        boolean wasLate = lateCounts.containsKey(partition);
        LatenessAction action = LatenessDecider.decide(wasLate, nowMillis, timestampMillis, window);
        switch (action) {
            case NONE -> {
            }
            case CAUGHT_UP -> {
                long count = lateCounts.get(partition);
                logger.info("Partition {} caught up after {} late logs", partition, count);
                lateCounts.remove(partition);
            }
            case START_LATE -> {
                lateCounts.put(partition, 1L);
                Duration lateTime = Duration.ofMillis(nowMillis - timestampMillis);
                logger.warn("Partition {} is behind: processing logs {} after ingestion. Errors older than {} are not counted", partition, lateTime, window);
            }
            case STILL_LATE -> {
                lateCounts.merge(partition, 1L, Long::sum);
            }
        }
    }
}
