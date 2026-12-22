package com.logpipe.processor.detection;

import com.logpipe.processor.dto.LatenessAction;

import java.time.Duration;

public final class LatenessDecider {

    private LatenessDecider() {
    }

    public static LatenessAction decide(boolean wasLate,
                                        long nowMillis,
                                        long timestampMillis,
                                        Duration window) {
        boolean isLate = (nowMillis - timestampMillis) >= window.toMillis();

        if (wasLate) {
            return isLate ? LatenessAction.STILL_LATE : LatenessAction.CAUGHT_UP;
        } else {
            return isLate ? LatenessAction.START_LATE : LatenessAction.NONE;
        }
    }
}
