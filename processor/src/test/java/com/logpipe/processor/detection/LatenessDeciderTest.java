package com.logpipe.processor.detection;

import com.logpipe.processor.dto.LatenessAction;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class LatenessDeciderTest {

    private static final Duration WINDOW = Duration.ofMillis(60_000L);
    private static final long NOW_MILLIS = 1_000_000L;

    @Test
    void doesNothingWhenWasNotLateAndNotLateNow() {
        boolean wasLate = false;
        long lateTime = 0L;

        LatenessAction actual = LatenessDecider.decide(wasLate, NOW_MILLIS, NOW_MILLIS - lateTime, WINDOW);

        assertThat(actual).isEqualTo(LatenessAction.NONE);
    }

    @Test
    void doesNothingWhenWasNotLateAndJustUnderWindow() {
        boolean wasLate = false;
        long lateTime = 59_999L;

        LatenessAction actual = LatenessDecider.decide(wasLate, NOW_MILLIS, NOW_MILLIS - lateTime, WINDOW);

        assertThat(actual).isEqualTo(LatenessAction.NONE);
    }

    @Test
    void startsLateWhenWasNotLateAndExactlyAtWindow() {
        boolean wasLate = false;
        long lateTime = 60_000L;

        LatenessAction actual = LatenessDecider.decide(wasLate, NOW_MILLIS, NOW_MILLIS - lateTime, WINDOW);

        assertThat(actual).isEqualTo(LatenessAction.START_LATE);
    }

    @Test
    void startLateWhenWasNotLateAndLateNow() {
        boolean wasLate = false;
        long lateTime = Duration.ofMinutes(3L).toMillis();

        LatenessAction actual = LatenessDecider.decide(wasLate, NOW_MILLIS, NOW_MILLIS - lateTime, WINDOW);

        assertThat(actual).isEqualTo(LatenessAction.START_LATE);
    }

    @Test
    void doesNothingWhenWasNotLateAndNegativeLateNow() {
        boolean wasLate = false;
        long lateTime = -1L;

        LatenessAction actual = LatenessDecider.decide(wasLate, NOW_MILLIS, NOW_MILLIS - lateTime, WINDOW);

        assertThat(actual).isEqualTo(LatenessAction.NONE);
    }

    @Test
    void stillLateWhenWasLateAndLateNow() {
        boolean wasLate = true;
        long lateTime = Duration.ofSeconds(90L).toMillis();

        LatenessAction actual = LatenessDecider.decide(wasLate, NOW_MILLIS, NOW_MILLIS - lateTime, WINDOW);

        assertThat(actual).isEqualTo(LatenessAction.STILL_LATE);
    }

    @Test
    void stillLateWhenWasLateAndLateNowExactlyAtWindow() {
        boolean wasLate = true;
        long lateTime = 60_000L;

        LatenessAction actual = LatenessDecider.decide(wasLate, NOW_MILLIS, NOW_MILLIS - lateTime, WINDOW);

        assertThat(actual).isEqualTo(LatenessAction.STILL_LATE);
    }

    @Test
    void caughtUpWhenWasLateAndJustUnderWindow() {
        boolean wasLate = true;
        long lateTime = 59_999L;

        LatenessAction actual = LatenessDecider.decide(wasLate, NOW_MILLIS, NOW_MILLIS - lateTime, WINDOW);

        assertThat(actual).isEqualTo(LatenessAction.CAUGHT_UP);
    }

    @Test
    void caughtUpWhenWasLateAndNotLateNow() {
        boolean wasLate = true;
        long lateTime = Duration.ofSeconds(1L).toMillis();

        LatenessAction actual = LatenessDecider.decide(wasLate, NOW_MILLIS, NOW_MILLIS - lateTime, WINDOW);

        assertThat(actual).isEqualTo(LatenessAction.CAUGHT_UP);
    }

    @Test
    void caughtUpWhenWasLateAndNegativeLateNow() {
        boolean wasLate = true;
        long lateTime = -1L;

        LatenessAction actual = LatenessDecider.decide(wasLate, NOW_MILLIS, NOW_MILLIS - lateTime, WINDOW);

        assertThat(actual).isEqualTo(LatenessAction.CAUGHT_UP);
    }
}
