package com.logpipe.processor.dto;

public enum LatenessAction {
    START_LATE,     // the partition just fell behind: log WARN, start counting
    STILL_LATE,     // still behind: count, no log
    CAUGHT_UP,      // back on time after being late: log INFO with the count
    NONE            // on time, and was on time: nothing to do
}
