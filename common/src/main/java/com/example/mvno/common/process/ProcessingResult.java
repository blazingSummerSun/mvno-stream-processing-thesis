package com.example.mvno.common.process;

import com.example.mvno.common.model.DeadLetter;
import com.example.mvno.common.model.RatedEvent;

/** Outcome of processing one input record: goes either to {@code rated-events} or to {@code dead-letter}. */
public sealed interface ProcessingResult {

    record Rated(RatedEvent event) implements ProcessingResult {
    }

    record Rejected(DeadLetter deadLetter) implements ProcessingResult {
    }
}
