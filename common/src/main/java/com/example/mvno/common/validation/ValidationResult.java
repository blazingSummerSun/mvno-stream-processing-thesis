package com.example.mvno.common.validation;

import com.example.mvno.common.model.RejectReason;
import com.example.mvno.common.model.TrafficEvent;

/** Outcome of {@link EventValidator#validate(TrafficEvent)}. */
public sealed interface ValidationResult {

    record Valid(TrafficEvent event) implements ValidationResult {
    }

    record Invalid(RejectReason reason, String detail) implements ValidationResult {
    }
}
