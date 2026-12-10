package com.example.mvno.common.reference;

/** A subscriber from the reference data. */
public record Subscriber(String msisdn, String imsi, int tariffPlanId) {
}
