package com.example.mvno.common.reference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.LocalTime;
import org.junit.jupiter.api.Test;

class ReferenceDataTest {

    private static final ReferenceDataConfig CONFIG = new ReferenceDataConfig(42, 10_000, 8, PeakHours.DEFAULT);

    @Test
    void sameSeedGivesEqualData() {
        ReferenceData a = ReferenceData.generate(CONFIG);
        ReferenceData b = ReferenceData.generate(CONFIG);
        assertThat(a).isNotSameAs(b).isEqualTo(b).hasSameHashCodeAs(b);
    }

    @Test
    void differentSeedGivesDifferentData() {
        ReferenceData a = ReferenceData.generate(CONFIG);
        ReferenceData b = ReferenceData.generate(new ReferenceDataConfig(43, 10_000, 8, PeakHours.DEFAULT));
        assertThat(a).isNotEqualTo(b);
    }

    @Test
    void differentPeakHoursGiveDifferentData() {
        ReferenceData a = ReferenceData.generate(CONFIG);
        PeakHours other = new PeakHours(LocalTime.of(9, 0), LocalTime.of(18, 0));
        ReferenceData b = ReferenceData.generate(new ReferenceDataConfig(42, 10_000, 8, other));
        assertThat(a).isNotEqualTo(b);
    }

    @Test
    void knownPlanValuesForSeed() {
        // Pins the generator: a change here changes the reference data of every experiment.
        ReferenceData data = ReferenceData.generate(CONFIG);
        assertThat(data.tariffPlans()).hasSize(8);
        assertThat(data.tariffPlan(0)).isEqualTo(new TariffPlan(0, "PLAN-0", 97_774, 42_635, 14_774, 15));
        assertThat(data.tariffPlan(7)).isEqualTo(new TariffPlan(7, "PLAN-7", 133_287, 31_260, 11_941, 37));
        assertThat(data.subscriber(ReferenceData.msisdnOf(0)).orElseThrow().tariffPlanId()).isEqualTo(6);
        assertThat(data.subscriber(ReferenceData.msisdnOf(9_999)).orElseThrow().tariffPlanId()).isEqualTo(5);
        assertThat(data.tariffPlans()).allSatisfy(plan -> {
            assertThat(plan.voicePerMinuteMicros()).isBetween(50_000L, 200_000L);
            assertThat(plan.smsPriceMicros()).isBetween(20_000L, 100_000L);
            assertThat(plan.dataPerMibMicros()).isBetween(1_000L, 20_000L);
            assertThat(plan.peakSurchargePercent()).isBetween(0, 50);
        });
    }

    @Test
    void msisdnAndImsiFormat() {
        assertThat(ReferenceData.msisdnOf(42)).isEqualTo("999000000042");
        assertThat(ReferenceData.imsiOf(42)).isEqualTo("001010000000042");
        assertThatThrownBy(() -> ReferenceData.msisdnOf(-1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void lookupOfKnownSubscriber() {
        ReferenceData data = ReferenceData.generate(CONFIG);
        for (int i : new int[] {0, 1, 4_999, 9_999}) {
            Subscriber s = data.subscriber(ReferenceData.msisdnOf(i)).orElseThrow();
            assertThat(s.msisdn()).isEqualTo(ReferenceData.msisdnOf(i));
            assertThat(s.imsi()).isEqualTo(ReferenceData.imsiOf(i));
            assertThat(s.tariffPlanId()).isBetween(0, 7);
        }
    }

    @Test
    void unknownSubscribers() {
        ReferenceData data = ReferenceData.generate(CONFIG);
        assertThat(data.subscriber(ReferenceData.msisdnOf(10_000))).isEmpty();
        assertThat(data.subscriber("123")).isEmpty();
        assertThat(data.subscriber("998000000001")).isEmpty();
        assertThat(data.subscriber("99900000000a")).isEmpty();
        assertThat(data.subscriber(null)).isEmpty();
    }

    @Test
    void everyPlanIsUsedWithManySubscribers() {
        ReferenceData data = ReferenceData.generate(CONFIG);
        long distinctPlans = java.util.stream.IntStream.range(0, data.subscriberCount())
                .map(i -> data.subscriber(ReferenceData.msisdnOf(i)).orElseThrow().tariffPlanId())
                .distinct().count();
        assertThat(distinctPlans).isEqualTo(8);
    }

    @Test
    void invalidConfigIsRejected() {
        assertThatThrownBy(() -> new ReferenceDataConfig(1, 0, 1, PeakHours.DEFAULT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ReferenceDataConfig(1, 1, 128, PeakHours.DEFAULT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ReferenceDataConfig(1, 1, 1, null))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
