package com.sentinel.arbiter.forecastservice;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sentinel.arbiter.common.port.ForecastSizingPort.ForecastRecommendation;
import com.sentinel.arbiter.common.port.UsageAggregateQueryPort.UsageBucket;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class StatisticalForecastServiceTest {

  @Test
  void coldStartRespectsPoolAndFairGatewayShare() {
    StatisticalForecastService service =
        new StatisticalForecastService((t, p, s, since, until) -> List.of());

    ForecastRecommendation rec =
        service.recommendLeaseSize(
            UUID.randomUUID(),
            UUID.randomUUID(),
            500,
            300,
            300,
            3,
            Instant.parse("2026-12-04T12:00:00Z"));

    assertEquals("COLD_START_FALLBACK", rec.method());
    assertEquals(100L, rec.recommendedAmount());
    assertTrue(rec.recommendedAmount() <= 300L);
  }

  @Test
  void risingTrafficIncreasesAdaptiveRecommendationWithoutExceedingPool() {
    Instant now = Instant.parse("2026-12-04T12:00:00Z");
    List<UsageBucket> rising = new ArrayList<>();
    for (int i = 10; i >= 1; i--) {
      rising.add(
          new UsageBucket(
              now.minus(i, ChronoUnit.MINUTES), 60, (11 - i) * 60L, 0L, (11 - i) * 60L));
    }

    StatisticalForecastService service =
        new StatisticalForecastService((t, p, s, since, until) -> rising);

    var report = service.forecastDemand(UUID.randomUUID(), UUID.randomUUID(), now);
    assertEquals("HYBRID_SMA_SES_TREND", report.method());
    assertTrue(report.predictedRequestsPerMin() > 300.0);
    assertTrue(report.trendSlopePerMin() > 0.0);

    ForecastRecommendation rec =
        service.recommendLeaseSize(UUID.randomUUID(), UUID.randomUUID(), 50, 200, 1000, 2, now);
    assertTrue(rec.recommendedAmount() >= 50 && rec.recommendedAmount() <= 200);
  }

  @Test
  void exhaustedPoolReturnsZero() {
    StatisticalForecastService service =
        new StatisticalForecastService((t, p, s, since, until) -> List.of());

    ForecastRecommendation rec =
        service.recommendLeaseSize(
            UUID.randomUUID(), UUID.randomUUID(), 100, 0, 1000, 3, Instant.now());
    assertEquals(0L, rec.recommendedAmount());
    assertEquals("POOL_EXHAUSTED", rec.method());
  }
}
