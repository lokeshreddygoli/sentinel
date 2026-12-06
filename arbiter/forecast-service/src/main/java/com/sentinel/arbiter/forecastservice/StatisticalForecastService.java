package com.sentinel.arbiter.forecastservice;

import com.sentinel.arbiter.common.port.ForecastSizingPort;
import com.sentinel.arbiter.common.port.UsageAggregateQueryPort;
import com.sentinel.arbiter.common.port.UsageAggregateQueryPort.UsageBucket;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;

/**
 * Statistical demand forecasting service using simple moving average (SMA), exponential smoothing
 * (SES), and bounded short-term trend detection.
 *
 * <p>Forecasting informs adaptive lease chunk sizing only and can never expand authorized quota
 * budgets.
 */
@Service
public class StatisticalForecastService implements ForecastSizingPort {

  private static final double DEFAULT_ALPHA = 0.35;
  private static final double LEASE_HORIZON_MINUTES = 0.5; // 30s default lease duration
  private static final int LOOKBACK_MINUTES = 30;
  private static final int SMA_WINDOW = 10;

  private final UsageAggregateQueryPort aggregateQueryPort;

  public StatisticalForecastService(UsageAggregateQueryPort aggregateQueryPort) {
    this.aggregateQueryPort = aggregateQueryPort;
  }

  public record ForecastReport(
      UUID tenantId,
      UUID policyId,
      double simpleMovingAveragePerMin,
      double exponentialSmoothedPerMin,
      double trendSlopePerMin,
      double predictedRequestsPerMin,
      double confidence,
      String method,
      int sampleBuckets) {}

  public ForecastReport forecastDemand(UUID tenantId, UUID policyId, Instant now) {
    Instant until = now.truncatedTo(ChronoUnit.MINUTES);
    Instant since = until.minus(LOOKBACK_MINUTES, ChronoUnit.MINUTES);
    List<UsageBucket> buckets =
        aggregateQueryPort.findRecentBuckets(tenantId, policyId, 60, since, until).stream()
            .sorted(Comparator.comparing(UsageBucket::bucketStart))
            .toList();

    if (buckets.size() < 3) {
      double baseline =
          buckets.isEmpty()
              ? 0.0
              : buckets.stream()
                  .mapToLong(b -> b.allowedCount() + b.deniedCount())
                  .average()
                  .orElse(0.0);
      return new ForecastReport(
          tenantId,
          policyId,
          baseline,
          baseline,
          0.0,
          baseline,
          buckets.isEmpty() ? 0.1 : 0.35,
          "COLD_START_FALLBACK",
          buckets.size());
    }

    double[] series =
        buckets.stream()
            .mapToDouble(b -> (double) Math.max(0L, b.allowedCount() + b.deniedCount()))
            .toArray();

    int smaStart = Math.max(0, series.length - SMA_WINDOW);
    double smaSum = 0.0;
    for (int i = smaStart; i < series.length; i++) {
      smaSum += series[i];
    }
    double sma = smaSum / (series.length - smaStart);

    double ses = series[0];
    for (int i = 1; i < series.length; i++) {
      ses = DEFAULT_ALPHA * series[i] + (1.0 - DEFAULT_ALPHA) * ses;
    }

    int mid = series.length / 2;
    double firstHalf = mean(series, 0, mid);
    double secondHalf = mean(series, mid, series.length);
    double trendSlope = (secondHalf - firstHalf) / Math.max(1, series.length - mid);
    // Bound trend projection so transient spikes do not wildly over-allocate.
    double boundedTrend = Math.max(-0.5 * ses, Math.min(0.5 * ses, trendSlope));
    double predicted = Math.max(0.0, 0.5 * sma + 0.5 * ses + boundedTrend);
    double confidence = Math.min(0.95, 0.4 + 0.02 * series.length);

    return new ForecastReport(
        tenantId,
        policyId,
        sma,
        ses,
        trendSlope,
        predicted,
        confidence,
        "HYBRID_SMA_SES_TREND",
        series.length);
  }

  @Override
  public ForecastRecommendation recommendLeaseSize(
      UUID tenantId,
      UUID policyId,
      long requestedAmount,
      long availablePool,
      long quotaLimit,
      int activeGatewayCount,
      Instant now) {
    if (availablePool <= 0 || quotaLimit <= 0) {
      return new ForecastRecommendation(0L, 0.0, 1.0, "POOL_EXHAUSTED");
    }

    int gateways = Math.max(1, activeGatewayCount);
    ForecastReport report = forecastDemand(tenantId, policyId, now);

    long recommended;
    if ("COLD_START_FALLBACK".equals(report.method())) {
      long fairShare = Math.max(1L, availablePool / gateways);
      long coldDefault =
          requestedAmount > 0 ? requestedAmount : Math.max(1L, Math.min(fairShare, 100L));
      recommended = Math.min(availablePool, Math.min(coldDefault, Math.max(1L, fairShare)));
    } else {
      double perGatewayPerHorizon =
          (report.predictedRequestsPerMin() * LEASE_HORIZON_MINUTES * 1.15) / gateways;
      long forecastTarget = Math.max(1L, Math.round(Math.ceil(perGatewayPerHorizon)));
      if (requestedAmount > 0) {
        // Blend requested chunk with forecast recommendation, bounded safely by availablePool.
        long blended =
            Math.max(1L, Math.min(Math.max(requestedAmount, forecastTarget), availablePool));
        long fairMax =
            Math.max(1L, (availablePool / gateways) + Math.min(requestedAmount, availablePool / 4));
        recommended =
            Math.min(availablePool, Math.min(blended, Math.max(requestedAmount, fairMax)));
      } else {
        recommended = Math.min(availablePool, forecastTarget);
      }
    }

    recommended = Math.max(1L, Math.min(availablePool, recommended));
    return new ForecastRecommendation(
        recommended, report.predictedRequestsPerMin(), report.confidence(), report.method());
  }

  private static double mean(double[] arr, int from, int to) {
    if (to <= from) {
      return 0.0;
    }
    double sum = 0.0;
    for (int i = from; i < to; i++) {
      sum += arr[i];
    }
    return sum / (to - from);
  }
}
