package com.sentinel.arbiter.app.grpc;

import com.sentinel.arbiter.common.time.TimeProvider;
import com.sentinel.arbiter.leasemanager.LeaseManagerService;
import com.sentinel.arbiter.leasemanager.UsageIngestionService;
import com.sentinel.arbiter.leasemanager.UsageIngestionService.UsageEventInput;
import com.sentinel.proto.v1.ReportUsageBatchRequest;
import com.sentinel.proto.v1.ReportUsageBatchResponse;
import com.sentinel.proto.v1.UsageIngestionServiceGrpc;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.util.List;
import org.springframework.stereotype.Service;

@Service
public class UsageIngestionGrpcService
    extends UsageIngestionServiceGrpc.UsageIngestionServiceImplBase {

  private final UsageIngestionService usageIngestion;
  private final LeaseManagerService leaseManager;

  public UsageIngestionGrpcService(
      UsageIngestionService usageIngestion, LeaseManagerService leaseManager) {
    this.usageIngestion = usageIngestion;
    this.leaseManager = leaseManager;
  }

  @Override
  public void reportUsageBatch(
      ReportUsageBatchRequest request, StreamObserver<ReportUsageBatchResponse> responseObserver) {
    try {
      GatewayAuthServerInterceptor.requireMatchingGateway(request.getGatewayId());
      if (request.getNodeEpoch() < 1) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT
                .withDescription("node_epoch >= 1 required")
                .asRuntimeException());
        return;
      }
      if (!leaseManager.isGatewayEpochCurrent(request.getGatewayId(), request.getNodeEpoch())) {
        responseObserver.onError(
            Status.FAILED_PRECONDITION
                .withDescription("Gateway not registered at current node_epoch")
                .asRuntimeException());
        return;
      }

      List<UsageEventInput> inputs =
          request.getEventsList().stream()
              .map(
                  e ->
                      new UsageEventInput(
                          e.getEventId(),
                          e.getGatewayId(),
                          e.getNodeEpoch(),
                          e.getSequenceNo(),
                          e.getTenantId(),
                          e.getRouteId(),
                          e.getPolicyId(),
                          e.getLeaseId(),
                          e.getCost(),
                          e.getAllowed(),
                          e.getStatusCode(),
                          e.getCritical(),
                          e.getLatencyMicros(),
                          TimeProvider.fromProto(e.getOccurredAt()),
                          e.getTraceId(),
                          e.getRequestId()))
              .toList();

      var res = usageIngestion.ingestBatch(request.getGatewayId(), request.getNodeEpoch(), inputs);
      responseObserver.onNext(
          ReportUsageBatchResponse.newBuilder()
              .setAcceptedCount(res.acceptedCount())
              .setDeduplicatedCount(res.deduplicatedCount())
              .setQuarantinedCount(res.quarantinedCount())
              .setHighestAckedSequence(res.highestAckedSequence())
              .addAllRejectedEventIds(res.rejectedEventIds())
              .addAllAckedEventIds(res.ackedEventIds())
              .addAllQuarantinedEventIds(res.quarantinedEventIds())
              .addAllRetryableEventIds(res.retryableEventIds())
              .build());
      responseObserver.onCompleted();
    } catch (StatusRuntimeException ex) {
      responseObserver.onError(ex);
    } catch (Exception ex) {
      responseObserver.onError(
          Status.INTERNAL.withDescription(ex.getMessage()).asRuntimeException());
    }
  }
}
