package com.sentinel.arbiter.app.grpc;

import com.sentinel.arbiter.common.exception.SentinelException;
import com.sentinel.arbiter.common.time.TimeProvider;
import com.sentinel.arbiter.leasemanager.LeaseManagerService;
import com.sentinel.arbiter.leasemanager.LeaseManagerService.AcquireCommand;
import com.sentinel.arbiter.leasemanager.LeaseManagerService.ReleaseCommand;
import com.sentinel.arbiter.leasemanager.LeaseManagerService.RenewCommand;
import com.sentinel.arbiter.leasemanager.QuotaLeaseDto;
import com.sentinel.proto.v1.AcquireLeaseRequest;
import com.sentinel.proto.v1.AcquireLeaseResponse;
import com.sentinel.proto.v1.LeaseServiceGrpc;
import com.sentinel.proto.v1.QuotaLease;
import com.sentinel.proto.v1.RegisterGatewayRequest;
import com.sentinel.proto.v1.RegisterGatewayResponse;
import com.sentinel.proto.v1.ReleaseLeaseRequest;
import com.sentinel.proto.v1.ReleaseLeaseResponse;
import com.sentinel.proto.v1.RenewLeaseRequest;
import com.sentinel.proto.v1.RenewLeaseResponse;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
public class LeaseGrpcService extends LeaseServiceGrpc.LeaseServiceImplBase {

  private final LeaseManagerService leaseManager;

  public LeaseGrpcService(LeaseManagerService leaseManager) {
    this.leaseManager = leaseManager;
  }

  @Override
  public void registerGateway(
      RegisterGatewayRequest request, StreamObserver<RegisterGatewayResponse> responseObserver) {
    try {
      GatewayAuthServerInterceptor.requireMatchingGateway(request.getGatewayId());
      var res =
          leaseManager.registerGateway(
              request.getGatewayId(),
              request.getNodeEpoch(),
              request.getAdvertiseAddr(),
              request.getPeerRpcAddr(),
              request.getVersion());
      responseObserver.onNext(
          RegisterGatewayResponse.newBuilder()
              .setRegistered(res.registered())
              .setFencedPriorLeases(res.fencedPriorLeases())
              .setServerTime(TimeProvider.toProto(res.serverTime()))
              .build());
      responseObserver.onCompleted();
    } catch (StatusRuntimeException ex) {
      responseObserver.onError(ex);
    } catch (SentinelException ex) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
    } catch (Exception ex) {
      responseObserver.onError(
          Status.INTERNAL.withDescription(ex.getMessage()).asRuntimeException());
    }
  }

  @Override
  public void acquireLease(
      AcquireLeaseRequest request, StreamObserver<AcquireLeaseResponse> responseObserver) {
    try {
      GatewayAuthServerInterceptor.requireMatchingGateway(request.getGatewayId());
      UUID tenantId = UUID.fromString(request.getTenantId());
      UUID routeId = request.getRouteId().isBlank() ? null : UUID.fromString(request.getRouteId());
      UUID policyId = UUID.fromString(request.getPolicyId());

      var res =
          leaseManager.acquireLease(
              new AcquireCommand(
                  request.getGatewayId(),
                  request.getNodeEpoch(),
                  tenantId,
                  routeId,
                  policyId,
                  request.getPolicyVersion(),
                  request.getRequestedAmount(),
                  request.getIdempotencyKey()));

      AcquireLeaseResponse.Builder builder =
          AcquireLeaseResponse.newBuilder()
              .setGranted(res.granted())
              .setExhausted(res.exhausted())
              .setWindowRemainingPool(res.windowRemainingPool())
              .setRetryAfterMs(res.retryAfterMs())
              .setRejectionReason(res.rejectionReason() != null ? res.rejectionReason() : "")
              .setCurrentPolicyVersion(res.currentPolicyVersion());
      if (res.lease() != null) {
        builder.setLease(toProto(res.lease()));
      }
      responseObserver.onNext(builder.build());
      responseObserver.onCompleted();
    } catch (StatusRuntimeException ex) {
      responseObserver.onError(ex);
    } catch (IllegalArgumentException ex) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT
              .withDescription("Invalid UUID in request: " + ex.getMessage())
              .asRuntimeException());
    } catch (SentinelException ex) {
      Status status = ex.httpStatus() == 404 ? Status.NOT_FOUND : Status.INVALID_ARGUMENT;
      responseObserver.onError(status.withDescription(ex.getMessage()).asRuntimeException());
    } catch (Exception ex) {
      responseObserver.onError(
          Status.INTERNAL.withDescription(ex.getMessage()).asRuntimeException());
    }
  }

  @Override
  public void renewLease(
      RenewLeaseRequest request, StreamObserver<RenewLeaseResponse> responseObserver) {
    try {
      GatewayAuthServerInterceptor.requireMatchingGateway(request.getGatewayId());
      long regularConsumed =
          request.getRegularConsumed() > 0
              ? request.getRegularConsumed()
              : request.getConsumedSoFar();
      var res =
          leaseManager.renewLease(
              new RenewCommand(
                  UUID.fromString(request.getLeaseId()),
                  request.getGatewayId(),
                  request.getNodeEpoch(),
                  request.getFencingToken(),
                  regularConsumed,
                  request.getStandbyConsumed(),
                  request.getUncertainLoaned(),
                  request.getAdditionalRequested(),
                  request.getIdempotencyKey()));

      RenewLeaseResponse.Builder builder =
          RenewLeaseResponse.newBuilder()
              .setRenewed(res.renewed())
              .setExhausted(res.exhausted())
              .setFenced(res.fenced())
              .setRetryAfterMs(res.retryAfterMs())
              .setRejectionReason(res.rejectionReason() != null ? res.rejectionReason() : "")
              .setCurrentPolicyVersion(res.currentPolicyVersion());
      if (res.lease() != null) {
        builder.setLease(toProto(res.lease()));
      }
      responseObserver.onNext(builder.build());
      responseObserver.onCompleted();
    } catch (StatusRuntimeException ex) {
      responseObserver.onError(ex);
    } catch (SentinelException | IllegalArgumentException ex) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
    } catch (Exception ex) {
      responseObserver.onError(
          Status.INTERNAL.withDescription(ex.getMessage()).asRuntimeException());
    }
  }

  @Override
  public void releaseLease(
      ReleaseLeaseRequest request, StreamObserver<ReleaseLeaseResponse> responseObserver) {
    try {
      GatewayAuthServerInterceptor.requireMatchingGateway(request.getGatewayId());
      long finalRegular =
          request.getRegularConsumed() > 0
              ? request.getRegularConsumed()
              : request.getFinalConsumed();
      var res =
          leaseManager.releaseLease(
              new ReleaseCommand(
                  UUID.fromString(request.getLeaseId()),
                  request.getGatewayId(),
                  request.getNodeEpoch(),
                  request.getFencingToken(),
                  finalRegular,
                  request.getStandbyConsumed(),
                  request.getUncertainLoaned(),
                  request.getIdempotencyKey()));
      responseObserver.onNext(
          ReleaseLeaseResponse.newBuilder()
              .setReleased(res.released())
              .setReturnedAmount(res.returnedAmount())
              .setSettledConsumed(res.settledConsumed())
              .setRejectionReason(res.rejectionReason() != null ? res.rejectionReason() : "")
              .build());
      responseObserver.onCompleted();
    } catch (StatusRuntimeException ex) {
      responseObserver.onError(ex);
    } catch (SentinelException | IllegalArgumentException ex) {
      responseObserver.onError(
          Status.INVALID_ARGUMENT.withDescription(ex.getMessage()).asRuntimeException());
    } catch (Exception ex) {
      responseObserver.onError(
          Status.INTERNAL.withDescription(ex.getMessage()).asRuntimeException());
    }
  }

  private static QuotaLease toProto(QuotaLeaseDto dto) {
    return QuotaLease.newBuilder()
        .setLeaseId(dto.leaseId().toString())
        .setTenantId(dto.tenantId().toString())
        .setRouteId(dto.routeId() != null ? dto.routeId().toString() : "")
        .setPolicyId(dto.policyId().toString())
        .setPolicyVersion(dto.policyVersion())
        .setGatewayId(dto.gatewayId())
        .setNodeEpoch(dto.nodeEpoch())
        .setFencingToken(dto.fencingToken())
        .setAllocatedAmount(dto.allocatedAmount())
        .setStandbyAllowance(dto.standbyAllowance())
        .setEnforcementMode(dto.enforcementMode().toProto())
        .setWindowStart(TimeProvider.toProto(dto.windowStart()))
        .setWindowEnd(TimeProvider.toProto(dto.windowEnd()))
        .setIssuedAt(TimeProvider.toProto(dto.issuedAt()))
        .setExpiresAt(TimeProvider.toProto(dto.expiresAt()))
        .setStatus(dto.status().toProto())
        .build();
  }
}
