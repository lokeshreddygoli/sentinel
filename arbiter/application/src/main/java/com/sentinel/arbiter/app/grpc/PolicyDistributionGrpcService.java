package com.sentinel.arbiter.app.grpc;

import com.sentinel.arbiter.app.outbox.PolicyStreamHub;
import com.sentinel.arbiter.leasemanager.LeaseManagerService;
import com.sentinel.proto.v1.AckPolicyEventRequest;
import com.sentinel.proto.v1.AckPolicyEventResponse;
import com.sentinel.proto.v1.GetPolicySnapshotRequest;
import com.sentinel.proto.v1.GetPolicySnapshotResponse;
import com.sentinel.proto.v1.PolicyDistributionServiceGrpc;
import com.sentinel.proto.v1.StreamPoliciesRequest;
import com.sentinel.proto.v1.StreamPoliciesResponse;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.springframework.stereotype.Service;

@Service
public class PolicyDistributionGrpcService
    extends PolicyDistributionServiceGrpc.PolicyDistributionServiceImplBase {

  private final PolicyStreamHub streamHub;
  private final LeaseManagerService leaseManager;

  public PolicyDistributionGrpcService(
      PolicyStreamHub streamHub, LeaseManagerService leaseManager) {
    this.streamHub = streamHub;
    this.leaseManager = leaseManager;
  }

  @Override
  public void getPolicySnapshot(
      GetPolicySnapshotRequest request,
      StreamObserver<GetPolicySnapshotResponse> responseObserver) {
    try {
      GatewayAuthServerInterceptor.requireMatchingGateway(request.getGatewayId());
      if (request.getNodeEpoch() < 1) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT
                .withDescription("node_epoch >= 1 required")
                .asRuntimeException());
        return;
      }
      var snapshot = streamHub.buildSnapshot();
      responseObserver.onNext(GetPolicySnapshotResponse.newBuilder().setSnapshot(snapshot).build());
      responseObserver.onCompleted();
    } catch (StatusRuntimeException ex) {
      responseObserver.onError(ex);
    } catch (Exception ex) {
      responseObserver.onError(
          Status.INTERNAL.withDescription(ex.getMessage()).asRuntimeException());
    }
  }

  @Override
  public void streamPolicies(
      StreamPoliciesRequest request, StreamObserver<StreamPoliciesResponse> responseObserver) {
    try {
      GatewayAuthServerInterceptor.requireMatchingGateway(request.getGatewayId());
      if (request.getNodeEpoch() < 1) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT
                .withDescription("gateway_id and node_epoch >= 1 required")
                .asRuntimeException());
        return;
      }
      streamHub.subscribe(
          request.getGatewayId(),
          request.getNodeEpoch(),
          request.getLastAppliedSequence(),
          responseObserver);
    } catch (StatusRuntimeException ex) {
      responseObserver.onError(ex);
    }
  }

  @Override
  public void ackPolicyEvent(
      AckPolicyEventRequest request, StreamObserver<AckPolicyEventResponse> responseObserver) {
    try {
      GatewayAuthServerInterceptor.requireMatchingGateway(request.getGatewayId());
      if (request.getNodeEpoch() < 1) {
        responseObserver.onError(
            Status.INVALID_ARGUMENT
                .withDescription("node_epoch >= 1 required")
                .asRuntimeException());
        return;
      }
      leaseManager.recordPolicyAck(
          request.getGatewayId(), request.getNodeEpoch(), request.getAppliedSequence());
      responseObserver.onNext(AckPolicyEventResponse.newBuilder().setRecorded(true).build());
      responseObserver.onCompleted();
    } catch (StatusRuntimeException ex) {
      responseObserver.onError(ex);
    }
  }
}
