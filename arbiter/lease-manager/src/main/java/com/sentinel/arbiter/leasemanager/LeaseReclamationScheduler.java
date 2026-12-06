package com.sentinel.arbiter.leasemanager;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Periodically sweeps expired active leases into conservative EXPIRED_UNCERTAIN accounting. */
@Component
public class LeaseReclamationScheduler {

  private final LeaseManagerService leaseManagerService;

  public LeaseReclamationScheduler(LeaseManagerService leaseManagerService) {
    this.leaseManagerService = leaseManagerService;
  }

  @Scheduled(fixedDelayString = "${sentinel.lease.reclamation-interval-ms:5000}")
  public void reclaim() {
    leaseManagerService.reclaimExpiredLeases();
  }
}
