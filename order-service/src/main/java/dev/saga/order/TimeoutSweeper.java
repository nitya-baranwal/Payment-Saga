package dev.saga.order;

import java.time.Clock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionOperations;

/** Every second: sagas stuck waiting for a reply past their deadline start compensating. Safe on every replica (CAS). */
@Component
public class TimeoutSweeper {
    private static final Logger log = LoggerFactory.getLogger(TimeoutSweeper.class);
    private final OrderRepository orders;
    private final SagaOrchestrator saga;
    private final TransactionOperations tx;
    private final Clock clock;

    public TimeoutSweeper(OrderRepository orders, SagaOrchestrator saga, TransactionOperations tx, Clock clock) {
        this.orders = orders;
        this.saga = saga;
        this.tx = tx;
        this.clock = clock;
    }

    @Scheduled(fixedDelayString = "${saga.timeouts.sweep:PT1S}")
    public void sweep() {
        try {
            for (OrderRepository.Due d : orders.overdue(clock.instant(), 200)) {
                Boolean moved = tx.execute(s -> saga.timeout(d.id(), d.status()));
                if (Boolean.TRUE.equals(moved)) log.warn("Order {} timed out in {}: compensating", d.id(), d.status());
            }
        } catch (RuntimeException e) {
            log.warn("Timeout sweep failed, retrying next tick: {}", e.toString());
        }
    }
}
