package dev.saga.order;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.saga.common.contracts.Messages.*;
import dev.saga.common.contracts.Topics;
import dev.saga.common.messaging.Inbox;
import dev.saga.common.messaging.Incoming;
import dev.saga.common.messaging.PoisonMessage;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionOperations;

/** Replies from inventory and payment -> one tx { inbox dedupe + saga step + next command in the outbox }. */
@Component
public class ReplyListener {
    static final String CONSUMER = "order-service";

    private final SagaOrchestrator saga;
    private final Inbox inbox;
    private final TransactionOperations tx;
    private final ObjectMapper json;
    final AtomicLong handled = new AtomicLong(), duplicates = new AtomicLong();

    public ReplyListener(SagaOrchestrator saga, Inbox inbox, TransactionOperations tx, ObjectMapper json) {
        this.saga = saga;
        this.inbox = inbox;
        this.tx = tx;
        this.json = json;
    }

    @KafkaListener(topics = {Topics.INVENTORY_EVENTS, Topics.PAYMENT_EVENTS}, groupId = CONSUMER)
    public void on(ConsumerRecord<String, String> record) {
        Incoming in = Incoming.of(record);
        Object event = switch (in.type()) {
            case "StockReserved" -> in.as(json, StockReserved.class);
            case "StockRejected" -> in.as(json, StockRejected.class);
            case "StockReleased" -> in.as(json, StockReleased.class);
            case "PaymentAuthorized" -> in.as(json, PaymentAuthorized.class);
            case "PaymentDeclined" -> in.as(json, PaymentDeclined.class);
            case "PaymentRefunded" -> in.as(json, PaymentRefunded.class);
            default -> throw new PoisonMessage("order-service cannot handle " + in.type());
        };
        tx.executeWithoutResult(s -> {
            if (!inbox.firstTime(CONSUMER, in.messageId())) {
                duplicates.incrementAndGet();
                return;
            }
            saga.on(event);
            handled.incrementAndGet();
        });
    }
}
