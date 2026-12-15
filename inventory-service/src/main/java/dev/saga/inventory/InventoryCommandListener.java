package dev.saga.inventory;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.saga.common.contracts.Messages.ReleaseStock;
import dev.saga.common.contracts.Messages.ReserveStock;
import dev.saga.common.contracts.Topics;
import dev.saga.common.messaging.Inbox;
import dev.saga.common.messaging.Incoming;
import dev.saga.common.messaging.PoisonMessage;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionOperations;

/** inventory.commands -> one DB transaction { inbox dedupe + stock change + outbox reply }. */
@Component
public class InventoryCommandListener {
    static final String CONSUMER = "inventory-service";

    private final StockService stock;
    private final Inbox inbox;
    private final TransactionOperations tx;
    private final ObjectMapper json;
    final AtomicLong handled = new AtomicLong(), duplicates = new AtomicLong();

    public InventoryCommandListener(StockService stock, Inbox inbox, TransactionOperations tx, ObjectMapper json) {
        this.stock = stock;
        this.inbox = inbox;
        this.tx = tx;
        this.json = json;
    }

    @KafkaListener(topics = Topics.INVENTORY_COMMANDS, groupId = CONSUMER)
    public void on(ConsumerRecord<String, String> record) {
        Incoming in = Incoming.of(record);
        tx.executeWithoutResult(s -> {
            if (!inbox.firstTime(CONSUMER, in.messageId())) {
                duplicates.incrementAndGet();
                return;
            }
            switch (in.type()) {
                case "ReserveStock" -> stock.reserve(in.as(json, ReserveStock.class));
                case "ReleaseStock" -> stock.release(in.as(json, ReleaseStock.class));
                default -> throw new PoisonMessage("inventory-service cannot handle " + in.type());
            }
            handled.incrementAndGet();
        });
    }
}
