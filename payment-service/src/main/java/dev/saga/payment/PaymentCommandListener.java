package dev.saga.payment;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.saga.common.contracts.Messages.AuthorizePayment;
import dev.saga.common.contracts.Messages.RefundPayment;
import dev.saga.common.contracts.Messages.VoidAtBank;
import dev.saga.common.contracts.Topics;
import dev.saga.common.messaging.Incoming;
import dev.saga.common.messaging.PoisonMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentCommandListener {
    private final PaymentService payments;
    private final ObjectMapper json;

    public PaymentCommandListener(PaymentService payments, ObjectMapper json) {
        this.payments = payments;
        this.json = json;
    }

    @KafkaListener(topics = Topics.PAYMENT_COMMANDS, groupId = PaymentService.CONSUMER)
    public void on(ConsumerRecord<String, String> record) {
        Incoming in = Incoming.of(record);
        switch (in.type()) {
            case "AuthorizePayment" -> payments.authorize(in.messageId(), in.as(json, AuthorizePayment.class));
            case "RefundPayment" -> payments.refund(in.messageId(), in.as(json, RefundPayment.class));
            default -> throw new PoisonMessage("payment-service cannot handle " + in.type());
        }
    }

    /** Voids are retried (blocking, with backoff) until the bank confirms; separate group and topic. */
    @KafkaListener(topics = Topics.PAYMENT_VOIDS, groupId = PaymentService.CONSUMER + "-voids")
    public void onVoid(ConsumerRecord<String, String> record) {
        Incoming in = Incoming.of(record);
        if (!"VoidAtBank".equals(in.type())) throw new PoisonMessage("payment.voids cannot carry " + in.type());
        payments.voidAtBank(in.messageId(), in.as(json, VoidAtBank.class));
    }
}
