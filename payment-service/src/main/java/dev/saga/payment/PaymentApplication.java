package dev.saga.payment;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication(scanBasePackages = {"dev.saga.payment", "dev.saga.common"})
@EnableScheduling
public class PaymentApplication {
    public static void main(String[] args) {
        builder().run(args);
    }

    /** Each service has its own config name, so all four can run in one JVM (e2e-tests). */
    public static org.springframework.boot.builder.SpringApplicationBuilder builder() {
        return new org.springframework.boot.builder.SpringApplicationBuilder(PaymentApplication.class)
                .properties("spring.config.name=payment-service");
    }
}
