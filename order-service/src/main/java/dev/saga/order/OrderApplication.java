package dev.saga.order;

import java.time.Clock;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication(scanBasePackages = {"dev.saga.order", "dev.saga.common"})
@EnableScheduling
public class OrderApplication {
    public static void main(String[] args) {
        builder().run(args);
    }

    /** Each service has its own config name, so all four can run in one JVM (e2e-tests). */
    public static org.springframework.boot.builder.SpringApplicationBuilder builder() {
        return new org.springframework.boot.builder.SpringApplicationBuilder(OrderApplication.class)
                .properties("spring.config.name=order-service");
    }

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
}
