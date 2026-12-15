package dev.saga.common.web;

import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.CorsRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

/** The demo UI (served by order-service) reads the other services' APIs directly. Local demo only. */
@Configuration
public class DemoCors implements WebMvcConfigurer {
    @Override
    public void addCorsMappings(CorsRegistry registry) {
        registry.addMapping("/api/**").allowedOriginPatterns("http://localhost:*", "http://127.0.0.1:*")
                .allowedMethods("GET", "POST", "PUT");
        registry.addMapping("/actuator/**").allowedOriginPatterns("http://localhost:*", "http://127.0.0.1:*");
    }
}
