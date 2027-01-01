package io.masar.order.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration
public class ClockConfig {

    /** Injected wherever a timestamp is taken, so tests can pin time. */
    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }
}
