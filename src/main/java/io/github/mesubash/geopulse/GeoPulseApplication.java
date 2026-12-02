package io.github.mesubash.geopulse;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableScheduling
@SpringBootApplication
public class GeoPulseApplication {

    public static void main(String[] args) {
        SpringApplication.run(GeoPulseApplication.class, args);
    }

}
