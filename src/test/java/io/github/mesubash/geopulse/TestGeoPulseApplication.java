package io.github.mesubash.geopulse;

import org.springframework.boot.SpringApplication;

public class TestGeoPulseApplication {

    public static void main(String[] args) {
        SpringApplication.from(GeoPulseApplication::main).with(TestcontainersConfiguration.class).run(args);
    }

}
