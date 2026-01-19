package com.cbs.scheduler_batch_eod;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@EnableScheduling
@SpringBootApplication
public class SchedulerBatchEodApplication {

	public static void main(String[] args) {
		SpringApplication.run(SchedulerBatchEodApplication.class, args);
	}

}
