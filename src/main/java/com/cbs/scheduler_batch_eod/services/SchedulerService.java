package com.cbs.scheduler_batch_eod.services;


import com.cbs.scheduler_batch_eod.models.BatchData;
import com.cbs.scheduler_batch_eod.models.Job;
import com.cbs.scheduler_batch_eod.repository.BatRepository;
import com.cbs.scheduler_batch_eod.repository.JobRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

@Service
@Slf4j
public class SchedulerService {

  private int counter = 0;

  @Autowired
  private BatRepository repository;

  @Autowired
  private JobRepository jobRepository;


  @Scheduled(cron = "0 0 6 * * ?")
  public void LoadDataEvery3Seconds() throws JsonProcessingException {
    counter++;
    List<BatchData> listArr = new ArrayList<>();

    ObjectMapper mapper = new ObjectMapper();

    listArr = repository.getBatches();

    String jsonStr = mapper.writeValueAsString(listArr);

    log.info("data: {}", jsonStr);

  }

  @Scheduled(cron = "0 0 6 * * ?")
  public void LoadJobDataEvery3Seconds() throws JsonProcessingException {
    counter++;
    List<Job> listArr = new ArrayList<>();

    ObjectMapper mapper = new ObjectMapper();

    listArr = jobRepository.getJobs();
    String jsonStr = mapper.writeValueAsString(listArr);

    log.info("load job data : {}", listArr);
  }
}
