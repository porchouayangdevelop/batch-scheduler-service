package com.cbs.scheduler_batch_eod.producers;

import com.cbs.scheduler_batch_eod.repository.BatRepository;
import com.cbs.scheduler_batch_eod.services.BatchDataService;
import com.cbs.scheduler_batch_eod.services.StoreService;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.sql.SQLException;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;

@Service
@Slf4j
public class EodBatchProducer {

  @Autowired
  private KafkaTemplate<String, String> kafkaTemplate;

  @Autowired
  private BatRepository batRepository;

  @Autowired
  private BatchDataService batchDataService;

  @Autowired
  private StoreService storeService;

  @Autowired
  private ObjectMapper objectMapper;


  @Scheduled(cron = "0 0 23 * * ?")
  public void streamDailyEodBatch() {
    String todayDate = LocalDate.now().format(DateTimeFormatter.ofPattern("yyyyMMdd"));
    streamEodBatchByDate(todayDate);
  }

  public void streamEodBatchByDate(String todayDate) {
    try {
      log.info("Starting EOD batch streaming for date : {}", todayDate);

      // step 1: get data
      List<Map<String, Object>> batchData = batchDataService.getEodBatchData(todayDate);

      if (batchData.isEmpty()) {
        log.warn("No EOD batch records found for date :{}", todayDate);
        return;
      }

      log.info("{Found {} EOD batch records to stream", batchData.size());

      for (Map<String, Object> rows : batchData) {


        String message = objectMapper.writeValueAsString(rows);

        log.info("Results: {}",rows);
        kafkaTemplate.send("eod-batch-topic", (String) rows.get("bat_num"), message);

        // save to store database
        storeService.storeToDatabase(rows);

        log.info("processed EOD batch: {} - Module: {}, status: {}",
            rows.get("bat_num"),
            rows.get("module"),
            rows.get("status")
        );
      }

      log.info("Successfully streamed {} EOD batch records", batchData.size());
    } catch (JsonProcessingException e) {
      log.error("Error streaming batch eod data for date {}: {}", todayDate, e.getMessage());
    } catch (SQLException e) {
      throw new RuntimeException(e);
    }
  }


  @Scheduled(fixedRate = 3600000) // Every 1 hour
  public void checkTodayEodProgress() {
    String todayDate = LocalDate.now().format(DateTimeFormatter.ofPattern("yyyyMMdd"));
    streamEodBatchByDate(todayDate);
  }
}
