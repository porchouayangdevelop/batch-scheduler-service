package com.cbs.scheduler_batch_eod.controllers;


import com.cbs.scheduler_batch_eod.producers.EodBatchProducer;
import com.cbs.scheduler_batch_eod.services.BatchDataService;
import com.cbs.scheduler_batch_eod.services.StoreService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;

@RestController
@CrossOrigin(origins = "*")
@RequestMapping(value = "/eod")
public class EodBatchController {


  @Autowired
  private BatchDataService batchDataService;

  @Autowired
  private StoreService storeService;

  @Autowired
  private EodBatchProducer producer;


  @RequestMapping(value = "/batches/{date}")
  public ResponseEntity<List<Map<String, Object>>> getBatchesData(@PathVariable String date) throws SQLException {
    List<Map<String, Object>> data = batchDataService.getEodBatchData(date);
    return ResponseEntity.status(HttpStatus.OK).body(data);
  }


  @RequestMapping(value = "/store/batches")
  public ResponseEntity<List<Map<String, Object>>> getBatchesFromStore() {
    List<Map<String, Object>> data = storeService.getAllFromStore();
    return ResponseEntity.status(HttpStatus.OK).body(data);
  }

  @RequestMapping(value = "/process/{data}")
  public ResponseEntity<String> triggerProcess(@PathVariable String date) {
    producer.streamEodBatchByDate(date);
    return ResponseEntity.status(HttpStatus.OK).body(String.format("EOD batch processing triggered for date : %", date));
  }
}
