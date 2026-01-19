package com.cbs.scheduler_batch_eod.controllers;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@Slf4j
@RestController
@RequestMapping("/producer")
public class ProducerController {

  @Autowired
  private KafkaTemplate<String, String> template;

  @PostMapping("/send")
  public ResponseEntity<String> sendMessage(@RequestBody String message) {
    template.send("input-topic", message);
    return ResponseEntity.status(HttpStatus.OK).body(String.format("Message sent : %s", message));
  }


  @PostMapping("/send-with-key")
  public ResponseEntity<String> sendMessageWithKey(
      @RequestParam String key,
      @RequestBody String message
  ) {
    template.send("input-topic", key, message);
    log.info("Message send with key '{}'  value : {}", key, message);
    return ResponseEntity.status(HttpStatus.OK).body(String.format("Message send with key %s, %s", key, message));
  }

  @PostMapping("/send-batch")
  public ResponseEntity<String> sendBatch(@RequestBody List<String> messages) {
    messages.forEach(msg -> template.send("input-topic", msg));
    log.info("Batch of {} messages sent", messages.size());
    return ResponseEntity.status(HttpStatus.OK).body(String.format("Send %d messages", messages.size()));

  }
}
