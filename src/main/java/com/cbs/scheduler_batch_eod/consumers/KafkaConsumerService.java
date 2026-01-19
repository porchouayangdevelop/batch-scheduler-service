package com.cbs.scheduler_batch_eod.consumers;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.Date;

@Service
@Slf4j
public class KafkaConsumerService {

  @KafkaListener(topics = "input-topic", groupId = "word-count-group")
  public void consumeInputMessage(String message) {
    log.info("===> Consumed from input-topic : {}", message);
  }


  @KafkaListener(topics = "output-topic", groupId = "word-count-group")
  public void consumeOutputMessage(ConsumerRecord<String, Long> record) {
    log.info("===> Word count Result - Word: {}, Count: {}", record.key(), record.value());
  }

  @KafkaListener(topics = "input-topic", groupId = "word-count-group-detailed")
  public void consumeWithMetadata(ConsumerRecord<String, Long> record) {
    log.info("===> Detailed Message:");
    log.info("  topic: {}", record.topic());
    log.info("  Partition :{}", record.partition());
    log.info("  Offset: {}", record.offset());
    log.info("  Key : {}", record.key());
    log.info("  Value: {}", record.value());
    log.info("  Timestamp: {}", new Date(record.timestamp()));
  }
}
