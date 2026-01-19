package com.cbs.scheduler_batch_eod.controllers;

import com.cbs.scheduler_batch_eod.components.WordCountProcessor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StoreQueryParameters;
import org.apache.kafka.streams.errors.InvalidStateStoreException;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashMap;
import java.util.Map;

@RestController
@Slf4j
public class KafkaStreamController {

  @Autowired
  private WordCountProcessor processor;


  @GetMapping("/count/{word}")
  public ResponseEntity<?> getWordCount(@PathVariable String word) {
    try {
      StreamsBuilderFactoryBean factoryBean = processor.getFactoryBean();
      KafkaStreams kafkaStreams = factoryBean.getKafkaStreams();

      if (kafkaStreams == null) {
        return ResponseEntity.status(503)
            .body("Kafka Streams not ready");
      }

      ReadOnlyKeyValueStore<String, Long> counts = kafkaStreams.store(
          StoreQueryParameters.fromNameAndType("counts", QueryableStoreTypes.keyValueStore())
      );

      Long count = counts.get(word.toLowerCase());

      if (count == null) {
        return ResponseEntity.ok(0L);
      }

      return ResponseEntity.status(200).body(count);

    } catch (InvalidStateStoreException e) {
      log.error("State store not available :{}", e.getMessage());
      return ResponseEntity.status(503)
          .body("State store not available : " + e.getMessage());
    } catch (Exception ex) {
      log.error("Error retrieving word count {}", ex.getMessage());
      return ResponseEntity.status(500)
          .body("Error: " + ex.getMessage());
    }

  }


  @GetMapping("/all")
  public ResponseEntity<?> getAllWordCounts() {
    try {
      StreamsBuilderFactoryBean factoryBean = processor.getFactoryBean();
      KafkaStreams streams = factoryBean.getKafkaStreams();

      if (streams == null) {
        return ResponseEntity.status(503).body("Kafka Streams not ready");
      }

      ReadOnlyKeyValueStore<String, Long> counts = streams.store(
          StoreQueryParameters.fromNameAndType("counts", QueryableStoreTypes.keyValueStore())
      );

      Map<String, Long> allCounts = new HashMap<>();
      KeyValueIterator<String, Long> iterator = counts.all();

      while (iterator.hasNext()) {
        KeyValue<String, Long> entry = iterator.next();
        allCounts.put(entry.key, entry.value);


      }
      log.info(allCounts.toString());

      iterator.close();

      return ResponseEntity.status(200).body(allCounts);
    } catch (Exception e) {
      log.error("Error retrieving all word counts, {}", e.getMessage());
      return ResponseEntity.status(500).body("Error: " + e.getMessage());
    }
  }

  @GetMapping("/health")
  public ResponseEntity<String> getHealth() {
    StreamsBuilderFactoryBean factoryBean = processor.getFactoryBean();
    KafkaStreams streams = factoryBean.getKafkaStreams();
    if (streams != null) {
      return ResponseEntity.status(200).body("Kafka Streams State : " + streams.state());
    }
    return ResponseEntity.status(503).body("Kafka Streams not initialized");
  }
}
