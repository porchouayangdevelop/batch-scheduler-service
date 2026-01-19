package com.cbs.scheduler_batch_eod.components;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.KeyValueStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.stereotype.Component;

import java.util.Arrays;

@Slf4j
@Component
public class WordCountProcessor {

  private static final Serde<String> STRING_SERDE = Serdes.String();

  @Autowired
  private StreamsBuilderFactoryBean factoryBean;


  @Bean
  public KStream<String, String> kStream(StreamsBuilder streamsBuilder) {
    KStream<String, String> stream = streamsBuilder.stream("input-topic");

    stream.flatMapValues(value -> Arrays.asList(value.toLowerCase().split("\\W+")))
        .groupBy((key, word) -> word)
        .count(Materialized.<String, Long, KeyValueStore<Bytes, byte[]>>as("counts")
            .withKeySerde(Serdes.String())
            .withValueSerde(Serdes.Long())
        )
        .toStream()
        .to("output-topic", Produced.with(Serdes.String(), Serdes.Long()));

    log.info("Word count stream topology created");
    return stream;
  }

  public StreamsBuilderFactoryBean getFactoryBean() {
    return factoryBean;
  }

//  @Autowired
//  void buildPipeline(StreamsBuilder streamsBuilder) {
//    KStream<String, String> messageStream = streamsBuilder
//        .stream("input-topic", Consumed.with(STRING_SERDE, STRING_SERDE));
//
//    KTable<String, Long> wordCount = messageStream
//        .mapValues((ValueMapper<String, String>) String::toLowerCase)
//        .flatMapValues(value -> Arrays.asList(value.split("\\W+")))
//        .groupBy((key, word) -> word, Grouped.with(STRING_SERDE, STRING_SERDE))
//        .count(Materialized.as("counts"));
//
//    wordCount.toStream().to("output-topic");
//  }
}
