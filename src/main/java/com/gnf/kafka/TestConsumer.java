package com.gnf.kafka;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.LoggerFactory;

import com.gnf.kafka.model.Employee;
import com.gnf.kafka.tools.JSONDeserializer;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;

public class TestConsumer {
  public static void main(String[] args) {
    Logger root = (Logger) LoggerFactory.getLogger("org.apache.kafka");
    root.setLevel(Level.WARN); // Only shows Warnings and Errors

    Properties props = new Properties();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "192.168.161.146:9092");
    props.put(ConsumerConfig.GROUP_ID_CONFIG, "java-consumer-group");
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
//    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JSONDeserializer.class.getName());
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    props.put(ProducerConfig.ENABLE_METRICS_PUSH_CONFIG, false);

//    try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
//      consumer.subscribe(Collections.singletonList("gnftest"));
//
//      System.out.println("Waiting for messages...");
//      while (true) {
//        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
//        for (ConsumerRecord<String, String> record : records) {
//          System.out.printf("Received: key = %s, value = %s%n", record.key(), record.value());
//        }
//      }
//    } catch (Exception e) {
//    }
    JSONDeserializer<Employee> employeeDeserializer = new JSONDeserializer<Employee>(Employee.class);
    try (KafkaConsumer<String, Employee> consumer = new KafkaConsumer<>(props,new StringDeserializer(),employeeDeserializer)) {
      consumer.subscribe(Collections.singletonList("gnftest"));

      System.out.println("Waiting for messages...");
      while (true) {
        ConsumerRecords<String, Employee> records = consumer.poll(Duration.ofMillis(100));
        for (ConsumerRecord<String, Employee> record : records) {
          System.out.printf("Received: key = %s, value = %s%n", record.key(), record.value());
        }
      }
    } catch (Exception e) {
      e.printStackTrace();
    }
  }
}
