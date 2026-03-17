package com.gnf.kafka;

import java.util.Properties;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.LoggerFactory;

import com.gnf.kafka.model.Employee;
import com.gnf.kafka.tools.JSONSerializer;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;

public class TestProducer {
  public static void main(String[] args) {
    Logger root = (Logger) LoggerFactory.getLogger("org.apache.kafka");
    root.setLevel(Level.WARN); // Only shows Warnings and Errors

    Properties props = new Properties();
    // Use "localhost:9092" if running code on the same VM as Docker
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "192.168.161.146:9092");
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
//    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JSONSerializer.class.getName());
    props.put(ProducerConfig.ENABLE_METRICS_PUSH_CONFIG, false);

    KafkaProducer<String, Employee> producer = new KafkaProducer<>(props);

//    Date now = new Date();
//    ProducerRecord<String, String> record = new ProducerRecord<>("gnftest", "key-1",
//        "Hello from Java at "+now+"!");
    Employee employee = new Employee();
    employee.setId("024067838");
    employee.setSurname("Nieto Fernandez");
    employee.setName("Genaro");
    ProducerRecord<String, Employee> record = new ProducerRecord<>("gnftest", employee.getId(),employee);

    producer.send(record, (metadata, exception) -> {
      if (exception == null) {
        System.out.println("Sent to topic:" + metadata.topic() + " offset:" + metadata.offset());
      } else {
        exception.printStackTrace();
      }
    });

    producer.flush();
    producer.close();
  }
}