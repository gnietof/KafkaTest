package com.gnf.kafka.tools;

import org.apache.kafka.common.serialization.Deserializer;

import com.fasterxml.jackson.databind.ObjectMapper;

public class JSONDeserializer<T> implements Deserializer<T> {
  private final ObjectMapper objectMapper = new ObjectMapper();
  private Class<T> tClass;

  public JSONDeserializer(Class<T> tClass) {
    this.tClass = tClass;
  }

  @Override
  public T deserialize(String topic, byte[] data) {
    if (data == null) {
      return null;
    }
    try {
      return objectMapper.readValue(data, tClass);
    } catch (Exception e) {
      throw new RuntimeException("Error deserializing JSON to POJO", e);
    }
  }
}