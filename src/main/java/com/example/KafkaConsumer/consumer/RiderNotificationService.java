package com.example.KafkaConsumer.consumer;

import com.example.KafkaConsumer.model.DriverLocation;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class RiderNotificationService {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @KafkaListener(topics = "${kafka.topic.driver-location}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(ConsumerRecord <String, String> record){

        try{

            String key = record.key();
            String value = record.value();

            DriverLocation driverLocation = objectMapper.readValue(value, DriverLocation.class);

            System.out.println("DRIVER LOCATION UPDATES : " + driverLocation.getDriverId());

            System.out.println("LATITUDE : " + driverLocation.getLatitude());
            System.out.println("LONGITUDE : " + driverLocation.getLongitude());

            System.out.println("TIMESTAMP : " + driverLocation.getTimestamp());


        } catch(Exception e){
            System.out.println("Exception occured");
            e.printStackTrace();
        }
    }

    private void notifyUser(DriverLocation location){

        // update the users with new updated driver location
    }
}
