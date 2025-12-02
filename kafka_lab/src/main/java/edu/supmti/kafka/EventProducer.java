package edu.supmti.kafka;

import java.util.Properties;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

public class EventProducer {
    public static void main(String[] args) {

        // Vérifier que le topic est fourni comme argument
        if (args.length == 0) {
            System.out.println("Entrer le nom du topic");
            return;
        }

        String topicName = args[0]; // nom du topic fourni en paramètre

        // Configuration du producteur Kafka
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092"); // serveur Kafka
        props.put("acks", "all"); // acquittement
        props.put("retries", 0); // nombre de réessais
        props.put("batch.size", 16384); // taille du batch
        props.put("buffer.memory", 33554432); // mémoire totale pour le buffering
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

        // Création du producer avec try-with-resources pour fermer automatiquement
        try (Producer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < 10; i++) {
                producer.send(new ProducerRecord<>(topicName,
                        Integer.toString(i), Integer.toString(i)));
            }
            System.out.println("Messages envoyés avec succès au topic : " + topicName);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}

