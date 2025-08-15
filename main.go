package main

/*
context – Allows you to pass deadlines, cancellation signals, or other request-scoped values through your program.
fmt – For printing and formatting output.
log – For logging messages and errors.
github.com/segmentio/kafka-go – Kafka client library for Go.
*/

import (
	"context"
	"fmt"
	"log"

	"github.com/segmentio/kafka-go"
)

func main() {
	/*
		Creates a Kafka consumer (reader) with the specified configuration:
		Brokers – Kafka broker addresses (here, a single broker localhost:9092).
		GroupID – Consumer group ID (my-group). All consumers in the same group share the work of reading partitions.
		Topic – Name of the Kafka topic to read from (test-topic).
	*/
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{"localhost:9092"},
		GroupID: "my-group1",
		Topic:   "test-topic",
	})
	defer reader.Close()

	// Infinite loop — the consumer continuously polls Kafka for new messages.
	for {
		/*
			ReadMessage blocks until a new message is available, then returns it.
			context.Background() is the base context (no timeout/cancellation).
			Returns:
			msg – The Kafka message (Key, Value, Offset, etc.).
			err – Any error that happened while reading.
		*/
		msg, err := reader.ReadMessage(context.Background())

		if err != nil {
			log.Fatalf("could not read message: %v", err)
		}

		//Offset – The offset position in the partition (helps track ordering).
		fmt.Printf("Consumed : KEY %s value =%s offset = %d\n", msg.Key, msg.Value, msg.Offset)
	}

}
