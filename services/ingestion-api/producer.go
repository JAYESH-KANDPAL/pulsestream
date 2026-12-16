package main

import (
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/IBM/sarama"
)

// KafkaProducer wraps sarama.AsyncProducer with non-blocking delivery tracking
// and graceful channel draining.
type KafkaProducer struct {
	producer  sarama.AsyncProducer
	topic     string
	wg        sync.WaitGroup
	published atomic.Uint64
	failed    atomic.Uint64
	closed    atomic.Bool
}

// NewKafkaProducer initializes an asynchronous Kafka producer configured for
// high-throughput batched ingestion.
func NewKafkaProducer(brokers []string, topic string) (*KafkaProducer, error) {
	cfg := sarama.NewConfig()
	cfg.Producer.RequiredAcks = sarama.WaitForLocal
	cfg.Producer.Compression = sarama.CompressionSnappy
	cfg.Producer.Flush.Frequency = 10 * time.Millisecond
	cfg.Producer.Flush.Messages = 100
	cfg.Producer.Retry.Max = 3
	cfg.Producer.Return.Successes = true
	cfg.Producer.Return.Errors = true

	asyncProducer, err := sarama.NewAsyncProducer(brokers, cfg)
	if err != nil {
		return nil, err
	}

	kp := &KafkaProducer{
		producer: asyncProducer,
		topic:    topic,
	}

	// Drain Successes and Errors in dedicated goroutines so the producer's
	// internal output channels never back up and stall Input().
	kp.wg.Add(2)
	go kp.trackSuccesses()
	go kp.trackErrors()

	return kp, nil
}

func (kp *KafkaProducer) trackSuccesses() {
	defer kp.wg.Done()
	for range kp.producer.Successes() {
		kp.published.Add(1)
	}
}

func (kp *KafkaProducer) trackErrors() {
	defer kp.wg.Done()
	for err := range kp.producer.Errors() {
		kp.failed.Add(1)
		log.Printf("[producer] delivery error topic=%s key=%v err=%v",
			err.Msg.Topic, err.Msg.Key, err.Err)
	}
}

// Enqueue submits a validated log payload to the async producer's input channel.
// Keying by serviceName preserves per-service ordering within a Kafka partition.
func (kp *KafkaProducer) Enqueue(serviceName string, payload []byte) bool {
	if kp.closed.Load() {
		return false
	}

	msg := &sarama.ProducerMessage{
		Topic:     kp.topic,
		Key:       sarama.StringEncoder(serviceName),
		Value:     sarama.ByteEncoder(payload),
		Timestamp: time.Now().UTC(),
	}

	select {
	case kp.producer.Input() <- msg:
		return true
	default:
		// Backpressure: input channel buffer is full; let the caller shed load with 503.
		return false
	}
}

// Stats returns total published and failed message counts.
func (kp *KafkaProducer) Stats() (published uint64, failed uint64) {
	return kp.published.Load(), kp.failed.Load()
}

// Close triggers an asynchronous close and waits for all buffered messages
// and tracking goroutines to finish draining.
func (kp *KafkaProducer) Close() {
	kp.closed.Store(true)
	kp.producer.AsyncClose()
	kp.wg.Wait()
}
