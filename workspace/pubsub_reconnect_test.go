package redis

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestPubSubReconnectUnderLoad(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rdb := NewClient(&Options{
		Addr: "localhost:6379",
	})
	defer rdb.Close()

	// Test connection
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skip("Redis server not available: ", err)
	}

	topic := "test_reconnect_load"
	pubsub := rdb.Subscribe(ctx, topic)
	defer pubsub.Close()

	ch := pubsub.Channel()

	// Start publishing in a background goroutine
	stopPub := make(chan struct{})
	var pubWg sync.WaitGroup
	pubWg.Add(1)
	go func() {
		defer pubWg.Done()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopPub:
				return
			case <-ticker.C:
				_ = rdb.Publish(ctx, topic, "payload").Err()
			}
		}
	}()

	// Consume some messages first
	for i := 0; i < 5; i++ {
		select {
		case msg := <-ch:
			if msg.Payload != "payload" {
				t.Errorf("unexpected payload: %s", msg.Payload)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for initial messages")
		}
	}

	// Force close the connection to trigger reconnect
	pubsub.mu.Lock()
	cn := pubsub.cn
	pubsub.mu.Unlock()
	if cn == nil {
		t.Fatal("connection is nil")
	}
	if err := cn.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify that we continue to receive messages after reconnect
	for i := 0; i < 10; i++ {
		select {
		case msg := <-ch:
			if msg.Payload != "payload" {
				t.Errorf("unexpected payload: %s", msg.Payload)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for messages after reconnect")
		}
	}

	close(stopPub)
	pubWg.Wait()
}
