package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	nc := must(nats.Connect(os.Args[1], nats.NoReconnect()))
	defer nc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	sub := must(nc.QueueSubscribeSync("go.*", "workers"))
	defer sub.Unsubscribe()
	check(nc.Publish("go.test", []byte("wire")))
	if string(must(sub.NextMsg(time.Second)).Data) != "wire" {
		panic("Core payload mismatch")
	}
	js := must(jetstream.New(nc))
	stream := must(js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{Name: "ORDERS", Subjects: []string{"order.>"}, Storage: jetstream.FileStorage, AllowDirect: true}))
	c := must(stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "processing", FilterSubject: "order.*", AckPolicy: jetstream.AckExplicitPolicy}))
	data := []byte{0, 255, 13, 10, 47}
	msg := nats.NewMsg("order.new")
	msg.Data = data
	msg.Header.Add("Color", "green")
	pub := must(js.PublishMsg(ctx, msg, jetstream.WithMsgID("item1")))
	if pub.Sequence != 1 || !must(js.PublishMsg(ctx, msg, jetstream.WithMsgID("item1"))).Duplicate {
		panic("Unexpected PubAck")
	}
	stored := must(stream.GetMsg(ctx, pub.Sequence))
	if !bytes.Equal(stored.Data, data) || stored.Header.Get("Color") != "green" {
		panic("Direct read mismatch")
	}
	first := must(c.Next(jetstream.FetchMaxWait(2 * time.Second)))
	check(first.NakWithDelay(50 * time.Millisecond))
	retry := must(c.Next(jetstream.FetchMaxWait(2 * time.Second)))
	md := must(retry.Metadata())
	if md.NumDelivered != 2 || md.Sequence.Stream != 1 || retry.Subject() != "order.new" || !bytes.Equal(retry.Data(), data) {
		panic("Redelivery mismatch")
	}
	check(retry.DoubleAck(ctx))
	if must(c.Info(ctx)).AckFloor.Stream != 1 {
		panic("Missing acknowledgment")
	}
	fmt.Println("Go client passed Core messaging, stream creation, deduplication, direct read, retry and confirmed ack")
}
