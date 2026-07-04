package main

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	seeds := []string{":9092"}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(seeds...),
		kgo.ConsumerGroup("group"),
		kgo.ConsumeTopics("test"),
	)
	if err != nil {
		panic(err)
	}
	defer cl.Close()

	for {
		fethes := cl.PollFetches(context.Background())
		if errs := fethes.Errors(); len(errs) > 0 {
			panic(fmt.Sprint(errs))
		}

		iter := fethes.RecordIter()
		for !iter.Done() {
			record := iter.Next()
			fmt.Println(string(record.Value))
		}
	}
}
