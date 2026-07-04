package main

import (
	"context"
	"fmt"
	"kafka/internal/kafka"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	seeds := []string{":9092"}

	prod, err := kafka.NewProducer(kgo.SeedBrokers(seeds...))
	if err != nil {
		panic(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for {
		fmt.Println("1 - create task")
		fmt.Println("2 - produce message")
		fmt.Println("0 - exit")

		var choise int
		fmt.Scan(&choise)

		switch choise {
		case 1:
			fmt.Print("topic: ")
			var topic string
			fmt.Scan(&topic)
			fmt.Println()

			if err := prod.CreateTopic(ctx, topic); err != nil {
				fmt.Println(err)
			} else {
				fmt.Println("topic created")
			}
		case 2:
			fmt.Print("topic: ")
			var topic string
			fmt.Scan(&topic)

			fmt.Print("msg: ")
			var msg string
			fmt.Scan(&msg)

			if err := prod.ProduceMessage(ctx, topic, msg); err != nil {
				fmt.Println(err)
			} else {
				fmt.Println("msg produced")
			}
		case 0:
			return
		default:
			fmt.Println("invalid choise")
		}
	}
}
