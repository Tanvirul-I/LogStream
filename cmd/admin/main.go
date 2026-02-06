package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "create-topic":
		createTopic(os.Args[2:])
	case "list-topics":
		listTopics(os.Args[2:])
	case "describe-partitions":
		describePartitions(os.Args[2:])
	default:
		usage()
		os.Exit(1)
	}
}

func usage() {
	fmt.Println("Usage:")
	fmt.Println("  admin create-topic --name <topic> --partitions <n> [--addr http://localhost:8081]")
	fmt.Println("  admin list-topics [--addr http://localhost:8081]")
	fmt.Println("  admin describe-partitions --name <topic> [--addr http://localhost:8081]")
}

func createTopic(args []string) {
	flags := flag.NewFlagSet("create-topic", flag.ExitOnError)
	name := flags.String("name", "", "topic name")
	partitions := flags.Int("partitions", 1, "partition count")
	addr := flags.String("addr", "http://localhost:8081", "admin address")
	_ = flags.Parse(args)

	payload := map[string]any{
		"name":       *name,
		"partitions": *partitions,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		exitWithError(err)
	}
	resp, err := http.Post(fmt.Sprintf("%s/topics", *addr), "application/json", bytes.NewReader(data))
	if err != nil {
		exitWithError(err)
	}
	defer resp.Body.Close()
	printResponse(resp)
}

func listTopics(args []string) {
	flags := flag.NewFlagSet("list-topics", flag.ExitOnError)
	addr := flags.String("addr", "http://localhost:8081", "admin address")
	_ = flags.Parse(args)

	resp, err := http.Get(fmt.Sprintf("%s/topics", *addr))
	if err != nil {
		exitWithError(err)
	}
	defer resp.Body.Close()
	printResponse(resp)
}

func describePartitions(args []string) {
	flags := flag.NewFlagSet("describe-partitions", flag.ExitOnError)
	name := flags.String("name", "", "topic name")
	addr := flags.String("addr", "http://localhost:8081", "admin address")
	_ = flags.Parse(args)

	if *name == "" {
		exitWithError(fmt.Errorf("--name is required"))
	}
	resp, err := http.Get(fmt.Sprintf("%s/topics/%s", *addr, *name))
	if err != nil {
		exitWithError(err)
	}
	defer resp.Body.Close()
	printResponse(resp)
}

func printResponse(resp *http.Response) {
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		exitWithError(err)
	}
	fmt.Printf("%s\n", string(body))
	if resp.StatusCode >= http.StatusBadRequest {
		os.Exit(1)
	}
}

func exitWithError(err error) {
	fmt.Fprintf(os.Stderr, "error: %v\n", err)
	os.Exit(1)
}
