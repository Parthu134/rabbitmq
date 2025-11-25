package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"strings"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Config struct {
	Host     string
	Port     string
	Username string
	Password string
	Vhost    string
	Exchange string
	ExType   string
}

func buildURL(cfg Config) string {
	return fmt.Sprintf("amqp://%s:%s@%s:%s/%s",
		cfg.Username,
		cfg.Password,
		cfg.Host,
		cfg.Port,
		strings.TrimPrefix(cfg.Vhost, "/"),
	)

}

func createVhost(cfg Config) error {
	// creating vhost using management api
	log.Printf("vhost %s does not exist, creating it", cfg.Vhost)
	mgmtURL := fmt.Sprintf("http://%s:15672/api/vhosts/%s", cfg.Host, strings.TrimPrefix(cfg.Vhost, "/"))
	req, err := http.NewRequest("PUT", mgmtURL, nil)
	if err != nil {
		return fmt.Errorf("failed to create: %v", err)
	}
	req.SetBasicAuth(cfg.Username, cfg.Password)
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to execute request: %v", err)
	}
	defer resp.Body.Close()

	log.Printf("Create vhost response status: %s", resp.Status)

	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("failed to create vhost, status code: %d", resp.StatusCode)
	}
	log.Printf("vhost %s created successfully", cfg.Vhost)
	
	return nil
}

func ensurevhost(cfg Config) error {
	url := buildURL(cfg)
	connection, err := amqp.Dial(url)
	if err == nil {
		connection.Close()
		log.Printf("Vhost %s already exists", cfg.Vhost)
	} else {
		createVhost(cfg)
	}
	return nil
}

func connectRabbitMQ(cfg Config) (*amqp.Connection, error) {
	url := buildURL(cfg)
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("failed to connect: %w", err)
	}
	log.Printf("connected to rabbitmq successfully")
	return conn, nil
}

func ensureExchange(ch *amqp.Channel, cfg Config) error {
	log.Printf("Declaring exchange: name=%s, type=%s", cfg.Exchange, cfg.ExType)
	err := ch.ExchangeDeclare(
		cfg.Exchange,
		cfg.ExType,
		true,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return fmt.Errorf("failed to declare exchange %v", err)
	}
	log.Printf("Exchange %s is ready", cfg.Exchange)
	return nil
}

func main() {
	cfg := Config{}
	flag.StringVar(&cfg.Host, "host", "localhost", "RabbitMQ")
	flag.StringVar(&cfg.Port, "port", "5672", "RabbitMQ port")
	flag.StringVar(&cfg.Username, "username", "guest", "RabbitMQ username")
	flag.StringVar(&cfg.Password, "password", "guest", "RabbitMQ password")
	flag.StringVar(&cfg.Vhost, "vhost", "/", "RabbitMQ Vhost")
	flag.StringVar(&cfg.Exchange, "exchange", "", "RabbitMQ exchange")
	flag.StringVar(&cfg.ExType, "type", "direct", "Exchange Type (direct, fanout, topic, headers)")
	flag.Parse()

	if cfg.Exchange == "" {
		log.Fatal("name of the exchange is required")
	}
	fmt.Printf("connecting to RabbitMQ server at %s:%s\n", cfg.Host, cfg.Port)

	if err := ensurevhost(cfg); err != nil {
		log.Fatalf("failed to ensure vhost: %v", err)
	}

	conn, err := connectRabbitMQ(cfg)
	if err != nil {
		log.Fatalf("failed to connect RabbitMQ: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("failed to open channel: %v", err)
	}
	defer ch.Close()

	if err := ensureExchange(ch, cfg); err != nil {
		log.Fatalf("failed to ensure exchange: %v", err)
	}
}
