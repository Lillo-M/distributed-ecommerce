package main

import (
	"context"
	"crypto"
	"crypto/rand"
	crand "crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"eCommerce/pkg/events"
	"eCommerce/pkg/exchanges"
	"eCommerce/pkg/helpers"
	"eCommerce/pkg/interfaces"
	"eCommerce/pkg/notifications"
	"encoding/json"
	"log"
	"math/big"
	"slices"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type SaleSubscriber struct {
	ClientId string
}

// ClientSaleNotification carries both the subscribed client ID and the sale event.
// Move this to pkg/notifications if other services consume it directly.
type ClientSaleNotification struct {
	ClientId string
	Sale     notifications.SaleNotification
}

type SalesService struct {
	interfaces.Service
	Subscribers map[string][]SaleSubscriber
	// protege Subscribers: alterado pelo consumidor RabbitMQ e lido pelo gerador de promoções
	subscribersMutex sync.RWMutex
}

const (
	salesPrivateKeyDirectory = "./services/sales/sales.pem"
	salesInterval            = 30 * time.Second
)

// categorias existentes, derivadas das routing keys Sale.Category.{A,B,C}
var saleCategories = []string{
	strings.Split(events.SaleCategoryA.String(), ".")[2],
	strings.Split(events.SaleCategoryB.String(), ".")[2],
	strings.Split(events.SaleCategoryC.String(), ".")[2],
}

func CreateSalesService() (*SalesService, error) {
	sales := &SalesService{}

	err := sales.InitRMQChannel()
	if err != nil {
		helpers.LogErrorMessage(err, "Failed to init RabbitMQ Channel")
		return nil, err
	}

	salesExchange := exchanges.GetSalesExchangeInfo()
	err = sales.Channel.ExchangeDeclare(
		salesExchange.Name, // name
		salesExchange.Type, // type
		false,              // durability
		false,              // auto-deleted
		false,              // internal
		false,              // no-wait
		nil,                // arguments
	)
	if err != nil {
		helpers.LogErrorMessage(err, "Failed to declare a exchange")
		sales.CloseRMQChannel()
		return nil, err
	}

	routingKeys := []string{
		events.SaleInterest.String(),
	}

	err = sales.BindRoutingKeys(routingKeys, salesExchange)
	if err != nil {
		helpers.LogErrorMessage(err, "Failed to declare a exchange")
		sales.CloseRMQChannel()
		return nil, err
	}

	// o mapa precisa existir antes do consumidor começar a receber inscrições
	sales.Subscribers = make(map[string][]SaleSubscriber)

	sales.StartConsuming(sales.HandleMessages)

	return sales, nil
}

func (this *SalesService) RegisterSubscriber(notification notifications.TrackSaleNotification) {
	// TODO: sanitize and validate this notification (check if the category exists)
	this.subscribersMutex.Lock()
	defer this.subscribersMutex.Unlock()

	if !slices.Contains(saleCategories, notification.Category) {
		log.Printf("Unknown sale category '%v', ignoring interest of client '%v'\n", notification.Category, notification.ClientId)
		return
	}
	alreadyRegistered := slices.ContainsFunc(this.Subscribers[notification.Category],
		func(el SaleSubscriber) bool {
			return el.ClientId == notification.ClientId
		})
	if alreadyRegistered {
		return
	}

	if this.Subscribers[notification.Category] == nil {
		this.Subscribers[notification.Category] = make([]SaleSubscriber, 0)
	}
	this.Subscribers[notification.Category] = append(this.Subscribers[notification.Category], SaleSubscriber{
		ClientId: notification.ClientId,
	})
	log.Printf("Client '%s' subscribed to category '%s'\n", notification.ClientId, notification.Category)
}

func (this *SalesService) UnregisterSubscriber(notification notifications.TrackSaleNotification) {
	// TODO: sanitize and validate this notification (check if the category exists)
	this.subscribersMutex.Lock()
	defer this.subscribersMutex.Unlock()

	if len(this.Subscribers[notification.Category]) <= 0 {
		return
	}
	idx := slices.IndexFunc(this.Subscribers[notification.Category],
		func(el SaleSubscriber) bool {
			return el.ClientId == notification.ClientId
		})
	if idx == -1 {
		return
	}
	this.Subscribers[notification.Category] = append(
		this.Subscribers[notification.Category][:idx],
		this.Subscribers[notification.Category][idx+1:]...,
	)
	log.Printf("Client '%s' unsubscribed from category '%s'\n", notification.ClientId, notification.Category)
}

func (this *SalesService) HandleMessages(message amqp.Delivery) {
	switch message.RoutingKey {
	case events.SaleInterest.String():
		log.Printf("Received track sale: %s", message.Body)
		notification := notifications.TrackSaleNotification{}
		err := json.Unmarshal(message.Body, &notification)
		if err != nil {
			log.Fatalf("Failed to decode notification '%s': %v\n", message.Body, err)
		}
		if notification.IsRegisting {
			this.RegisterSubscriber(notification)
		} else {
			this.UnregisterSubscriber(notification)
		}
	default:
		log.Fatalf("Unknown routing key '%v'\n", message.RoutingKey)
	}
}

func (this *SalesService) generateSales() {
	for {
		time.Sleep(salesInterval)
		value, err := rand.Int(rand.Reader, big.NewInt(100))
		if err != nil {
			log.Fatalf("Failed to generate a random int '%v'\n", err)
			return
		}
		v := value.Int64()

		var notification notifications.SaleNotification
		var routingKey interfaces.Event

		switch {
		case v < 33:
			notification = notifications.SaleNotification{Category: strings.Split(events.SaleCategoryA.String(), ".")[2]}
			routingKey = events.SaleCategoryA
		case v >= 33 && v < 67:
			notification = notifications.SaleNotification{Category: strings.Split(events.SaleCategoryB.String(), ".")[2]}
			routingKey = events.SaleCategoryB
		case v >= 67 && v < 100:
			notification = notifications.SaleNotification{Category: strings.Split(events.SaleCategoryC.String(), ".")[2]}
			routingKey = events.SaleCategoryC
		default:
			log.Fatalf("Invalid rand output")
		}

		this.sendSalesExchangeNotification(notification, routingKey)
		this.NotifySubscribers(notification, events.SaleNotification)
	}
}

func (this *SalesService) NotifySubscribers(sale notifications.SaleNotification, routingKey interfaces.Event) {
	// copia a lista para não segurar o lock durante as publicações no RabbitMQ
	this.subscribersMutex.RLock()
	subscribers := slices.Clone(this.Subscribers[sale.Category])
	this.subscribersMutex.RUnlock()

	for _, subscriber := range subscribers {
		payload := ClientSaleNotification{
			ClientId: subscriber.ClientId,
			Sale:     sale,
		}
		this.sendECommerceNotification(payload, routingKey)
	}
}

func (this *SalesService) sendECommerceNotification(object any, event interfaces.Event) {
	notification, err := json.Marshal(object)
	if err != nil {
		log.Printf("failed to serialize request: %v\n", err)
		return
	}

	privateKey, err := helpers.ReadPrivateKeyPEM(salesPrivateKeyDirectory)
	if err != nil {
		log.Fatalf("Failed to read private key: %v", err)
	}

	checksum := sha256.Sum256(notification)

	signature, err := rsa.SignPSS(crand.Reader, privateKey, crypto.SHA256, checksum[:], nil)
	if err != nil {
		log.Fatalf("Failed to sign payload: %v", err)
	}
	this.SendToECommerceExchange(
		amqp.Publishing{
			ContentType: "application/json",
			Headers:     amqp.Table{"x-signature": signature},
			Body:        notification,
		},
		event,
	)
}

func (this *SalesService) sendSalesExchangeNotification(object any, event interfaces.Event) {
	notification, err := json.Marshal(object)
	if err != nil {
		log.Printf("failed to serialize request: %v\n", err)
		return
	}

	privateKey, err := helpers.ReadPrivateKeyPEM(salesPrivateKeyDirectory)
	if err != nil {
		log.Fatalf("Failed to read private key: %v", err)
	}

	checksum := sha256.Sum256(notification)

	signature, err := rsa.SignPSS(crand.Reader, privateKey, crypto.SHA256, checksum[:], nil)
	if err != nil {
		log.Fatalf("Failed to sign payload: %v", err)
	}
	this.SendToSalesExchange(
		amqp.Publishing{
			ContentType: "application/json",
			Headers:     amqp.Table{"x-signature": signature},
			Body:        notification,
		},
		event,
	)
}

func (this *SalesService) SendToSalesExchange(publishing amqp.Publishing, routingKey interfaces.Event) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := this.Channel.PublishWithContext(ctx,
		exchanges.GetSalesExchangeInfo().Name, // exchange
		routingKey.String(),                   // routing key
		false,                                 // mandatory
		false,                                 // immediate
		publishing,
	)
	helpers.FailOnError(err, "Failed to publish a message")
	log.Printf(" [x] Sent %s\n", publishing.Body)
}

func (this *SalesService) SendToECommerceExchange(publishing amqp.Publishing, routingKey interfaces.Event) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var err = this.Channel.PublishWithContext(ctx,
		exchanges.GetEcommerceExchangeInfo().Name, // exchange
		routingKey.String(),                       // routing key
		false,                                     // mandatory
		false,                                     // immediate
		publishing,
	)
	helpers.FailOnError(err, "Failed to publish a message")
	log.Printf(" [x] Sent %s\n", publishing.Body)
}
