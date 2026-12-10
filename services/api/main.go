package main

import (
	"context"
	"eCommerce/pkg/helpers"
	"eCommerce/pkg/mock"
	"eCommerce/pkg/notifications"
	"time"
	"uuid"

	"eCommerce/services/api/graph"
	"eCommerce/services/api/graph/model"
	"eCommerce/services/api/service"
	"log"
	"net/http"
	"os"

	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/handler/extension"
	"github.com/99designs/gqlgen/graphql/handler/lru"
	"github.com/99designs/gqlgen/graphql/handler/transport"
	"github.com/99designs/gqlgen/graphql/playground"
	"github.com/coder/websocket"
	"github.com/rs/cors"
	"github.com/vektah/gqlparser/v2/ast"
)

const defaultPort = "8080"

func main() {
	api, err := service.CreateMainApiService()
	helpers.FailOnError(err, "Failed to create API")
	defer api.CloseRMQChannel()
	// router := gin.Default()
	// router.Use(service.CorsMiddleware())
	// router.GET("/products", api.GetProducts)
	// router.POST("/orders", api.PostOrder)
	// router.GET("/orders", api.GetOrders)
	// router.GET("/orders/:id", api.GetOrder)
	// router.GET("/events", api.GetEvents)
	// router.POST("/sales/register", api.PostRegisterEMail)
	// router.DELETE("/sales/register", api.DeleteRegisterEMail)
	graphQLTutorial(api)

	// router.Run(api.Config.ApiURL)
}

func graphQLTutorial(api *service.MainApiService) {
	port := os.Getenv("PORT")
	if port == "" {
		port = defaultPort
	}

	c := cors.New(cors.Options{
		AllowedOrigins: []string{
			"http://localhost",
			"http://localhost:3000",
			"http://localhost:4000",
			"http://localhost:8080",
		},
		AllowedMethods:   []string{"GET", "POST", "DELETE", "OPTIONS"},
		AllowedHeaders:   []string{"Content-Type", "Authorization"},
		AllowCredentials: true,
		Debug:            false,
	})

	resolver := graph.Resolver{Api: api,
		OrdersInformation: []*model.OrderInfo{},
		OrdersObservers:   map[uuid.UUID]chan []*model.OrderInfo{},
	}

	srv := handler.New(graph.NewExecutableSchema(graph.Config{Resolvers: &resolver}))

	api.Broadcast = func(order mock.OrderInfo) {
		products := make([]*model.Product, 0, len(order.Products))
		for _, p := range order.Products {
			products = append(products, &model.Product{
				UUID: p.UUID, Name: p.Name, Price: p.Price, Quantity: int32(p.Quantity),
			})
		}
		resolver.NotifyOrder(&model.OrderInfo{
			UUID: order.UUID, Products: products,
			Status: string(order.Status), CheckoutURL: order.CheckoutUrl,
		})
	}

	api.SaleNotify = func(n notifications.ClientSaleNotification) {
		resolver.NotifySale(&model.SaleNotification{
			Category: n.Sale.Category,
		}, n.ClientId)
	}

	srv.AddTransport(transport.Options{})
	srv.AddTransport(transport.GET{})
	srv.AddTransport(transport.POST{})
	srv.AddTransport(transport.Websocket{
		KeepAlivePingInterval: 10 * time.Second,
		InitFunc: func(ctx context.Context, initPayload transport.InitPayload) (context.Context, *transport.InitPayload, error) {
			if clientID, ok := initPayload["clientId"].(string); ok && clientID != "" {
				ctx = context.WithValue(ctx, "clientId", clientID)
			}
			return ctx, &initPayload, nil
		},
		Implementation: transport.CoderWebsocketImplementation{
			AcceptOptions: websocket.AcceptOptions{
				OriginPatterns: []string{"localhost:3000", "localhost"},
			},
		},
	})

	srv.SetQueryCache(lru.New[*ast.QueryDocument](1000))

	srv.Use(extension.Introspection{})
	srv.Use(extension.AutomaticPersistedQuery{
		Cache: lru.New[string](100),
	})

	http.Handle("/", playground.Handler("GraphQL playground", "/query"))
	http.Handle("/query", c.Handler(srv))

	log.Printf("connect to http://localhost:%s/ for GraphQL playground", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
