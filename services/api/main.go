package main

import (
	"eCommerce/pkg/helpers"

	"eCommerce/services/api/graph"
	"github.com/gin-gonic/gin"
	"log"
	"net/http"
	"os"

	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/handler/extension"
	"github.com/99designs/gqlgen/graphql/handler/lru"
	"github.com/99designs/gqlgen/graphql/handler/transport"
	"github.com/99designs/gqlgen/graphql/playground"
	"github.com/vektah/gqlparser/v2/ast"
)

const defaultPort = "8080"

func main() {
	api, err := CreateMainApiService()
	helpers.FailOnError(err, "Failed to create API")
	defer api.CloseRMQChannel()
	router := gin.Default()
	router.Use(CorsMiddleware())
	router.GET("/products", api.GetProducts)
	router.POST("/orders", api.PostOrder)
	router.GET("/orders", api.GetOrders)
	router.GET("/orders/:id", api.GetOrder)
	router.GET("/events", api.GetEvents)
	router.POST("/sales/register", api.PostRegisterEMail)
	router.DELETE("/sales/register", api.DeleteRegisterEMail)
	graphQLTutorial()

	router.Run(api.Config.ApiURL)
}

func graphQLTutorial() {
	port := os.Getenv("PORT")
	if port == "" {
		port = defaultPort
	}

	srv := handler.New(graph.NewExecutableSchema(graph.Config{Resolvers: &graph.Resolver{}}))

	srv.AddTransport(transport.Options{})
	srv.AddTransport(transport.GET{})
	srv.AddTransport(transport.POST{})

	srv.SetQueryCache(lru.New[*ast.QueryDocument](1000))

	srv.Use(extension.Introspection{})
	srv.Use(extension.AutomaticPersistedQuery{
		Cache: lru.New[string](100),
	})

	http.Handle("/", playground.Handler("GraphQL playground", "/query"))
	http.Handle("/query", srv)

	log.Printf("connect to http://localhost:%s/ for GraphQL playground", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
