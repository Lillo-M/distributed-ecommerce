package main

import (
	"eCommerce/pkg/helpers"

	"eCommerce/services/store/graph"
	"eCommerce/services/store/service"
	"log"
	"net/http"

	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/handler/extension"
	"github.com/99designs/gqlgen/graphql/handler/lru"
	"github.com/99designs/gqlgen/graphql/handler/transport"
	"github.com/99designs/gqlgen/graphql/playground"
	"github.com/vektah/gqlparser/v2/ast"
)

func main() {
	store, err := service.CreateStore()
	helpers.FailOnError(err, "Failed to create Store")
	defer store.CloseRMQChannel()
	// router := gin.Default()
	// router.GET("/products", store.GetProductsStore)

	graphQLTutorial(store)

	// router.Run(store.Config.StoreURL)
}

const defaultPort = "8080"

func graphQLTutorial(store *service.Store) {
	var port = defaultPort

	srv := handler.New(graph.NewExecutableSchema(graph.Config{Resolvers: &graph.Resolver{Store: store}}))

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
