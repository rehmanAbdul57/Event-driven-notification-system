package main

import (
	"Event-driven-notification-system/internal/db"
	"Event-driven-notification-system/internal/routes"
	"log"

	"github.com/gofiber/fiber/v3"
)

func main() {
	err := db.ConnectDB()
	if err != nil {
		log.Fatal(err)
	}

	app := fiber.New()

	routes.SetupRoutes(app)

	log.Fatal(app.Listen(":3000"))

}
