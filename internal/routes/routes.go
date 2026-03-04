package routes

import (
	"Event-driven-notification-system/internal/controllers"

	"github.com/gofiber/fiber/v3"
)

func SetupRoutes(app *fiber.App) {
	api := app.Group("/edns")

	api.Post("/signup", controllers.Signup)
}
