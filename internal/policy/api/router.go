package api

import "github.com/gin-gonic/gin"

// SetupRouter configures all Policy service routes and returns the router
func SetupRouter(h *Handler) *gin.Engine {
	r := gin.Default()

	r.GET("/policy/config", h.GetConfig)
	r.POST("/policy/config", h.UpdateConfig)
	r.GET("/policy/alerts", h.GetAlerts)
	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(200, gin.H{"status": "ok"})
	})

	return r
}
