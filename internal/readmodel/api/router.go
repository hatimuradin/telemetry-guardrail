package api

import "github.com/gin-gonic/gin"

func SetupRouter(h *Handler) *gin.Engine {
	r := gin.Default()
	r.GET("/services", h.ListServices)
	r.GET("/services/:id", h.GetServiceDetails)
	r.GET("/stats/hot", h.GetHotServices)
	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(200, gin.H{"status": "ok"})
	})
	return r
}
