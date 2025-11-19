package api

import "github.com/gin-gonic/gin"

func SetupRouter(h *Handler) *gin.Engine {
	r := gin.Default()
	r.POST("/events", h.PostEvents)
	r.POST("commands/pause", h.Pause)
	r.POST("commands/resume", h.Resume)
	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(200, gin.H{"status": "ok"})
	})
	return r
}
