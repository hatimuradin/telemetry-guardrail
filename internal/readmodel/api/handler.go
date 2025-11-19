package api

import (
	"log"
	"net/http"
	"strconv"
	"telemetry/internal/readmodel/domain"

	"github.com/gin-gonic/gin"
)

type Handler struct {
	Repo     domain.PostgresRepo // interface, not *interface
	ApiKey   string
	BusTopic string
}

func NewHandler(r domain.PostgresRepo, key string, b string) *Handler {
	return &Handler{Repo: r, ApiKey: key, BusTopic: b}
}

func (h *Handler) ListServices(c *gin.Context) {
	limit, _ := strconv.Atoi(c.DefaultQuery("limit", "20"))
	offset, _ := strconv.Atoi(c.DefaultQuery("offset", "0"))

	filters := domain.ServiceFilters{
		Region:  c.Query("region"),
		Version: c.Query("version"),
		MinRPS:  c.Query("min_rps"),
		MaxP95:  c.Query("max_p95"),
		MinErr:  c.Query("min_err"),
		MaxErr:  c.Query("max_err"),
		FromTS:  c.Query("from_ts"),
		ToTS:    c.Query("to_ts"),
	}

	services, total, err := h.Repo.ListServices(limit, offset, filters)
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}

	c.JSON(200, gin.H{
		"data":   services,
		"total":  total,
		"limit":  limit,
		"offset": offset,
	})
}

func (h *Handler) GetServiceDetails(c *gin.Context) {
	id := c.Param("id")

	resp, err := h.Repo.GetServiceDetails(c, id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "service not found"})
		return
	}

	c.JSON(http.StatusOK, resp)
}

func (h *Handler) GetHotServices(c *gin.Context) {
	windowStr := c.Query("window")
	if windowStr == "" {
		windowStr = "5"
	}

	window, err := strconv.Atoi(windowStr)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid window value"})
		return
	}

	hot, err := h.Repo.GetHotServices(c, window)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	log.Printf("Hot services: %v", hot)
	c.JSON(http.StatusOK, hot)
}
