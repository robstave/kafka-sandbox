package main

import (
	"context"
	"embed"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/robstave/kafka-sandbox/backend/internal/kafka"
	"github.com/robstave/kafka-sandbox/backend/internal/sse"
	"github.com/robstave/kafka-sandbox/backend/internal/store"
	kafkago "github.com/segmentio/kafka-go"
)

//go:embed public
var public embed.FS

type sandbox struct {
	broker string
	writer *kafkago.Writer
	recent *store.RingBuffer
	events *sse.Broker
}

type produceRequest struct {
	Messages []struct {
		Key     string `json:"key"`
		Payload string `json:"payload"`
	} `json:"messages"`
}

func (app *sandbox) routes() *echo.Echo {
	e := echo.New()
	e.FileFS("/", "public/index.html", public)
	e.StaticFS("/assets", echo.MustSubFS(public, "public/assets"))
	e.POST("/api/messages", app.produce, middleware.BodyLimit("1M"))
	e.GET("/api/messages", app.history)
	e.GET("/api/events", app.stream)
	e.GET("/api/health", app.health)
	return e
}

func (app *sandbox) produce(c echo.Context) error {
	var request produceRequest
	if err := c.Bind(&request); err != nil {
		return err
	}
	if len(request.Messages) == 0 {
		return echo.NewHTTPError(http.StatusBadRequest, "Provide at least one message.")
	}

	messages := make([]kafkago.Message, len(request.Messages))
	for i, input := range request.Messages {
		messages[i].Value = []byte(input.Payload)
		if input.Key != "" {
			messages[i].Key = []byte(input.Key)
		}
	}

	ctx, cancel := context.WithTimeout(c.Request().Context(), 10*time.Second)
	defer cancel()
	if err := app.writer.WriteMessages(ctx, messages...); err != nil {
		log.Printf("produce Kafka messages: %v", err)
		return echo.NewHTTPError(http.StatusServiceUnavailable, "Kafka did not confirm the write.")
	}

	return c.JSON(http.StatusAccepted, echo.Map{"accepted": len(messages)})
}

func (app *sandbox) history(c echo.Context) error {
	c.Response().Header().Set("Cache-Control", "no-store")
	return c.JSON(http.StatusOK, echo.Map{"messages": app.recent.Snapshot()})
}

func (app *sandbox) health(c echo.Context) error {
	ctx, cancel := context.WithTimeout(c.Request().Context(), 2*time.Second)
	defer cancel()
	c.Response().Header().Set("Cache-Control", "no-store")
	return c.JSON(http.StatusOK, echo.Map{
		"broker_connected": kafka.CheckTopic(ctx, app.broker) == nil,
		"sse_subscribers":  app.events.Count(),
	})
}

func (app *sandbox) stream(c echo.Context) error {
	ctx := c.Request().Context()
	response := c.Response()
	response.Header().Set(echo.HeaderContentType, "text/event-stream")
	response.Header().Set("Cache-Control", "no-cache")
	response.Header().Set("X-Accel-Buffering", "no")
	pokes, unsubscribe := app.events.Subscribe()
	defer unsubscribe()

	if err := writeEvent(response, ": connected\n\n"); err != nil {
		return err
	}

	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-pokes:
			if err := writeEvent(response, "event: poke\ndata: 1\n\n"); err != nil {
				return err
			}
		case <-heartbeat.C:
			if err := writeEvent(response, ": keep-alive\n\n"); err != nil {
				return err
			}
		}
	}
}

func writeEvent(response *echo.Response, event string) error {
	controller := http.NewResponseController(response)
	if err := controller.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	defer controller.SetWriteDeadline(time.Time{})
	if _, err := fmt.Fprint(response, event); err != nil {
		return err
	}
	return controller.Flush()
}
