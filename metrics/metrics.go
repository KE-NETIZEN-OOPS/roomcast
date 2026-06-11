// Package metrics provides an optional Prometheus implementation of
// room.Metrics. It is entirely optional: the hub works without it and the core
// has no Prometheus dependency. Wire it in with hub.SetMetrics(metrics.New())
// and expose Handler() at /metrics.
package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds the Prometheus collectors for roomcast.
type Metrics struct {
	reg         *prometheus.Registry
	connections prometheus.Gauge
	rooms       prometheus.Gauge
	messages    *prometheus.CounterVec
}

// New constructs the collectors against a private registry so multiple hubs in
// one process (e.g. tests) do not clash on the default registry.
func New() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		reg: reg,
		connections: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "roomcast_connections", Help: "Currently connected clients across all rooms.",
		}),
		rooms: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "roomcast_rooms_open", Help: "Currently open rooms on this node.",
		}),
		messages: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "roomcast_messages_broadcast_total", Help: "Total messages broadcast, by room.",
		}, []string{"room"}),
	}
	reg.MustRegister(m.connections, m.rooms, m.messages)
	return m
}

// Handler returns an http.Handler exposing the metrics in Prometheus format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}

// The following methods satisfy room.Metrics.

func (m *Metrics) ClientJoined(string)          { m.connections.Inc() }
func (m *Metrics) ClientLeft(string)            { m.connections.Dec() }
func (m *Metrics) RoomOpened(string)            { m.rooms.Inc() }
func (m *Metrics) RoomClosed(string)            { m.rooms.Dec() }
func (m *Metrics) MessageBroadcast(room string) { m.messages.WithLabelValues(room).Inc() }
