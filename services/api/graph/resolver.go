package graph

import (
	"eCommerce/services/api/graph/model"
	"eCommerce/services/api/service"
	"sync"
	"uuid"
)

// This file will not be regenerated automatically.
//
// It serves as dependency injection for your app, add any dependencies you require
// here.

type SaleSubscriber struct {
	ClientId string
	Chan     chan *model.SaleNotification
}

type Resolver struct {
	Api               *service.MainApiService
	OrdersInformation []*model.OrderInfo
	// All active subscriptions
	OrdersObservers map[uuid.UUID]chan []*model.OrderInfo
	SaleObservers   map[uuid.UUID]SaleSubscriber
	Mu              sync.Mutex
}

func (r *Resolver) NotifyOrder(order *model.OrderInfo) {
	r.Mu.Lock()
	r.OrdersInformation = append(r.OrdersInformation, order)
	snapshot := append([]*model.OrderInfo(nil), r.OrdersInformation...)
	observers := make([]chan []*model.OrderInfo, 0, len(r.OrdersObservers))
	for _, ch := range r.OrdersObservers {
		observers = append(observers, ch)
	}
	r.Mu.Unlock()

	for _, ch := range observers {
		select {
		case ch <- snapshot:
		default: // slow or dead subscriber: skip rather than freeze everyone
		}
	}
}

func (r *Resolver) NotifySale(sale *model.SaleNotification, clientId string) {
	r.Mu.Lock()
	if r.SaleObservers == nil {
		r.Mu.Unlock()
		return
	}
	targets := make([]chan *model.SaleNotification, 0, len(r.SaleObservers))
	for _, sub := range r.SaleObservers {
		if clientId == "" || sub.ClientId == clientId {
			targets = append(targets, sub.Chan)
		}
	}
	r.Mu.Unlock()

	for _, ch := range targets {
		select {
		case ch <- sale:
		default: // slow or dead subscriber: skip rather than freeze everyone
		}
	}
}
