package notifykit_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"

	notifykit "github.com/notifykit/notifykit/sdks/go"
)

func ExampleClient_Publish() {
	client, err := notifykit.New("https://notify.example.com",
		notifykit.WithToken(os.Getenv("NOTIFYKIT_SERVICE_TOKEN"))) // scope notifykit:publish
	if err != nil {
		log.Fatal(err)
	}
	receipt, err := client.Publish(context.Background(), notifykit.PublishRequest{
		TenantID:       "acme",
		Target:         notifykit.ToUser("alice"),
		EventType:      "ORDER_COMPLETED",
		DeliveryMode:   notifykit.Durable,
		IdempotencyKey: "order-SO123-completed",
		Payload:        map[string]any{"orderId": "SO123"},
	})
	var apiErr *notifykit.APIError
	switch {
	case errors.As(err, &apiErr):
		log.Fatalf("refused: %d %s", apiErr.Status, apiErr.Code)
	case err != nil:
		log.Fatal(err)
	}
	fmt.Println(receipt.ID, receipt.Cursor, receipt.Duplicate)
}

func ExampleClient_Subscribe() {
	client, err := notifykit.New("https://notify.example.com",
		notifykit.WithTokenProvider(func(ctx context.Context, forceRefresh bool) (string, error) {
			return userToken(ctx, forceRefresh) // the user's token, cached by you
		}))
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	subscription := client.Subscribe(ctx, notifykit.SubscribeOptions{
		Cursor: loadCursor(),
		OnOpen: func(info notifykit.OpenInfo) {
			// No ResumedFrom although a cursor was given: the server didn't
			// recognise it and notifications may have been missed.
		},
		OnReconnecting: func(info notifykit.ReconnectInfo) {
			log.Printf("reconnecting in %s: %v", info.Delay, info.Err)
		},
	})
	defer subscription.Close()
	for {
		notification, err := subscription.Next(ctx)
		if err != nil {
			log.Fatal(err) // ErrClosed, or why it gave up
		}
		fmt.Println(notification.Type, string(notification.Payload))
		saveCursor(subscription.Cursor())
	}
}

func ExampleInbox_List() {
	client, _ := notifykit.New("https://notify.example.com", notifykit.WithToken("user-token"))
	ctx := context.Background()
	page, err := client.Inbox.List(ctx, notifykit.ListOptions{Limit: 20, Unread: true})
	if err != nil {
		log.Fatal(err)
	}
	for _, item := range page.Items {
		fmt.Println(item.Type, item.Read)
	}
	if page.NextBefore != "" {
		_, _ = client.Inbox.List(ctx, notifykit.ListOptions{Before: page.NextBefore})
	}
}

func userToken(context.Context, bool) (string, error) { return "token", nil }
func loadCursor() string                              { return "" }
func saveCursor(string)                               {}
