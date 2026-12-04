package eventstream

import (
	"context"
	"errors"
	"testing"
	"time"
)

func testHub(t *testing.T, buffer int) (*Hub, *Log) {
	t.Helper()
	log, _ := openTestLog(t, LogOptions{MaxEvents: 100})
	hub := NewHub(log, HubOptions{BufferSize: buffer})
	t.Cleanup(func() {
		hub.Close()
		_ = log.Close()
	})
	return hub, log
}

func nextDelivery(t *testing.T, subscription *Subscription, timeout time.Duration) Delivery {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	delivery, err := subscription.Next(ctx)
	if err != nil {
		t.Fatalf("next delivery: %v", err)
	}
	return delivery
}

func TestHubReplaysByPositionThenStreamsLiveEvents(t *testing.T) {
	hub, _ := testHub(t, 8)
	if _, err := hub.Publish("jobs", "created", map[string]any{"id": 1}); err != nil {
		t.Fatalf("publish first: %v", err)
	}
	if _, err := hub.Publish("jobs", "created", map[string]any{"id": 2}); err != nil {
		t.Fatalf("publish second: %v", err)
	}

	subscription, err := hub.Subscribe("session", "tab", "jobs", "1")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer subscription.Close()
	if len(subscription.replay) != 1 || subscription.replay[0].Position != 2 {
		t.Fatalf("replay = %#v", subscription.replay)
	}
	first := nextDelivery(t, subscription, time.Second)
	if first.Event == nil || first.Event.Position != 2 {
		t.Fatalf("first delivery = %#v", first)
	}
	subscription.Ack(first.Event.Position)

	if _, err := hub.Publish("jobs", "created", map[string]any{"id": 3}); err != nil {
		t.Fatalf("publish third: %v", err)
	}
	second := nextDelivery(t, subscription, time.Second)
	if second.Event == nil || second.Event.Position != 3 {
		t.Fatalf("second delivery = %#v", second)
	}
	subscription.Ack(second.Event.Position)
}

func TestHubRemembersCursorPerSessionTabAndTopic(t *testing.T) {
	hub, _ := testHub(t, 8)
	for i := 1; i <= 4; i++ {
		if _, err := hub.Publish("jobs", "tick", i); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}

	first, err := hub.Subscribe("session", "tab-1", "jobs", "")
	if err != nil {
		t.Fatalf("subscribe first: %v", err)
	}
	if len(first.replay) != 0 {
		t.Fatalf("new tab replayed history: %#v", first.replay)
	}
	if _, err := hub.Publish("jobs", "tick", 5); err != nil {
		t.Fatalf("publish fifth: %v", err)
	}
	delivery := nextDelivery(t, first, time.Second)
	if delivery.Event == nil || delivery.Event.Position != 5 {
		t.Fatalf("delivery = %#v", delivery)
	}
	first.Ack(5)
	first.Close()

	if _, err := hub.Publish("jobs", "tick", 6); err != nil {
		t.Fatalf("publish sixth: %v", err)
	}
	if _, err := hub.Publish("jobs", "tick", 7); err != nil {
		t.Fatalf("publish seventh: %v", err)
	}

	reconnected, err := hub.Subscribe("session", "tab-1", "jobs", "")
	if err != nil {
		t.Fatalf("reconnect tab-1: %v", err)
	}
	defer reconnected.Close()
	if len(reconnected.replay) != 2 ||
		reconnected.replay[0].Position != 6 ||
		reconnected.replay[1].Position != 7 {
		t.Fatalf("tab-1 replay after page return = %#v", reconnected.replay)
	}

	otherTab, err := hub.Subscribe("session", "tab-2", "jobs", "")
	if err != nil {
		t.Fatalf("subscribe tab-2: %v", err)
	}
	defer otherTab.Close()
	if len(otherTab.replay) != 0 {
		t.Fatalf("tab-2 should start at the live edge, got %#v", otherTab.replay)
	}

	if position, ok := hub.Cursor("session", "tab-1", "jobs"); !ok || position != 5 {
		t.Fatalf("tab-1 cursor = %d, %v; want 5, true", position, ok)
	}
	if position, ok := hub.Cursor("session", "tab-1", "*"); ok {
		t.Fatalf("wildcard cursor should not exist, got %d", position)
	}
}

func TestHubKeepsSeparateTopicCursorsForOneTab(t *testing.T) {
	hub, _ := testHub(t, 8)
	if _, err := hub.Publish("alpha", "one", 1); err != nil {
		t.Fatalf("publish alpha one: %v", err)
	}
	if _, err := hub.Publish("beta", "two", 2); err != nil {
		t.Fatalf("publish beta two: %v", err)
	}
	if _, err := hub.Publish("alpha", "three", 3); err != nil {
		t.Fatalf("publish alpha three: %v", err)
	}

	alpha, err := hub.Subscribe("session", "tab", "alpha", "0")
	if err != nil {
		t.Fatalf("subscribe alpha: %v", err)
	}
	if len(alpha.replay) != 2 ||
		alpha.replay[0].Position != 1 ||
		alpha.replay[1].Position != 3 {
		t.Fatalf("alpha replay = %#v", alpha.replay)
	}
	for i := 0; i < len(alpha.replay); i++ {
		delivery := nextDelivery(t, alpha, time.Second)
		alpha.Ack(delivery.Event.Position)
	}
	alpha.Close()

	beta, err := hub.Subscribe("session", "tab", "beta", "0")
	if err != nil {
		t.Fatalf("subscribe beta: %v", err)
	}
	defer beta.Close()
	if len(beta.replay) != 1 || beta.replay[0].Position != 2 {
		t.Fatalf("beta replay = %#v", beta.replay)
	}
	delivery := nextDelivery(t, beta, time.Second)
	beta.Ack(delivery.Event.Position)

	if position, ok := hub.Cursor("session", "tab", "alpha"); !ok || position != 3 {
		t.Fatalf("alpha cursor = %d, %v", position, ok)
	}
	if position, ok := hub.Cursor("session", "tab", "beta"); !ok || position != 2 {
		t.Fatalf("beta cursor = %d, %v", position, ok)
	}
}

func TestHubDuplicateConnectionReplacesSubscription(t *testing.T) {
	hub, _ := testHub(t, 8)
	if _, err := hub.Publish("jobs", "one", nil); err != nil {
		t.Fatalf("publish one: %v", err)
	}
	first, err := hub.Subscribe("session", "tab", "jobs", "1")
	if err != nil {
		t.Fatalf("subscribe first: %v", err)
	}
	if _, err := hub.Publish("jobs", "two", nil); err != nil {
		t.Fatalf("publish two: %v", err)
	}

	second, err := hub.Subscribe("session", "tab", "jobs", "1")
	if err != nil {
		t.Fatalf("subscribe second: %v", err)
	}
	defer second.Close()
	if hub.SubscriberCount() != 1 {
		t.Fatalf("subscriber count = %d, want 1", hub.SubscriberCount())
	}

	reset := nextDelivery(t, first, time.Second)
	if reset.Reset == nil || reset.Reset.Reason != ResetSuperseded {
		t.Fatalf("old subscription delivery = %#v, want superseded reset", reset)
	}
	replayed := nextDelivery(t, second, time.Second)
	if replayed.Event == nil || replayed.Event.Position != 2 {
		t.Fatalf("new subscription delivery = %#v", replayed)
	}

	if _, err := hub.Publish("jobs", "three", nil); err != nil {
		t.Fatalf("publish three: %v", err)
	}
	live := nextDelivery(t, second, time.Second)
	if live.Event == nil || live.Event.Position != 3 {
		t.Fatalf("live delivery = %#v", live)
	}
}

func TestHubSlowTabGetsResetWithoutBlockingOthers(t *testing.T) {
	hub, _ := testHub(t, 2)
	fast, err := hub.Subscribe("session", "fast", "jobs", "")
	if err != nil {
		t.Fatalf("subscribe fast: %v", err)
	}
	defer fast.Close()
	slow, err := hub.Subscribe("session", "slow", "jobs", "")
	if err != nil {
		t.Fatalf("subscribe slow: %v", err)
	}

	const count = 10
	for i := 1; i <= count; i++ {
		if _, err := hub.Publish("jobs", "tick", i); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
		delivery := nextDelivery(t, fast, time.Second)
		if delivery.Event == nil || delivery.Event.Position != uint64(i) {
			t.Fatalf("fast tab delivery %d = %#v", i, delivery)
		}
		fast.Ack(delivery.Event.Position)
	}
	if hub.SubscriberCount() != 1 {
		t.Fatalf("active subscribers = %d, want only fast tab", hub.SubscriberCount())
	}

	reset := nextDelivery(t, slow, time.Second)
	if reset.Reset == nil || reset.Reset.Reason != ResetSlowConsumer {
		t.Fatalf("slow tab delivery = %#v, want slow-consumer reset", reset)
	}

}

func TestHubExpiredCursorReturnsExplicitResetError(t *testing.T) {
	log, _ := openTestLog(t, LogOptions{MaxEvents: 2})
	hub := NewHub(log, HubOptions{BufferSize: 4})
	t.Cleanup(func() {
		hub.Close()
		_ = log.Close()
	})
	for i := 0; i < 4; i++ {
		if _, err := hub.Publish("jobs", "tick", i); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}

	_, err := hub.Subscribe("session", "tab", "jobs", "1")
	var cursorErr *CursorError
	if !errors.As(err, &cursorErr) {
		t.Fatalf("subscribe error = %v, want CursorError", err)
	}
	if cursorErr.Reason != ResetCursorExpired {
		t.Fatalf("reset reason = %q, want expired", cursorErr.Reason)
	}
	if cursorErr.Oldest != 3 || cursorErr.Latest != 4 {
		t.Fatalf("cursor error window = %+v", cursorErr)
	}
}
