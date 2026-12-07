package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/centrifugal/centrifuge"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// ---- websocket: the asset server's Centrifuge endpoint (same library and channel layout as Teranode) -------------

var relayChannels = []string{"ping", "block", "subtree", "mining_on", "node_status"}

type wsHub struct{ node *centrifuge.Node }

func newWS() (*wsHub, http.Handler, error) {
	node, err := centrifuge.New(centrifuge.Config{})
	if err != nil {
		return nil, nil, err
	}
	node.OnConnecting(func(ctx context.Context, e centrifuge.ConnectEvent) (centrifuge.ConnectReply, error) {
		subs := make(map[string]centrifuge.SubscribeOptions, len(relayChannels))
		for _, c := range relayChannels {
			subs[c] = centrifuge.SubscribeOptions{}
		}
		return centrifuge.ConnectReply{Credentials: &centrifuge.Credentials{UserID: ""}, Subscriptions: subs}, nil
	})
	node.OnConnect(func(c *centrifuge.Client) {
		log.Printf("websocket client connected (%s)", c.Transport().Name())
		c.OnDisconnect(func(e centrifuge.DisconnectEvent) { log.Printf("websocket client disconnected: %s", e.Reason) })
	})
	if err := node.Run(); err != nil {
		return nil, nil, err
	}
	h := centrifuge.NewWebsocketHandler(node, centrifuge.WebsocketConfig{
		CheckOrigin: func(r *http.Request) bool { return true }})
	return &wsHub{node}, h, nil
}

func (w *wsHub) Announce(channel string, msg any) {
	b, err := json.Marshal(msg)
	if err != nil {
		return
	}
	if _, err := w.node.Publish(channel, b); err != nil {
		log.Printf("websocket publish %s: %v", channel, err)
	}
}

// ---- Kafka: the validator's txmeta topic (v1 batches, key = first txid, default partitioner) --------------------

type kafkaPub struct {
	cl *kgo.Client
	s  *Sim
}

func newKafka(brokers, topic string, partitions int, retentionMs string, s *Sim) (*kafkaPub, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.DefaultProduceTopic(topic),
		kgo.ProducerLinger(5*time.Millisecond),
		kgo.MaxBufferedRecords(4096),
		kgo.RequiredAcks(kgo.LeaderAck()),
		kgo.DisableIdempotentWrite(),
		kgo.ProducerBatchMaxBytes(1<<20),
	)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	adm := kadm.NewClient(cl)
	cfgs := map[string]*string{"retention.ms": &retentionMs}
	for _, t := range []struct {
		name string
		p    int32
	}{{topic, int32(partitions)}, {"rejectedtx", 1}} {
		resp, err := adm.CreateTopics(ctx, t.p, 1, cfgs, t.name)
		for try := 0; err != nil && try < 30; try++ { // the broker may still be starting
			log.Printf("kafka not ready (%v), retrying", err)
			time.Sleep(2 * time.Second)
			resp, err = adm.CreateTopics(context.Background(), t.p, 1, cfgs, t.name)
		}
		if err != nil {
			return nil, err
		}
		for _, r := range resp {
			if r.Err != nil && !strings.Contains(r.Err.Error(), "TOPIC_ALREADY_EXISTS") {
				return nil, r.Err
			}
		}
	}
	return &kafkaPub{cl: cl, s: s}, nil
}

func (k *kafkaPub) Publish(key, value []byte, release func()) {
	k.cl.Produce(context.Background(), &kgo.Record{Key: key, Value: value}, func(_ *kgo.Record, err error) {
		if err != nil {
			if k.s.nKafkaErr.Add(1) < 20 {
				log.Printf("kafka produce: %v", err)
			}
		} else {
			k.s.nKafkaRec.Add(1)
		}
		if release != nil {
			release()
		}
	})
}

func (k *kafkaPub) Flush() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = k.cl.Flush(ctx)
}
