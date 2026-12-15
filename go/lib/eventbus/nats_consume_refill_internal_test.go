package eventbus

import (
	"bytes"
	"context"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/test"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Every NATS subscription this package makes pulls ONE message per request
// (natsPullBatch) through jetstream's Consume, and relies on Consume to ask
// for the next one as soon as the previous callback returned. nats.go up to
// v1.56.0 did not, when the answer to a pull request was handled before the
// goroutine publishing that request had returned from the publish: the check
// that refills saw the publish still "in progress", asked for nothing, and
// nothing ran it again. The consumer then held no pull request on the
// server, so it got neither messages nor heartbeats until the missing
// heartbeat timer fired — 30 s later with the defaults
// (fixed upstream in nats.go after v1.56.0; srcgo pins a commit with the fix).
//
// With one message per pull that window opens on EVERY delivery, so a busy
// channel hit it now and then under load: the /w17-events hub sat on an
// event for 30 s while a client waited 15 s for it (the reference example's
// 0520 step on loaded CI runners), and every other consumer stalled the same
// way. This pins the client to one that keeps pulling.
//
// The race is made deterministic as nats.go's own test makes it: a dialer
// that holds the write of the second pull request AFTER the bytes reached
// the server, with a one-byte write buffer so the publish writes before it
// returns. The server answers the held request, the callback handles that
// message while the publish has not returned, and the next message must
// still arrive once the publish does.
func TestNatsConsume_KeepsPullingWhenAMessageIsHandledBeforeItsPullReturns(t *testing.T) {
	const (
		stream = "refill"
		msgs   = 5
	)
	opts := natsserver.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	srv := natsserver.RunServer(&opts)
	t.Cleanup(srv.Shutdown)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pub, err := natsgo.Connect(srv.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pub.Close)
	pubJS, err := jetstream.New(pub)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pubJS.CreateStream(ctx, jetstream.StreamConfig{Name: stream, Subjects: []string{stream + ".>"}}); err != nil {
		t.Fatal(err)
	}
	for range msgs {
		if _, err := pubJS.Publish(ctx, stream+".topic", []byte("m")); err != nil {
			t.Fatal(err)
		}
	}

	d := &pullHoldDialer{
		match:   []byte("$JS.API.CONSUMER.MSG.NEXT." + stream + "."),
		nth:     2,
		held:    make(chan struct{}),
		release: make(chan struct{}),
	}
	release := sync.OnceFunc(func() { close(d.release) })
	t.Cleanup(release)
	nc, err := natsgo.Connect(srv.ClientURL(), natsgo.SetCustomDialer(d), natsgo.WriteBufferSize(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	// AckNone: an ack is a publish on the same connection, and the held
	// write keeps the connection's lock, so an acking callback would wait
	// for the release instead of racing the publish it is meant to race.
	cons, err := js.CreateOrUpdateConsumer(ctx, stream, jetstream.ConsumerConfig{AckPolicy: jetstream.AckNonePolicy})
	if err != nil {
		t.Fatal(err)
	}
	received := make(chan struct{}, msgs)
	cc, err := cons.Consume(func(jetstream.Msg) { received <- struct{}{} }, jetstream.PullMaxMessages(natsPullBatch))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cc.Stop)

	expect := func(n int, when string) {
		t.Helper()
		for i := range n {
			select {
			case <-received:
			case <-time.After(5 * time.Second):
				t.Fatalf("%d of %d messages arrived %s; the consumer stopped pulling", i, n, when)
			}
		}
	}
	select {
	case <-d.held:
	case <-time.After(5 * time.Second):
		t.Fatal("the second pull request was never sent")
	}
	// The first message answered the first pull; the second answers the
	// held one and is handled while its publish has not returned.
	expect(2, "while the second pull request was being published")
	time.Sleep(100 * time.Millisecond)
	release()
	expect(msgs-2, "after the second pull request was published")
}

// pullHoldDialer blocks the write of the nth pull request matching match,
// once that write has reached the server.
type pullHoldDialer struct {
	match   []byte
	nth     int32
	pulls   atomic.Int32
	held    chan struct{}
	release chan struct{}
}

func (d *pullHoldDialer) Dial(network, address string) (net.Conn, error) {
	conn, err := net.DialTimeout(network, address, 2*time.Second)
	if err != nil {
		return nil, err
	}
	return &pullHoldConn{Conn: conn, dialer: d}, nil
}

type pullHoldConn struct {
	net.Conn
	dialer *pullHoldDialer
}

func (c *pullHoldConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	if bytes.Contains(b, c.dialer.match) && c.dialer.pulls.Add(1) == c.dialer.nth {
		close(c.dialer.held)
		<-c.dialer.release
	}
	return n, err
}
