package redis

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9/internal/pool"
	"github.com/redis/go-redis/v9/internal/proto"
)

type PubSub struct {
	opt *Options

	newConn   func(ctx context.Context, channels []string) (*pool.Conn, error)
	closeConn func(*pool.Conn) error

	mu       sync.Mutex
	cn       *pool.Conn
	channels map[string]struct{}
	patterns map[string]struct{}

	chOnce sync.Once
	msgCh  chan *Message

	ctx    context.Context
	cancel context.CancelFunc
}

func (c *PubSub) init() {
	c.channels = make(map[string]struct{})
	c.patterns = make(map[string]struct{})
	c.ctx, c.cancel = context.WithCancel(context.Background())
}

func (c *PubSub) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return fmt.Sprintf("PubSub(%s)", mapKeys(c.channels))
}

func (c *PubSub) closeTheConn() error {
	if c.cn == nil {
		return nil
	}
	err := c.closeConn(c.cn)
	c.cn = nil
	return err
}

func (c *PubSub) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed() {
		return pool.ErrClosed
	}
	c.cancel()

	return c.closeTheConn()
}

func (c *PubSub) closed() bool {
	select {
	case <-c.ctx.Done():
		return true
	default:
		return false
	}
}

func (c *PubSub) initConn(ctx context.Context) (*pool.Conn, error) {
	c.mu.Lock()
	cn, err := c._initConn(ctx)
	c.mu.Unlock()
	return cn, err
}

func (c *PubSub) _initConn(ctx context.Context) (*pool.Conn, error) {
	if c.cn != nil {
		return c.cn, nil
	}

	cn, err := c.newConn(ctx, mapKeys(c.channels))
	if err != nil {
		return nil, err
	}

	if err := c.resubscribe(ctx, cn); err != nil {
		_ = c.closeConn(cn)
		return nil, err
	}

	c.cn = cn
	return cn, nil
}

func (c *PubSub) removeConn(cn *pool.Conn) {
	c.mu.Lock()
	if c.cn == cn {
		_ = c.closeTheConn()
	}
	c.mu.Unlock()
}

func (c *PubSub) resubscribe(ctx context.Context, cn *pool.Conn) error {
	var err error
	if len(c.channels) > 0 {
		err = c._subscribe(ctx, cn, "subscribe", mapKeys(c.channels))
		if err == nil {
			err = c.readConfirmations(ctx, cn, len(c.channels))
		}
	}
	if err == nil && len(c.patterns) > 0 {
		err = c._subscribe(ctx, cn, "psubscribe", mapKeys(c.patterns))
		if err == nil {
			err = c.readConfirmations(ctx, cn, len(c.patterns))
		}
	}
	return err
}

func (c *PubSub) readConfirmations(ctx context.Context, cn *pool.Conn, n int) error {
	return cn.WithReader(ctx, c.opt.ReadTimeout, func(rd *proto.Reader) error {
		for i := 0; i < n; i++ {
			if _, err := rd.ReadReply(); err != nil {
				return err
			}
		}
		return nil
	})
}

func (c *PubSub) _subscribe(ctx context.Context, cn *pool.Conn, cmd string, channels []string) error {
	err := cn.WithWriter(ctx, c.opt.WriteTimeout, func(wr *proto.Writer) error {
		return writeCmd(wr, cmd, channels...)
	})
	return err
}

func (c *PubSub) subscribe(ctx context.Context, cmd string, channels ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	cn, err := c._initConn(ctx)
	if err != nil {
		return err
	}

	for _, ch := range channels {
		if cmd == "subscribe" {
			c.channels[ch] = struct{}{}
		} else {
			c.patterns[ch] = struct{}{}
		}
	}

	return c._subscribe(ctx, cn, cmd, channels)
}

func (c *PubSub) unsubscribe(ctx context.Context, cmd string, channels ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	cn, err := c._initConn(ctx)
	if err != nil {
		return err
	}

	for _, ch := range channels {
		if cmd == "unsubscribe" {
			delete(c.channels, ch)
		} else {
			delete(c.patterns, ch)
		}
	}

	return c._subscribe(ctx, cn, cmd, channels)
}

func (c *PubSub) Subscribe(ctx context.Context, channels ...string) error {
	return c.subscribe(ctx, "subscribe", channels...)
}

func (c *PubSub) Unsubscribe(ctx context.Context, channels ...string) error {
	return c.unsubscribe(ctx, "unsubscribe", channels...)
}

func (c *PubSub) PSubscribe(ctx context.Context, patterns ...string) error {
	return c.subscribe(ctx, "psubscribe", patterns...)
}

func (c *PubSub) PUnsubscribe(ctx context.Context, patterns ...string) error {
	return c.unsubscribe(ctx, "punsubscribe", patterns...)
}

func (c *PubSub) Ping(ctx context.Context, payload ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	cn, err := c._initConn(ctx)
	if err != nil {
		return err
	}

	args := []string{"ping"}
	if len(payload) > 0 {
		args = append(args, payload[0])
	}

	return cn.WithWriter(ctx, c.opt.WriteTimeout, func(wr *proto.Writer) error {
		return writeCmd(wr, args...)
	})
}

func (c *PubSub) Receive(ctx context.Context) (interface{}, error) {
	return c.receive(ctx, 0)
}

func (c *PubSub) ReceiveTimeout(ctx context.Context, timeout time.Duration) (interface{}, error) {
	return c.receive(ctx, timeout)
}

func (c *PubSub) receive(ctx context.Context, timeout time.Duration) (interface{}, error) {
	cn, err := c.initConn(ctx)
	if err != nil {
		return nil, err
	}

	var reply interface{}
	err = cn.WithReader(ctx, timeout, func(rd *proto.Reader) error {
		var err error
		reply, err = rd.ReadReply()
		return err
	})
	if err != nil {
		c.removeConn(cn)
		return nil, err
	}

	return c.parseReply(reply)
}

func (c *PubSub) parseReply(reply interface{}) (interface{}, error) {
	switch reply := reply.(type) {
	case string:
		return reply, nil
	case []interface{}:
		if len(reply) == 0 {
			return nil, fmt.Errorf("redis: invalid pubsub packet: %v", reply)
		}
		switch kind := reply[0].(string); kind {
		case "subscribe", "unsubscribe", "psubscribe", "punsubscribe":
			if len(reply) < 3 {
				return nil, fmt.Errorf("redis: invalid pubsub packet: %v", reply)
			}
			sub := &Subscription{
				Kind:    kind,
				Channel: reply[1].(string),
			}
			if reply[2] != nil {
				sub.Count = int(reply[2].(int64))
			}
			return sub, nil
		case "message":
			if len(reply) < 3 {
				return nil, fmt.Errorf("redis: invalid pubsub packet: %v", reply)
			}
			return &Message{
				Channel: reply[1].(string),
				Payload: reply[2].(string),
			}, nil
		case "pmessage":
			if len(reply) < 4 {
				return nil, fmt.Errorf("redis: invalid pubsub packet: %v", reply)
			}
			return &Message{
				Pattern: reply[1].(string),
				Channel: reply[2].(string),
				Payload: reply[3].(string),
			}, nil
		case "pong":
			if len(reply) < 2 {
				return nil, fmt.Errorf("redis: invalid pubsub packet: %v", reply)
			}
			return &Pong{
				Payload: reply[1].(string),
			}, nil
		default:
			return nil, fmt.Errorf("redis: unknown pubsub packet: %v", reply)
		}
	default:
		return nil, fmt.Errorf("redis: unknown pubsub packet: %T", reply)
	}
}

type Message struct {
	Channel      string
	Pattern      string
	Payload      string
	PayloadSlice []string
}

func (m *Message) String() string {
	if m.Pattern != "" {
		return fmt.Sprintf("Message<%s: %s>", m.Pattern, m.Payload)
	}
	return fmt.Sprintf("Message<%s: %s>", m.Channel, m.Payload)
}

type Subscription struct {
	Kind    string
	Channel string
	Count   int
}

func (s *Subscription) String() string {
	return fmt.Sprintf("Subscription<%s: %s>", s.Kind, s.Channel)
}

type Pong struct {
	Payload string
}

func (p *Pong) String() string {
	if p.Payload != "" {
		return fmt.Sprintf("Pong<%s>", p.Payload)
	}
	return "Pong"
}

func (c *PubSub) ReceiveMessage(ctx context.Context) (*Message, error) {
	for {
		msgi, err := c.Receive(ctx)
		if err != nil {
			return nil, err
		}

		switch msg := msgi.(type) {
		case *Subscription:
			// Ignore.
		case *Message:
			return msg, nil
		case *Pong:
			// Ignore.
		default:
			return nil, fmt.Errorf("redis: unknown message: %T", msgi)
		}
	}
}

type Channel struct {
	pubSub *PubSub
	ch     chan *Message

	ctx    context.Context
	cancel context.CancelFunc
}

func (ch *Channel) init() {
	ch.ctx, ch.cancel = context.WithCancel(ch.pubSub.ctx)
	go ch.initMsgChan()
}

func (ch *Channel) initMsgChan() {
	var errCount int
	for {
		if ch.closed() {
			close(ch.ch)
			return
		}

		msg, err := ch.pubSub.ReceiveMessage(ch.ctx)
		if err != nil {
			if ch.closed() {
				close(ch.ch)
				return
			}
			if errCount > 0 {
				time.Sleep(ch.pubSub.retryBackoff(errCount))
			}
			errCount++
			continue
		}
		errCount = 0

		select {
		case ch.ch <- msg:
		case <-ch.ctx.Done():
			close(ch.ch)
			return
		}
	}
}

func (ch *Channel) closed() bool {
	select {
	case <-ch.ctx.Done():
		return true
	default:
		return false
	}
}

type ChannelOption func(*Channel)

func WithChannelSize(size int) ChannelOption {
	return func(ch *Channel) {
		ch.ch = make(chan *Message, size)
	}
}

func (c *PubSub) Channel(opts ...ChannelOption) <-chan *Message {
	ch := &Channel{
		pubSub: c,
		ch:     make(chan *Message, 100),
	}
	for _, opt := range opts {
		opt(ch)
	}
	ch.init()
	return ch.ch
}

func (c *PubSub) retryBackoff(attempt int) time.Duration {
	sum := 0
	for i := 0; i < attempt && i < 10; i++ {
		sum += 1 << uint(i)
	}
	backoff := time.Duration(sum) * 10 * time.Millisecond
	if backoff > time.Second {
		return time.Second
	}
	return backoff
}

func mapKeys(m map[string]struct{}) []string {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

func writeCmd(wr *proto.Writer, args ...string) error {
	return wr.WriteArgs(args)
}
