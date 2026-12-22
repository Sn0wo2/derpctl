package traffic

import (
	"context"
	"io"
	"net"
	"sync"
	"time"
)

type Stream struct {
	net.Conn
	*Session
	Context                     context.Context
	Cancel                      context.CancelFunc
	once                        sync.Once
	closeErr                    error
	deadlineMu                  sync.Mutex
	readDeadline, writeDeadline deadline
}

func (c *Stream) NetConn() net.Conn { return c.Conn }

func (c *Stream) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.Up.Add(int64(n))

	if l := c.Limits.Load(); l != nil {
		for left := n; left > 0 && err == nil; {
			size := min(left, maxChunk)
			err = l.up.wait(c.Context, &c.readDeadline, size)
			left -= size
		}
	}

	return n, err
}

func (c *Stream) Write(p []byte) (int, error) {
	total := 0

	for len(p) > 0 {
		size := len(p)
		if l := c.Limits.Load(); l != nil {
			size = min(size, maxChunk)
			if err := l.down.wait(c.Context, &c.writeDeadline, size); err != nil {
				return total, err
			}
		}

		n, err := c.Conn.Write(p[:size])
		c.Down.Add(int64(n))

		total += n
		if err != nil {
			return total, err
		}

		if n < size {
			return total, io.ErrShortWrite
		}

		p = p[n:]
	}

	return total, nil
}

func (c *Stream) SetDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()

	if err := c.Conn.SetDeadline(t); err != nil {
		return err
	}

	c.readDeadline.set(t)
	c.writeDeadline.set(t)

	return nil
}

func (c *Stream) SetReadDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()

	if err := c.Conn.SetReadDeadline(t); err != nil {
		return err
	}

	c.readDeadline.set(t)

	return nil
}

func (c *Stream) SetWriteDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()

	if err := c.Conn.SetWriteDeadline(t); err != nil {
		return err
	}

	c.writeDeadline.set(t)

	return nil
}

func (c *Stream) Close() error {
	c.once.Do(c.shutdown)

	return c.closeErr
}

func (c *Stream) shutdown() {
	closed := "closed"
	c.Reason.CompareAndSwap(nil, &closed)
	c.Cancel()
	c.closeErr = c.Conn.Close()
}
