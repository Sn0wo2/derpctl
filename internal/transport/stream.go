package transport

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
	readDeadline, writeDeadline Deadline
}

func (c *Stream) Read(p []byte) (int, error) {
	n, connErr := c.Conn.Read(p)
	c.Up.Add(int64(n))

	var limitErr error

	if l := c.Limits.Load(); l != nil {
		for left := n; left > 0; {
			size := min(left, maxChunk)
			if err := l.up.Wait(c.Context, &c.readDeadline, size); err != nil {
				limitErr = err

				break
			}

			left -= size
		}
	}

	if limitErr != nil {
		return n, limitErr
	}

	return n, connErr
}

func (c *Stream) Write(p []byte) (int, error) {
	total := 0

	for len(p) > 0 {
		size := len(p)
		if l := c.Limits.Load(); l != nil {
			size = min(size, maxChunk)
			if err := l.down.Wait(c.Context, &c.writeDeadline, size); err != nil {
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

	c.readDeadline.Set(t)
	c.writeDeadline.Set(t)

	return nil
}

func (c *Stream) SetReadDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()

	if err := c.Conn.SetReadDeadline(t); err != nil {
		return err
	}

	c.readDeadline.Set(t)

	return nil
}

func (c *Stream) SetWriteDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()

	if err := c.Conn.SetWriteDeadline(t); err != nil {
		return err
	}

	c.writeDeadline.Set(t)

	return nil
}

func (c *Stream) Close() error {
	c.once.Do(func() {
		closed := "closed"
		c.Reason.CompareAndSwap(nil, &closed)
		c.Cancel()
		c.closeErr = c.Conn.Close()
	})

	return c.closeErr
}
