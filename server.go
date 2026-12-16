package goredis

import (
	"bufio"
	"net"
	"strconv"
	"strings"
	"time"
)

// Server serves the RESP protocol over TCP.
type Server struct{ Store *Store }

func (srv *Server) Serve(l net.Listener) error {
	for {
		c, err := l.Accept()
		if err != nil {
			return err
		}
		go srv.handle(c)
	}
}

func (srv *Server) handle(c net.Conn) {
	defer c.Close()
	r, w := bufio.NewReader(c), bufio.NewWriter(c)
	for {
		args, err := ReadCommand(r)
		if err != nil {
			return
		}
		srv.exec(w, args)
		if r.Buffered() == 0 { // flush once a pipelined batch is drained
			if w.Flush() != nil {
				return
			}
		}
	}
}

func (srv *Server) exec(w *bufio.Writer, a []string) {
	if len(a) == 0 {
		errReply(w, "empty command")
		return
	}
	st := srv.Store
	switch strings.ToUpper(a[0]) {
	case "PING":
		simple(w, "PONG")
	case "GET":
		if len(a) != 2 {
			errReply(w, "wrong number of arguments for 'get'")
		} else if v, ok := st.Get(a[1]); ok {
			bulk(w, v)
		} else {
			null(w)
		}
	case "SET":
		srv.set(w, a)
	case "DEL":
		var n int64
		for _, k := range a[1:] {
			if st.Del(k) {
				n++
			}
		}
		integer(w, n)
	case "EXISTS":
		if len(a) != 2 {
			errReply(w, "wrong number of arguments for 'exists'")
		} else if _, ok := st.Get(a[1]); ok {
			integer(w, 1)
		} else {
			integer(w, 0)
		}
	case "EXPIRE":
		secs, err := strconv.Atoi(argAt(a, 2))
		if len(a) != 3 || err != nil {
			errReply(w, "value is not an integer or out of range")
		} else if st.Expire(a[1], time.Duration(secs)*time.Second) {
			integer(w, 1)
		} else {
			integer(w, 0)
		}
	case "TTL":
		if len(a) != 2 {
			errReply(w, "wrong number of arguments for 'ttl'")
		} else {
			integer(w, st.TTL(a[1]))
		}
	default:
		errReply(w, "unknown command '"+a[0]+"'")
	}
}

func (srv *Server) set(w *bufio.Writer, a []string) {
	if len(a) != 3 && len(a) != 5 {
		errReply(w, "syntax error")
		return
	}
	var ttl time.Duration
	if len(a) == 5 {
		n, err := strconv.Atoi(a[4])
		if strings.ToUpper(a[3]) != "EX" || err != nil || n <= 0 {
			errReply(w, "syntax error")
			return
		}
		ttl = time.Duration(n) * time.Second
	}
	srv.Store.Set(a[1], a[2], ttl)
	simple(w, "OK")
}

func argAt(a []string, i int) string {
	if i < len(a) {
		return a[i]
	}
	return ""
}
