package pgwire

import (
	"bufio"
	"context"
	"crypto/tls"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/gosuda/supersql-alpha"
	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/zpgparse"
)

type preparedStmt struct {
	name            string
	sql             string
	raw             *zpgparse.RawStmt
	parsed          *zpgparse.ExtendedParseResult
	isEmpty         bool
	returnsRows     bool
	verb            string
	txInfo          txStmtInfo
	clientParamOIDs []uint32
	analysis        paramAnalysis
	driverStmt      driver.Stmt

	described  bool
	paramOIDs  []uint32
	columns    []columnDesc
	hasColumns bool
}

func (ps *preparedStmt) close() {
	if ps != nil && ps.driverStmt != nil {
		_ = ps.driverStmt.Close()
		ps.driverStmt = nil
	}
}

type portal struct {
	name          string
	stmt          *preparedStmt
	args          []driver.NamedValue
	resultFormats []int16

	started   bool
	completed bool
	rows      driver.Rows
	cols      []columnDesc
	totalRows int64
	ctx       context.Context
	cancel    context.CancelFunc
}

func (p *portal) resultFormat(colIdx int) int16 {
	if len(p.resultFormats) == 0 {
		return formatText
	}
	if len(p.resultFormats) == 1 {
		return p.resultFormats[0]
	}
	if colIdx >= 0 && colIdx < len(p.resultFormats) {
		return p.resultFormats[colIdx]
	}
	return formatText
}

// close finishes a normally drained portal by closing rows first (preserving
// any final stream error) and then releasing its cancelable context.
func (p *portal) close() error {
	if p == nil {
		return nil
	}
	var err error
	if p.rows != nil {
		err = p.rows.Close()
		p.rows = nil
	}
	if p.cancel != nil {
		p.cancel()
		p.cancel = nil
	}
	p.ctx = nil
	return err
}

// abort cancels the portal's context before closing its row stream so any
// blocked background pump unblocks immediately without waiting for remaining
// batches or locks.
func (p *portal) abort() error {
	if p == nil {
		return nil
	}
	if p.cancel != nil {
		p.cancel()
		p.cancel = nil
	}
	var err error
	if p.rows != nil {
		err = p.rows.Close()
		p.rows = nil
	}
	p.ctx = nil
	return err
}

// deadlineConnWriter wraps a net.Conn underneath bufio.Writer so
// SetWriteDeadline is only invoked when bufio.Writer actually flushes to the
// socket rather than twice per buffered DataRow frame.
type deadlineConnWriter struct {
	conn           net.Conn
	defaultTimeout time.Duration
	overrideActive bool
	override       time.Duration
}

func (w *deadlineConnWriter) Write(p []byte) (int, error) {
	if w.conn == nil {
		return 0, net.ErrClosed
	}
	timeout := w.defaultTimeout
	if w.overrideActive {
		timeout = w.override
	}
	if timeout > 0 {
		_ = w.conn.SetWriteDeadline(time.Now().Add(timeout))
		defer func() { _ = w.conn.SetWriteDeadline(time.Time{}) }()
	}
	return w.conn.Write(p)
}

type clientConn struct {
	server          *Server
	connMu          sync.Mutex
	rawConn         net.Conn
	remoteIP        string
	closing         bool
	br              *bufio.Reader
	dw              *deadlineConnWriter
	bw              *bufio.Writer
	notifyMu        sync.Mutex // strict lock order: notifyMu -> writeMu -> connMu
	writeMu         sync.Mutex
	closed          bool
	pid             int32
	secretKey       int32
	preAuthDeadline time.Time

	driverConn  driver.Conn
	user        string
	database    string
	appName     string
	timeZone    string
	boundRole   string
	isSuperuser bool

	txStatus byte
	inError  bool

	stmts       map[string]*preparedStmt
	portals     map[string]*portal
	broadcastCh chan Notification

	// Per-connection scratch buffers owned exclusively by commandLoop.
	rowDest   []driver.Value
	rowFields [][]byte
	frameBuf  []byte

	cancelMu     sync.Mutex
	connCancel   context.CancelFunc
	activeCancel context.CancelFunc
}

func (c *clientConn) currentConn() net.Conn {
	c.connMu.Lock()
	rc := c.rawConn
	c.connMu.Unlock()
	return rc
}

func (c *clientConn) setConn(nc net.Conn) error {
	c.connMu.Lock()
	if c.closing {
		c.connMu.Unlock()
		_ = nc.Close()
		return net.ErrClosed
	}
	c.rawConn = nc
	c.connMu.Unlock()
	c.writeMu.Lock()
	c.dw = &deadlineConnWriter{
		conn:           nc,
		defaultTimeout: c.effectiveWriteTimeout(),
	}
	c.br = bufio.NewReaderSize(nc, 16*1024)
	c.bw = bufio.NewWriterSize(c.dw, 16*1024)
	c.writeMu.Unlock()
	return nil
}

func (c *clientConn) forceClose() {
	c.connMu.Lock()
	c.closing = true
	rc := c.rawConn
	c.connMu.Unlock()
	if rc != nil {
		_ = rc.SetDeadline(time.Now())
		_ = rc.Close()
	}
}

func (c *clientConn) effectiveWriteTimeout() time.Duration {
	if c.server != nil {
		return c.server.writeTimeout
	}
	return 0
}

func (c *clientConn) effectivePreAuthDeadline() time.Time {
	if !c.preAuthDeadline.IsZero() {
		return c.preAuthDeadline
	}
	if c.server != nil && c.server.readTimeout > 0 {
		return time.Now().Add(c.server.readTimeout)
	}
	return time.Time{}
}

func (c *clientConn) writeFrame(frame []byte) error {
	c.writeMu.Lock()
	if c.closed {
		c.writeMu.Unlock()
		return net.ErrClosed
	}
	var err error
	if c.dw != nil {
		_, err = c.bw.Write(frame)
	} else {
		timeout := c.effectiveWriteTimeout()
		rc := c.currentConn()
		if rc != nil && timeout > 0 {
			_ = rc.SetWriteDeadline(time.Now().Add(timeout))
		}
		_, err = c.bw.Write(frame)
		if rc != nil && timeout > 0 {
			_ = rc.SetWriteDeadline(time.Time{})
		}
	}
	if err != nil {
		c.closed = true
		c.writeMu.Unlock()
		c.forceClose()
		return err
	}
	c.writeMu.Unlock()
	return nil
}

func (c *clientConn) flush() error {
	c.writeMu.Lock()
	if c.closed {
		c.writeMu.Unlock()
		return net.ErrClosed
	}
	var err error
	if c.dw != nil {
		err = c.bw.Flush()
	} else {
		timeout := c.effectiveWriteTimeout()
		rc := c.currentConn()
		if rc != nil && timeout > 0 {
			_ = rc.SetWriteDeadline(time.Now().Add(timeout))
		}
		err = c.bw.Flush()
		if rc != nil && timeout > 0 {
			_ = rc.SetWriteDeadline(time.Time{})
		}
	}
	if err != nil {
		c.closed = true
		c.writeMu.Unlock()
		c.forceClose()
		return err
	}
	c.writeMu.Unlock()
	return nil
}

func (c *clientConn) writeAndFlush(frame []byte) error {
	return c.writeAndFlushWithDeadline(frame, c.effectiveWriteTimeout())
}

func (c *clientConn) writeAndFlushWithDeadline(frame []byte, timeout time.Duration) error {
	c.writeMu.Lock()
	if c.closed {
		c.writeMu.Unlock()
		return net.ErrClosed
	}
	var err error
	if c.dw != nil {
		c.dw.overrideActive = true
		c.dw.override = timeout
		_, err = c.bw.Write(frame)
		if err == nil {
			err = c.bw.Flush()
		}
		c.dw.overrideActive = false
	} else {
		rc := c.currentConn()
		if rc != nil && timeout > 0 {
			_ = rc.SetWriteDeadline(time.Now().Add(timeout))
		}
		_, err = c.bw.Write(frame)
		if err == nil {
			err = c.bw.Flush()
		}
		if rc != nil && timeout > 0 {
			_ = rc.SetWriteDeadline(time.Time{})
		}
	}
	if err != nil {
		// Prevent partial-frame wire corruption on stalled or failed peers.
		c.closed = true
		c.writeMu.Unlock()
		c.forceClose()
		return err
	}
	c.writeMu.Unlock()
	return nil
}

func (c *clientConn) sendNotification(n Notification) error {
	pid := n.PID
	if pid == 0 {
		pid = c.pid
	}
	frame := encodeNotificationResponse(pid, n.Channel, n.Payload)
	return c.writeAndFlush(frame)
}

func (c *clientConn) setConnCancel(cancel context.CancelFunc) {
	c.cancelMu.Lock()
	c.connCancel = cancel
	c.cancelMu.Unlock()
}

func (c *clientConn) cancelConn() {
	c.cancelMu.Lock()
	cancel := c.connCancel
	c.cancelMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *clientConn) setActiveCancel(cancel context.CancelFunc) {
	c.cancelMu.Lock()
	c.activeCancel = cancel
	c.cancelMu.Unlock()
}

func (c *clientConn) cancelActiveQuery() {
	c.cancelMu.Lock()
	cancel := c.activeCancel
	c.cancelMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *clientConn) activeStreamingPortal(excludeName string) *portal {
	var found *portal
	for name, p := range c.portals {
		if name == excludeName || p == nil || p.rows == nil {
			continue
		}
		if found == nil || name < found.name {
			found = p
		}
	}
	return found
}

func (c *clientConn) hasActivePortalStream() bool {
	for _, p := range c.portals {
		if p != nil && p.rows != nil {
			return true
		}
	}
	return false
}

func (c *clientConn) closeStreamingPortals(excludeName string) {
	for name, p := range c.portals {
		if name == excludeName || p == nil || p.rows == nil {
			continue
		}
		_ = p.abort()
		p.completed = true
	}
}

func portalBusyError(portalName string) *wireError {
	return &wireError{
		Severity:         "ERROR",
		Code:             "0A000",
		Message:          fmt.Sprintf("cannot execute command while portal %q is suspended; drain or close it first", portalName),
		preserveTxStatus: true,
	}
}

func (c *clientConn) closeResources() {
	c.cancelConn()
	c.cancelActiveQuery()
	for name, p := range c.portals {
		_ = p.abort()
		delete(c.portals, name)
	}
	for name, ps := range c.stmts {
		ps.close()
		delete(c.stmts, name)
	}
	c.rowDest = nil
	c.rowFields = nil
	c.frameBuf = nil
	if c.driverConn != nil {
		_ = c.driverConn.Close()
		c.driverConn = nil
	}
	c.writeMu.Lock()
	c.closed = true
	c.writeMu.Unlock()
	c.forceClose()
}

func (c *clientConn) safeSendFatalPanic() {
	defer func() {
		_ = recover()
	}()
	_ = c.writeAndFlushWithDeadline(encodeErrorResponse(wireError{
		Severity: "FATAL",
		Code:     "XX000",
		Message:  "internal server error",
	}), 2*time.Second)
}

func (c *clientConn) recoverPanic(r any) {
	if c.server != nil {
		c.server.logf("pgwire: recovered panic on connection pid=%d: %v\n%s", c.pid, r, debug.Stack())
	}
	c.safeSendFatalPanic()
}

func (c *clientConn) serve(ctx context.Context) {
	connCtx, connCancel := context.WithCancel(ctx)
	c.setConnCancel(connCancel)
	defer func() {
		connCancel()
		c.setConnCancel(nil)
		c.server.unregisterPreAuth(c)
		c.closeResources()
	}()
	defer func() {
		if r := recover(); r != nil {
			c.recoverPanic(r)
		}
	}()

	// Wake blocked socket reads/writes and cancel active queries promptly on ctx cancellation.
	stopCancel := context.AfterFunc(connCtx, func() {
		c.cancelActiveQuery()
		c.forceClose()
	})
	defer stopCancel()

	if connCtx.Err() != nil {
		return
	}

	// Single total pre-auth deadline bounding startup negotiation, TLS handshake,
	// and authentication exchanges so repeated SSL/GSS frames cannot stretch it.
	if c.server != nil && c.server.readTimeout > 0 {
		c.preAuthDeadline = time.Now().Add(c.server.readTimeout)
	}

	// 1. Startup negotiation (SSLRequest / GSSENCRequest / CancelRequest / StartupMessage).
	params, isCancel, err := c.handshake(connCtx)
	if err != nil {
		if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
			c.server.logf("pgwire: startup error from %s: %v", c.currentConn().RemoteAddr(), err)
		}
		return
	}
	if isCancel {
		return
	}

	c.user = params["user"]
	if c.user == "" {
		c.user = "postgres"
	} else if strings.TrimSpace(c.user) != c.user {
		_ = c.writeAndFlush(encodeErrorResponse(wireError{
			Severity: "FATAL",
			Code:     "28000",
			Message:  fmt.Sprintf("invalid role name %q", c.user),
		}))
		return
	}
	c.database = params["database"]
	if c.database == "" {
		c.database = c.user
	}
	c.appName = ""
	c.timeZone = "UTC"

	// 2. Authentication (still under pre-auth slot so stalled unauthenticated
	// clients cannot starve MaxConnections).
	if err := c.authenticate(connCtx); err != nil {
		return
	}
	c.preAuthDeadline = time.Time{}

	// 3. Enforce MaxConnections immediately after authentication succeeds and
	// before opening a SuperSQL session.
	if !c.server.acquireSlot() {
		_ = c.writeAndFlush(encodeErrorResponse(wireError{
			Severity: "FATAL",
			Code:     "53300",
			Message:  "sorry, too many clients already",
		}))
		return
	}
	defer c.server.releaseSlot()

	// 4. Open isolated SuperSQL session for this TCP connection.
	dc, err := c.server.connector.Connect(connCtx)
	if err != nil {
		_ = c.writeAndFlush(encodeErrorResponse(toWireError(err, "FATAL")))
		return
	}
	c.driverConn = dc

	// Fail-closed role authentication and session role binding before executing any startup SQL.
	if err := c.bindAuthenticatedRole(connCtx); err != nil {
		_ = c.writeAndFlush(encodeErrorResponse(toWireError(err, "FATAL")))
		return
	}

	// Apply safe startup session parameters via parameterized set_config; only
	// advertise c.timeZone / c.appName values that actually succeeded.
	c.applyStartupParams(connCtx, params)

	// 5. Promote from pre-auth tracking to active connection registry.
	c.server.registerConn(c)
	defer c.server.unregisterConn(c.pid)

	// 6. Send Backend startup parameters, BackendKeyData, and ReadyForQuery.
	if err := c.sendStartupParameters(); err != nil {
		return
	}

	// 7. Wire optional LISTEN/NOTIFY hook, broadcast drain, and session hub push.
	if c.server.cfg.NotifyHandler != nil {
		if cleanup := c.server.cfg.NotifyHandler(connCtx, c.pid, c.sendNotification); cleanup != nil {
			defer cleanup()
		}
	}
	if c.broadcastCh != nil {
		broadcastStop := make(chan struct{})
		broadcastDone := make(chan struct{})
		go func() {
			defer close(broadcastDone)
			defer func() {
				if r := recover(); r != nil {
					c.server.logf("pgwire: recovered panic in broadcast notifier pid=%d: %v\n%s", c.pid, r, debug.Stack())
				}
			}()
			for {
				select {
				case <-broadcastStop:
					return
				case <-connCtx.Done():
					return
				case n := <-c.broadcastCh:
					if err := c.sendNotification(n); err != nil {
						return
					}
				}
			}
		}()
		defer func() {
			close(broadcastStop)
			// Unblock any write/flush in progress on a stalled TCP peer before waiting.
			c.forceClose()
			<-broadcastDone
		}()
	}
	if sc, ok := c.driverConn.(notificationSignalConn); ok {
		if sig := sc.NotificationSignal(); sig != nil {
			watchCtx, cancelWatch := context.WithCancel(connCtx)
			watchDone := make(chan struct{})
			go func() {
				defer close(watchDone)
				defer func() {
					if r := recover(); r != nil {
						c.server.logf("pgwire: recovered panic in notification watcher pid=%d: %v\n%s", c.pid, r, debug.Stack())
					}
				}()
				for {
					if err := c.drainDriverNotificationsLocked(sc, true); err != nil {
						return
					}
					select {
					case <-watchCtx.Done():
						return
					case _, open := <-sig:
						if !open {
							_ = c.drainDriverNotificationsLocked(sc, true)
							return
						}
					}
				}
			}()
			defer func() {
				cancelWatch()
				// Unblock any write/flush in progress on a stalled TCP peer before waiting.
				c.forceClose()
				<-watchDone
			}()
		}
	} else if nc, ok := c.driverConn.(notificationDriverConn); ok {
		watchCtx, cancelWatch := context.WithCancel(connCtx)
		watchDone := make(chan struct{})
		go func() {
			defer close(watchDone)
			defer func() {
				if r := recover(); r != nil {
					c.server.logf("pgwire: recovered panic in notification watcher pid=%d: %v\n%s", c.pid, r, debug.Stack())
				}
			}()
			for {
				n, err := nc.WaitForNotification(watchCtx)
				if err != nil {
					return
				}
				pid := int32(n.PID)
				if pid == 0 {
					pid = c.pid
				}
				c.notifyMu.Lock()
				err = c.sendNotification(Notification{
					PID:     pid,
					Channel: n.Channel,
					Payload: n.Payload,
				})
				c.notifyMu.Unlock()
				if err != nil {
					return
				}
			}
		}()
		defer func() {
			cancelWatch()
			// Unblock any write/flush in progress on a stalled TCP peer before waiting.
			c.forceClose()
			<-watchDone
		}()
	}

	// 8. Main protocol command loop.
	c.commandLoop(connCtx)
}

func (c *clientConn) writeHandshakeByte(rc net.Conn, b byte) error {
	var dl time.Time
	if wt := c.effectiveWriteTimeout(); wt > 0 {
		dl = time.Now().Add(wt)
	}
	if pre := c.effectivePreAuthDeadline(); !pre.IsZero() && (dl.IsZero() || pre.Before(dl)) {
		dl = pre
	}
	if !dl.IsZero() {
		_ = rc.SetWriteDeadline(dl)
		defer func() { _ = rc.SetWriteDeadline(time.Time{}) }()
	}
	_, err := rc.Write([]byte{b})
	return err
}

func (c *clientConn) handshake(ctx context.Context) (map[string]string, bool, error) {
	var sawSSL, sawGSS, tlsUpgraded bool
	for {
		rc := c.currentConn()
		if dl := c.effectivePreAuthDeadline(); !dl.IsZero() {
			if !time.Now().Before(dl) {
				return nil, false, context.DeadlineExceeded
			}
			_ = rc.SetReadDeadline(dl)
		}
		pkt, err := readStartupPacket(rc)
		if err != nil {
			return nil, false, err
		}
		switch pkt.Code {
		case sslRequestCode:
			if sawSSL || tlsUpgraded {
				return nil, false, errors.New("repeated SSLRequest during startup")
			}
			sawSSL = true
			if c.server.cfg.TLSConfig != nil {
				if err := c.writeHandshakeByte(rc, 'S'); err != nil {
					return nil, false, err
				}
				_ = rc.SetReadDeadline(time.Time{})
				tlsConn := tls.Server(rc, c.server.cfg.TLSConfig.Clone())
				hsCtx := ctx
				var cancelHS context.CancelFunc
				if dl := c.effectivePreAuthDeadline(); !dl.IsZero() {
					hsCtx, cancelHS = context.WithDeadline(ctx, dl)
				}
				err := tlsConn.HandshakeContext(hsCtx)
				if cancelHS != nil {
					cancelHS()
				}
				if err != nil {
					return nil, false, err
				}
				if err := c.setConn(tlsConn); err != nil {
					return nil, false, err
				}
				tlsUpgraded = true
			} else {
				if err := c.writeHandshakeByte(rc, 'N'); err != nil {
					return nil, false, err
				}
			}
		case gssEncRequestCode:
			if sawGSS || tlsUpgraded {
				return nil, false, errors.New("repeated GSSENCRequest during startup")
			}
			sawGSS = true
			if err := c.writeHandshakeByte(rc, 'N'); err != nil {
				return nil, false, err
			}
		case cancelRequestCode:
			c.server.cancelQuery(pkt.PID, pkt.Secret)
			return nil, true, nil
		case protocolVersion30:
			_ = rc.SetReadDeadline(time.Time{})
			if (c.server.cfg.TLSConfig != nil || c.server.cfg.RequireTLS) && !tlsUpgraded {
				_ = c.writeAndFlush(encodeErrorResponse(wireError{
					Severity: "FATAL",
					Code:     "28000",
					Message:  "no pg_hba.conf entry for host, SSL off",
				}))
				return nil, false, errors.New("TLS required for client connection")
			}
			return pkt.Params, false, nil
		default:
			_ = c.writeAndFlush(encodeErrorResponse(wireError{
				Severity: "FATAL",
				Code:     "0A000",
				Message:  fmt.Sprintf("unsupported frontend protocol version %d.%d", pkt.Code>>16, pkt.Code&0xFFFF),
			}))
			return nil, false, fmt.Errorf("unsupported protocol code %d", pkt.Code)
		}
	}
}

func (c *clientConn) authenticate(ctx context.Context) error {
	authCtx := ctx
	if dl := c.effectivePreAuthDeadline(); !dl.IsZero() {
		var cancel context.CancelFunc
		authCtx, cancel = context.WithDeadline(ctx, dl)
		defer cancel()
	}
	switch {
	case c.server.cfg.PasswordLookup != nil:
		return c.authenticateSCRAM(authCtx, c.server.cfg.PasswordLookup)
	case c.server.cfg.AuthFunc != nil:
		return c.authenticateCleartext(authCtx)
	case c.server.cfg.Password != "":
		pw := c.server.cfg.Password
		return c.authenticateSCRAM(authCtx, func(_ context.Context, _, _ string) (string, error) {
			return pw, nil
		})
	default:
		return c.writeFrame(encodeAuthMessage(authTypeOk))
	}
}

func (c *clientConn) authenticateCleartext(ctx context.Context) error {
	if err := c.writeAndFlush(encodeAuthMessage(authTypeCleartextPassword)); err != nil {
		return err
	}
	msgType, body, err := c.readAuthFrame()
	if err != nil {
		return err
	}
	if msgType != 'p' {
		_ = c.writeAndFlush(encodeErrorResponse(wireError{
			Severity: "FATAL",
			Code:     "08P01",
			Message:  "expected PasswordMessage",
		}))
		return fmt.Errorf("expected password message, got %q", msgType)
	}
	password, _, ok := readCString(body, 0)
	if !ok {
		password = string(body)
	}
	if authErr := c.server.cfg.AuthFunc(ctx, c.user, c.database, password); authErr != nil {
		we := wireError{
			Severity: "FATAL",
			Code:     "28P01",
			Message:  fmt.Sprintf("password authentication failed for user %q", c.user),
		}
		var explicit *wireError
		if errors.As(authErr, &explicit) {
			we = *explicit
			we.Severity = "FATAL"
		} else if code := supersql.SQLState(authErr); code != "" {
			we.Code = code
			we.Message = authErr.Error()
		}
		_ = c.writeAndFlush(encodeErrorResponse(we))
		return authErr
	}
	return c.writeFrame(encodeAuthMessage(authTypeOk))
}

func (c *clientConn) applyStartupParams(ctx context.Context, params map[string]string) {
	apply := func(guc, val string) (string, bool) {
		if val == "" {
			return "", false
		}
		args := []driver.NamedValue{
			{Ordinal: 1, Value: guc},
			{Ordinal: 2, Value: val},
		}
		if queryer, ok := c.driverConn.(driver.QueryerContext); ok {
			rows, err := queryer.QueryContext(ctx, "SELECT set_config($1, $2, false)", args)
			if err != nil {
				return "", false
			}
			dest := make([]driver.Value, 1)
			if nextErr := rows.Next(dest); nextErr != nil {
				_ = rows.Close()
				return "", false
			}
			applied := val
			if s, ok := dest[0].(string); ok && s != "" {
				applied = s
			}
			if closeErr := rows.Close(); closeErr != nil {
				return "", false
			}
			return applied, true
		}
		if execer, ok := c.driverConn.(driver.ExecerContext); ok {
			if _, err := execer.ExecContext(ctx, "SELECT set_config($1, $2, false)", args); err != nil {
				return "", false
			}
			return val, true
		}
		return "", false
	}

	tz := params["TimeZone"]
	if tz == "" {
		tz = params["timezone"]
	}
	if tz != "" {
		if applied, ok := apply("TimeZone", tz); ok {
			c.timeZone = applied
		}
	}
	if sp := params["search_path"]; sp != "" {
		_, _ = apply("search_path", sp)
	}
	if app := params["application_name"]; app != "" {
		if applied, ok := apply("application_name", app); ok {
			c.appName = applied
		}
	}
}

func isBuiltinBootstrapSuperuser(user string) bool {
	return user == "" || user == "postgres" || user == "supersql" || user == "embedded"
}

type authenticatedUserBinder interface {
	BindAuthenticatedUser(context.Context, string) error
}

// bindAuthenticatedRole verifies and binds the SQL session to the authenticated
// username. Every non-empty username (including "postgres", "supersql", and
// "embedded") is checked against pg_catalog.pg_roles first so operator-managed
// rolcanlogin and rolsuper flags always take effect. Only if no matching catalog
// role exists AND the username is a built-in bootstrap superuser alias ("",
// "postgres", "supersql", "embedded") does it fall back to the built-in
// bootstrap superuser. Usernames with leading/trailing whitespace and reserved
// names ("default", "none") are rejected fail-closed with FATAL 28000.
func (c *clientConn) bindAuthenticatedRole(ctx context.Context) error {
	c.isSuperuser = false
	c.boundRole = ""
	if c.user != "" && strings.TrimSpace(c.user) != c.user {
		return &wireError{
			Severity: "FATAL",
			Code:     "28000",
			Message:  fmt.Sprintf("invalid role name %q", c.user),
		}
	}
	user := strings.ToLower(c.user)
	if user == "" {
		c.isSuperuser = true
		return nil
	}
	queryer, ok := c.driverConn.(driver.QueryerContext)
	if !ok {
		return &wireError{
			Severity: "FATAL",
			Code:     "28000",
			Message:  fmt.Sprintf("cannot authenticate role %q", c.user),
		}
	}
	rows, err := queryer.QueryContext(ctx,
		`SELECT rolsuper, rolcanlogin, oid FROM pg_catalog.pg_roles WHERE lower(rolname) = $1`,
		[]driver.NamedValue{{Ordinal: 1, Value: user}},
	)
	if err != nil {
		return &wireError{
			Severity: "FATAL",
			Code:     "28000",
			Message:  fmt.Sprintf("failed to authenticate role %q", c.user),
		}
	}
	var found bool
	var rolsuper bool
	var rolcanlogin bool
	var rolOID int64
	dest := make([]driver.Value, 3)
	if nextErr := rows.Next(dest); nextErr == nil {
		found = true
		if b, ok := dest[0].(bool); ok {
			rolsuper = b
		}
		if b, ok := dest[1].(bool); ok {
			rolcanlogin = b
		}
		switch v := dest[2].(type) {
		case int64:
			rolOID = v
		case uint32:
			rolOID = int64(v)
		case int32:
			rolOID = int64(v)
		}
	} else if !errors.Is(nextErr, io.EOF) {
		_ = rows.Close()
		return &wireError{
			Severity: "FATAL",
			Code:     "28000",
			Message:  fmt.Sprintf("failed to authenticate role %q", c.user),
		}
	}
	if closeErr := rows.Close(); closeErr != nil {
		return &wireError{
			Severity: "FATAL",
			Code:     "28000",
			Message:  fmt.Sprintf("failed to authenticate role %q", c.user),
		}
	}
	// The catalog synthesizes a default "embedded" principal row (OID 10) with
	// rolsuper=false; treat that synthetic bootstrap row as absent so the
	// built-in bootstrap superuser alias retains superuser privileges unless an
	// explicit catalog role exists.
	const defaultPrincipalOID = 10
	if found && user == "embedded" && rolOID == defaultPrincipalOID {
		found = false
	}
	if !found {
		if isBuiltinBootstrapSuperuser(user) {
			c.user = user
			c.isSuperuser = true
			return nil
		}
		return &wireError{
			Severity: "FATAL",
			Code:     "28000",
			Message:  fmt.Sprintf("role %q does not exist", c.user),
		}
	}
	if !rolcanlogin {
		return &wireError{
			Severity: "FATAL",
			Code:     "28000",
			Message:  fmt.Sprintf("role %q is not permitted to log in", c.user),
		}
	}
	trimmedUser := strings.TrimSpace(user)
	if trimmedUser == "default" || trimmedUser == "none" {
		return &wireError{
			Severity: "FATAL",
			Code:     "28000",
			Message:  fmt.Sprintf("role %q is not permitted to log in", c.user),
		}
	}
	binder, ok := c.driverConn.(authenticatedUserBinder)
	if !ok {
		return &wireError{
			Severity: "FATAL",
			Code:     "28000",
			Message:  fmt.Sprintf("cannot bind authenticated role %q", user),
		}
	}
	if err := binder.BindAuthenticatedUser(ctx, user); err != nil {
		return &wireError{
			Severity: "FATAL",
			Code:     "28000",
			Message:  fmt.Sprintf("failed to bind authenticated user %q: %v", user, err),
		}
	}
	c.user = user
	c.boundRole = user
	c.isSuperuser = rolsuper
	return nil
}

func (c *clientConn) sendStartupParameters() error {
	superVal := "on"
	if !c.isSuperuser {
		superVal = "off"
	}
	statusPairs := [][2]string{
		{"server_version", c.server.appVersion},
		{"server_encoding", "UTF8"},
		{"client_encoding", "UTF8"},
		{"DateStyle", "ISO, MDY"},
		{"TimeZone", c.timeZone},
		{"integer_datetimes", "on"},
		{"standard_conforming_strings", "on"},
		{"is_superuser", superVal},
		{"session_authorization", c.user},
		{"application_name", c.appName},
	}
	for _, kv := range statusPairs {
		if err := c.writeFrame(encodeParameterStatus(kv[0], kv[1])); err != nil {
			return err
		}
	}
	if err := c.writeFrame(encodeBackendKeyData(c.pid, c.secretKey)); err != nil {
		return err
	}
	if err := c.writeFrame(encodeReadyForQuery(c.txStatus)); err != nil {
		return err
	}
	return c.flush()
}

func (c *clientConn) commandLoop(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			c.recoverPanic(r)
		}
	}()
	for {
		if ctx.Err() != nil {
			return
		}
		rc := c.currentConn()
		// Apply IdleTimeout while waiting for the first byte of the next message.
		if c.server.idleTimeout > 0 {
			_ = rc.SetReadDeadline(time.Now().Add(c.server.idleTimeout))
		} else {
			_ = rc.SetReadDeadline(time.Time{})
		}
		msgType, err := c.br.ReadByte()
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				var netErr net.Error
				if !errors.As(err, &netErr) || !netErr.Timeout() {
					c.server.logf("pgwire: read error from %s: %v", rc.RemoteAddr(), err)
				}
			}
			return
		}

		// Apply ReadTimeout for the remainder of the incoming message frame.
		if c.server.readTimeout > 0 {
			_ = rc.SetReadDeadline(time.Now().Add(c.server.readTimeout))
		} else {
			_ = rc.SetReadDeadline(time.Time{})
		}
		var lenBuf [4]byte
		if _, err := io.ReadFull(c.br, lenBuf[:]); err != nil {
			return
		}
		rawLen := binary.BigEndian.Uint32(lenBuf[:])
		limit := uint32(maxMessageBytes)
		if msgType == 'p' {
			limit = maxPasswordMessageBytes
		}
		if rawLen < 4 || rawLen > limit {
			_ = c.writeAndFlush(encodeErrorResponse(wireError{
				Severity: "FATAL",
				Code:     "08P01",
				Message:  fmt.Sprintf("invalid frontend message length: %d", rawLen),
			}))
			return
		}
		body, err := readMessageBody(c.br, int(rawLen)-4)
		if err != nil {
			return
		}
		// Clear socket deadline while executing SQL so long-running queries are
		// governed by cancellation/statement timeouts rather than IdleTimeout.
		_ = rc.SetReadDeadline(time.Time{})

		switch msgType {
		case 'X': // Terminate
			return
		case 'Q': // Simple Query
			c.inError = false
			if err := c.handleSimpleQuery(ctx, body); err != nil {
				return
			}
		case 'S': // Sync
			c.inError = false
			if err := c.drainDriverNotifications(); err != nil {
				return
			}
			c.syncTxStatus()
			if err := c.writeAndFlush(encodeReadyForQuery(c.txStatus)); err != nil {
				return
			}
		case 'H': // Flush
			if err := c.flush(); err != nil {
				return
			}
		case 'P': // Parse
			if c.inError {
				continue
			}
			if err := c.handleParse(ctx, body); err != nil {
				c.inError = true
				if werr := c.writeFrame(encodeErrorResponse(toWireError(err, "ERROR"))); werr != nil {
					return
				}
			}
		case 'B': // Bind
			if c.inError {
				continue
			}
			if err := c.handleBind(ctx, body); err != nil {
				c.inError = true
				if werr := c.writeFrame(encodeErrorResponse(toWireError(err, "ERROR"))); werr != nil {
					return
				}
			}
		case 'D': // Describe
			if c.inError {
				continue
			}
			if err := c.handleDescribe(ctx, body); err != nil {
				c.inError = true
				if werr := c.writeFrame(encodeErrorResponse(toWireError(err, "ERROR"))); werr != nil {
					return
				}
			}
		case 'E': // Execute
			if c.inError {
				continue
			}
			if err := c.handleExecute(ctx, body); err != nil {
				c.inError = true
				if werr := c.writeFrame(encodeErrorResponse(toWireError(err, "ERROR"))); werr != nil {
					return
				}
			}
		case 'C': // Close
			if c.inError {
				continue
			}
			if err := c.handleClose(body); err != nil {
				c.inError = true
				if werr := c.writeFrame(encodeErrorResponse(toWireError(err, "ERROR"))); werr != nil {
					return
				}
			}
		default:
			_ = c.writeAndFlush(encodeErrorResponse(wireError{
				Severity: "FATAL",
				Code:     "08P01",
				Message:  fmt.Sprintf("unsupported frontend message type %q", msgType),
			}))
			return
		}
	}
}

// --- Transaction state tracking ---

type txStatusReporter interface {
	TransactionStatus() byte
}

func (c *clientConn) driverTxStatus() (byte, bool) {
	if c.hasActivePortalStream() {
		return 0, false
	}
	reporter, ok := c.driverConn.(txStatusReporter)
	if !ok {
		return 0, false
	}
	switch status := reporter.TransactionStatus(); status {
	case txStatusIdle, txStatusInTx, txStatusFailed:
		return status, true
	default:
		return 0, false
	}
}

func (c *clientConn) syncTxStatus() bool {
	status, ok := c.driverTxStatus()
	if !ok {
		return false
	}
	// Never downgrade a pgwire-aborted transaction ('E') back to 'T' on Sync,
	// Close, or post-query sync; only 'I' or a successful recovery statement
	// in updateTxStatusOnSuccess may clear 'E'.
	if c.txStatus == txStatusFailed && status == txStatusInTx {
		return true
	}
	c.txStatus = status
	return true
}

func (c *clientConn) shouldRewriteAbortedCommit(info txStmtInfo) bool {
	if c.txStatus != txStatusFailed || info.kind != txStmtCommit {
		return false
	}
	status, ok := c.driverTxStatus()
	return ok && status == txStatusInTx
}

func (c *clientConn) updateTxStatusOnSuccess(info txStmtInfo, tag string) {
	if status, ok := c.driverTxStatus(); ok {
		if c.txStatus == txStatusFailed && status == txStatusInTx && !isTxRecoveryStmt(info) {
			return
		}
		c.txStatus = status
		return
	}
	switch info.kind {
	case txStmtBegin:
		if c.txStatus == txStatusIdle {
			c.txStatus = txStatusInTx
		}
	case txStmtCommit, txStmtRollback:
		if info.chain {
			c.txStatus = txStatusInTx
		} else {
			c.txStatus = txStatusIdle
		}
	case txStmtRollbackTo:
		if c.txStatus == txStatusFailed || c.txStatus == txStatusInTx {
			c.txStatus = txStatusInTx
		}
	case txStmtPrepareTx:
		c.txStatus = txStatusIdle
	default:
		// Cross-check against returned command tag for statements like CALL/DO
		// or edge cases.
		upper := strings.ToUpper(strings.TrimSpace(tag))
		if upper == "BEGIN" || upper == "START TRANSACTION" {
			if c.txStatus == txStatusIdle {
				c.txStatus = txStatusInTx
			}
		} else if upper == "COMMIT" || upper == "ROLLBACK" {
			if info.kind == txStmtNone && c.txStatus != txStatusIdle {
				// Leave unchanged unless it was a transaction statement.
			}
		}
	}
}

func (c *clientConn) updateTxStatusOnError(info txStmtInfo, err error) {
	var we *wireError
	if errors.As(err, &we) && we.preserveTxStatus {
		return
	}
	if status, ok := c.driverTxStatus(); ok {
		switch status {
		case txStatusIdle, txStatusFailed:
			c.txStatus = status
			return
		case txStatusInTx:
			// A failed COMMIT AND CHAIN rolls back the old tx and starts a fresh
			// chained tx unless the commit outcome was indeterminate.
			if info.kind == txStmtCommit && info.chain && !errors.Is(err, storage.ErrCommitIndeterminate) {
				c.txStatus = txStatusInTx
				return
			}
			// Any other error while inside an active transaction (including
			// pgwire-side parse/decode/describe/encode failures before the SQL
			// engine marks failure) must abort the transaction block ('E').
			c.txStatus = txStatusFailed
			return
		}
	}
	state := supersql.SQLState(err)
	if state == "25P02" {
		c.txStatus = txStatusFailed
		return
	}
	if info.kind == txStmtCommit {
		if state == "25P01" {
			c.txStatus = txStatusIdle
			return
		}
		// Any failed COMMIT (deferred FK/UNIQUE/CHECK, trigger error, deadlock,
		// serialization error, etc.) except ErrCommitIndeterminate rolls back
		// and terminates the transaction block (or begins a chained tx if AND CHAIN).
		if !errors.Is(err, storage.ErrCommitIndeterminate) {
			if info.chain {
				c.txStatus = txStatusInTx
			} else {
				c.txStatus = txStatusIdle
			}
			return
		}
	}
	if info.kind == txStmtRollback && state == "25P01" {
		c.txStatus = txStatusIdle
		return
	}
	if c.txStatus == txStatusInTx {
		c.txStatus = txStatusFailed
	}
}

func isTxRecoveryStmt(info txStmtInfo) bool {
	return info.kind == txStmtRollback || info.kind == txStmtCommit || info.kind == txStmtRollbackTo
}

type parsedPreparer interface {
	PrepareParsedContext(ctx context.Context, query string, parsed *zpgparse.ExtendedParseResult) (driver.Stmt, error)
}

type parsedExecer interface {
	ExecParsedContext(ctx context.Context, query string, parsed *zpgparse.ExtendedParseResult, args []driver.NamedValue) (driver.Result, error)
}

type parsedQueryer interface {
	QueryParsedContext(ctx context.Context, query string, parsed *zpgparse.ExtendedParseResult, args []driver.NamedValue) (driver.Rows, error)
}

// --- Simple Query Protocol ('Q') ---

func (c *clientConn) handleSimpleQuery(ctx context.Context, body []byte) error {
	queryStr, _, ok := readCString(body, 0)
	if !ok {
		queryStr = string(body)
	}
	stmts, err := splitSimpleQueryExtended(queryStr)
	if err != nil {
		c.updateTxStatusOnError(txStmtInfo{}, err)
		if werr := c.writeFrame(encodeErrorResponse(toWireError(err, "ERROR"))); werr != nil {
			return werr
		}
		c.syncTxStatus()
		return c.writeAndFlush(encodeReadyForQuery(c.txStatus))
	}
	if len(stmts) == 0 {
		if werr := c.writeFrame(encodeEmptyQueryResponse()); werr != nil {
			return werr
		}
		c.syncTxStatus()
		return c.writeAndFlush(encodeReadyForQuery(c.txStatus))
	}

	for _, stmt := range stmts {
		txInfo := classifyTxStmt(stmt.raw)
		if c.txStatus == txStatusFailed && !isTxRecoveryStmt(txInfo) {
			err := &wireError{
				Severity: "ERROR",
				Code:     "25P02",
				Message:  "current transaction is aborted, commands ignored until end of transaction block",
			}
			if werr := c.writeFrame(encodeErrorResponse(*err)); werr != nil {
				return werr
			}
			break
		}
		if txInfo.kind == txStmtRollback || (c.txStatus == txStatusFailed && txInfo.kind == txStmtCommit) {
			c.closeStreamingPortals("")
		} else if active := c.activeStreamingPortal(""); active != nil {
			if werr := c.writeFrame(encodeErrorResponse(*portalBusyError(active.name))); werr != nil {
				return werr
			}
			break
		}
		if err := c.execSimpleStatement(ctx, stmt, txInfo); err != nil {
			c.updateTxStatusOnError(txInfo, err)
			if werr := c.writeFrame(encodeErrorResponse(toWireError(err, "ERROR"))); werr != nil {
				return werr
			}
			// Stop executing subsequent statements in the simple query string.
			break
		}
	}
	if err := c.drainDriverNotifications(); err != nil {
		return err
	}
	c.syncTxStatus()
	return c.writeAndFlush(encodeReadyForQuery(c.txStatus))
}

type notificationDrainer interface {
	DrainNotifications() []supersql.Notification
}

type notificationSignalConn interface {
	NotificationSignal() <-chan struct{}
	DrainNotifications() []supersql.Notification
}

type notificationDriverConn interface {
	WaitForNotification(ctx context.Context) (supersql.Notification, error)
	DrainNotifications() []supersql.Notification
}

func (c *clientConn) drainDriverNotificationsLocked(nd notificationDrainer, flush bool) error {
	c.notifyMu.Lock()
	defer c.notifyMu.Unlock()
	notifs := nd.DrainNotifications()
	if len(notifs) == 0 {
		return nil
	}
	for _, n := range notifs {
		pid := int32(n.PID)
		if pid == 0 {
			pid = c.pid
		}
		if err := c.writeFrame(encodeNotificationResponse(pid, n.Channel, n.Payload)); err != nil {
			return err
		}
	}
	if flush {
		return c.flush()
	}
	return nil
}

func (c *clientConn) drainDriverNotifications() error {
	nd, ok := c.driverConn.(notificationDrainer)
	if !ok {
		return nil
	}
	return c.drainDriverNotificationsLocked(nd, false)
}

func (c *clientConn) execSimpleStatement(ctx context.Context, stmt parsedSimpleStmt, txInfo txStmtInfo) error {
	execCtx, cancel := context.WithCancel(ctx)
	c.setActiveCancel(cancel)
	defer func() {
		c.setActiveCancel(nil)
		cancel()
	}()

	if stmtReturnsRows(stmt.raw) {
		var rows driver.Rows
		var err error
		if pq, ok := c.driverConn.(parsedQueryer); ok && stmt.parsed != nil {
			rows, err = pq.QueryParsedContext(execCtx, stmt.sql, stmt.parsed, nil)
		} else if queryer, ok := c.driverConn.(driver.QueryerContext); ok {
			rows, err = queryer.QueryContext(execCtx, stmt.sql, nil)
		} else {
			return &wireError{Severity: "ERROR", Code: "XX000", Message: "driver connection does not support QueryContext"}
		}
		if err != nil {
			return err
		}
		cols := extractRowColumns(rows, nil)
		if err := c.writeFrame(encodeRowDescription(cols)); err != nil {
			_ = rows.Close()
			return err
		}
		var rowCount int64
		for {
			dest := c.acquireRowDest(len(cols))
			if err := rows.Next(dest); err != nil {
				if errors.Is(err, io.EOF) {
					break
				}
				_ = rows.Close()
				return err
			}
			encErr, writeErr := c.writeDataRow(cols, dest)
			if encErr != nil {
				_ = rows.Close()
				return encErr
			}
			if writeErr != nil {
				_ = rows.Close()
				return writeErr
			}
			rowCount++
		}
		if err := rows.Close(); err != nil {
			return err
		}
		tag := formatRowCommandTag(stmtCommandVerb(stmt.raw), rowCount)
		c.updateTxStatusOnSuccess(txInfo, tag)
		return c.writeFrame(encodeCommandComplete(tag))
	}

	if c.shouldRewriteAbortedCommit(txInfo) {
		rollbackSQL := "ROLLBACK"
		if txInfo.chain {
			rollbackSQL = "ROLLBACK AND CHAIN"
		}
		execer, ok := c.driverConn.(driver.ExecerContext)
		if !ok {
			return &wireError{Severity: "ERROR", Code: "XX000", Message: "driver connection does not support ExecContext"}
		}
		if _, err := execer.ExecContext(execCtx, rollbackSQL, nil); err != nil {
			return err
		}
		c.updateTxStatusOnSuccess(txStmtInfo{kind: txStmtRollback, chain: txInfo.chain}, "ROLLBACK")
		return c.writeFrame(encodeCommandComplete("ROLLBACK"))
	}

	var res driver.Result
	var err error
	if pe, ok := c.driverConn.(parsedExecer); ok && stmt.parsed != nil {
		res, err = pe.ExecParsedContext(execCtx, stmt.sql, stmt.parsed, nil)
	} else if execer, ok := c.driverConn.(driver.ExecerContext); ok {
		res, err = execer.ExecContext(execCtx, stmt.sql, nil)
	} else {
		return &wireError{Severity: "ERROR", Code: "XX000", Message: "driver connection does not support ExecContext"}
	}
	if err != nil {
		return err
	}
	tag := extractCommandTag(res, stmt.raw)
	c.updateTxStatusOnSuccess(txInfo, tag)
	return c.writeFrame(encodeCommandComplete(tag))
}

// --- Extended Query Protocol ('P', 'B', 'D', 'E', 'C') ---

func (c *clientConn) handleParse(ctx context.Context, body []byte) error {
	stmtName, pos, ok := readCString(body, 0)
	if !ok {
		return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Parse message: missing statement name"}
	}
	queryStr, pos, ok := readCString(body, pos)
	if !ok {
		return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Parse message: missing query string"}
	}
	if len(body)-pos < 2 {
		return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Parse message: missing parameter count"}
	}
	numParamTypes := int(binary.BigEndian.Uint16(body[pos : pos+2]))
	if numParamTypes > maxWireParams {
		return tooManyParametersError(numParamTypes)
	}
	pos += 2
	if 4*numParamTypes > len(body)-pos {
		return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Parse message: truncated parameter OIDs"}
	}
	clientOIDs := make([]uint32, numParamTypes)
	for i := range numParamTypes {
		clientOIDs[i] = binary.BigEndian.Uint32(body[pos+4*i : pos+4*i+4])
	}

	if stmtName != "" {
		if _, exists := c.stmts[stmtName]; exists {
			return &wireError{
				Severity: "ERROR",
				Code:     "42P05",
				Message:  fmt.Sprintf("prepared statement %q already exists", stmtName),
			}
		}
	}
	if _, overwriting := c.stmts[stmtName]; !overwriting && c.server != nil && c.server.maxPreparedStmts > 0 && len(c.stmts) >= c.server.maxPreparedStmts {
		return &wireError{
			Severity: "ERROR",
			Code:     "54000",
			Message:  "too many prepared statements",
		}
	}

	parsed, raw, err := parseSingleStatementExtended(queryStr)
	if err != nil {
		c.updateTxStatusOnError(txStmtInfo{}, err)
		return err
	}

	txInfo := classifyTxStmt(raw)
	analysis, err := analyzeParams(raw)
	if err != nil {
		c.updateTxStatusOnError(txInfo, err)
		return err
	}
	if analysis.maxParam > maxWireParams {
		err := tooManyParametersError(analysis.maxParam)
		c.updateTxStatusOnError(txInfo, err)
		return err
	}

	ps := &preparedStmt{
		name:            stmtName,
		sql:             queryStr,
		raw:             raw,
		parsed:          parsed,
		isEmpty:         raw == nil,
		returnsRows:     stmtReturnsRows(raw),
		verb:            stmtCommandVerb(raw),
		txInfo:          txInfo,
		clientParamOIDs: clientOIDs,
		analysis:        analysis,
	}

	// If in a failed transaction block, only transaction recovery commands may
	// proceed through Parse (PostgreSQL reports 25P02 for all other statements).
	if c.txStatus == txStatusFailed && !ps.isEmpty && !isTxRecoveryStmt(ps.txInfo) {
		return &wireError{
			Severity: "ERROR",
			Code:     "25P02",
			Message:  "current transaction is aborted, commands ignored until end of transaction block",
		}
	}

	if !ps.isEmpty {
		if ps.txInfo.kind == txStmtRollback || (c.txStatus == txStatusFailed && ps.txInfo.kind == txStmtCommit) {
			c.closeStreamingPortals("")
		} else if active := c.activeStreamingPortal(""); active != nil {
			return portalBusyError(active.name)
		}
		if pp, ok := c.driverConn.(parsedPreparer); ok && ps.parsed != nil {
			dStmt, err := pp.PrepareParsedContext(ctx, queryStr, ps.parsed)
			if err != nil {
				c.updateTxStatusOnError(ps.txInfo, err)
				return err
			}
			ps.driverStmt = dStmt
		} else if preparer, ok := c.driverConn.(driver.ConnPrepareContext); ok {
			dStmt, err := preparer.PrepareContext(ctx, queryStr)
			if err != nil {
				c.updateTxStatusOnError(ps.txInfo, err)
				return err
			}
			ps.driverStmt = dStmt
		}
	}

	// Overwrite unnamed statement cleanly.
	if old, exists := c.stmts[stmtName]; exists {
		old.close()
	}
	c.stmts[stmtName] = ps
	return c.writeFrame(encodeParseComplete())
}

func (c *clientConn) handleBind(ctx context.Context, body []byte) error {
	portalName, pos, ok := readCString(body, 0)
	if !ok {
		return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Bind message: missing portal name"}
	}
	stmtName, pos, ok := readCString(body, pos)
	if !ok {
		return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Bind message: missing statement name"}
	}
	ps, exists := c.stmts[stmtName]
	if !exists {
		return &wireError{
			Severity: "ERROR",
			Code:     "26000",
			Message:  fmt.Sprintf("prepared statement %q does not exist", stmtName),
		}
	}
	if portalName != "" {
		if _, exists := c.portals[portalName]; exists {
			return &wireError{
				Severity: "ERROR",
				Code:     "42P03",
				Message:  fmt.Sprintf("cursor %q already exists", portalName),
			}
		}
	}
	if _, overwriting := c.portals[portalName]; !overwriting && c.server != nil && c.server.maxPortals > 0 && len(c.portals) >= c.server.maxPortals {
		return &wireError{
			Severity: "ERROR",
			Code:     "54000",
			Message:  "too many open portals",
		}
	}

	if len(body)-pos < 2 {
		return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Bind message: missing param format count"}
	}
	numParamFormats := int(binary.BigEndian.Uint16(body[pos : pos+2]))
	pos += 2
	if 2*numParamFormats > len(body)-pos {
		return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Bind message: truncated param formats"}
	}
	paramFormats := make([]int16, numParamFormats)
	for i := range numParamFormats {
		paramFormats[i] = int16(binary.BigEndian.Uint16(body[pos+2*i : pos+2*i+2]))
	}
	pos += 2 * numParamFormats

	if len(body)-pos < 2 {
		return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Bind message: missing param value count"}
	}
	numParams := int(binary.BigEndian.Uint16(body[pos : pos+2]))
	if numParams > maxWireParams {
		return tooManyParametersError(numParams)
	}
	pos += 2
	rawParams := make([][]byte, numParams)
	hasBinaryParam := false
	for i := range numParams {
		if len(body)-pos < 4 {
			return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Bind message: truncated param length"}
		}
		pLen := int(int32(binary.BigEndian.Uint32(body[pos : pos+4])))
		pos += 4
		if pLen == -1 {
			rawParams[i] = nil
			continue
		}
		if pLen < 0 || pLen > len(body)-pos {
			return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Bind message: truncated param payload"}
		}
		rawParams[i] = body[pos : pos+pLen]
		pos += pLen
		if paramFormatForIndex(paramFormats, i) == formatBinary {
			hasBinaryParam = true
		}
	}

	if len(body)-pos < 2 {
		return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Bind message: missing result format count"}
	}
	numResultFormats := int(binary.BigEndian.Uint16(body[pos : pos+2]))
	pos += 2
	if 2*numResultFormats > len(body)-pos {
		return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Bind message: truncated result formats"}
	}
	resultFormats := make([]int16, numResultFormats)
	for i := range numResultFormats {
		fc := int16(binary.BigEndian.Uint16(body[pos+2*i : pos+2*i+2]))
		if fc != formatText && fc != formatBinary {
			return &wireError{
				Severity: "ERROR",
				Code:     "08P01",
				Message:  fmt.Sprintf("unsupported result format code: %d", fc),
			}
		}
		resultFormats[i] = fc
	}

	if c.txStatus == txStatusFailed && !ps.isEmpty && !isTxRecoveryStmt(ps.txInfo) {
		return &wireError{
			Severity: "ERROR",
			Code:     "25P02",
			Message:  "current transaction is aborted, commands ignored until end of transaction block",
		}
	}

	// PG semantics: unnamed Bind replaces any existing unnamed portal first,
	// releasing its stream cleanly (without aborting an active transaction)
	// before probing parameter types.
	if portalName == "" {
		if old, exists := c.portals[""]; exists {
			_ = old.close()
			delete(c.portals, "")
		}
	}
	if ps.txInfo.kind == txStmtRollback || (c.txStatus == txStatusFailed && ps.txInfo.kind == txStmtCommit) {
		c.closeStreamingPortals("")
	}

	if ps.described && ps.hasColumns {
		if err := validateResultFormats(ps.columns, resultFormats); err != nil {
			c.updateTxStatusOnError(ps.txInfo, err)
			return err
		}
	}

	// Resolve parameter OIDs when needed (already described, or binary params present).
	paramOIDs := ps.paramOIDs
	if len(paramOIDs) < numParams {
		if hasBinaryParam || !ps.described {
			var err error
			paramOIDs, err = c.resolveParamOIDs(ctx, ps)
			if err != nil {
				c.updateTxStatusOnError(ps.txInfo, err)
				return err
			}
		}
	}

	args := make([]driver.NamedValue, numParams)
	for i := range numParams {
		fmtCode := paramFormatForIndex(paramFormats, i)
		var oid uint32
		if i < len(paramOIDs) {
			oid = paramOIDs[i]
		} else if i < len(ps.clientParamOIDs) {
			oid = ps.clientParamOIDs[i]
		}
		val, err := decodeParam(oid, fmtCode, rawParams[i])
		if err != nil {
			c.updateTxStatusOnError(ps.txInfo, err)
			return err
		}
		args[i] = driver.NamedValue{Ordinal: i + 1, Value: val}
	}

	if old, exists := c.portals[portalName]; exists {
		_ = old.close()
	}
	c.portals[portalName] = &portal{
		name:          portalName,
		stmt:          ps,
		args:          args,
		resultFormats: resultFormats,
	}
	return c.writeFrame(encodeBindComplete())
}

func paramFormatForIndex(formats []int16, idx int) int16 {
	if len(formats) == 0 {
		return formatText
	}
	if len(formats) == 1 {
		return formats[0]
	}
	if idx >= 0 && idx < len(formats) {
		return formats[idx]
	}
	return formatText
}

func (c *clientConn) handleDescribe(ctx context.Context, body []byte) error {
	if len(body) < 2 {
		return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Describe message"}
	}
	targetType := body[0]
	name, _, ok := readCString(body, 1)
	if !ok {
		return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Describe message: missing name"}
	}

	switch targetType {
	case 'S':
		ps, exists := c.stmts[name]
		if !exists {
			return &wireError{
				Severity: "ERROR",
				Code:     "26000",
				Message:  fmt.Sprintf("prepared statement %q does not exist", name),
			}
		}
		if !ps.described || !c.hasActivePortalStream() {
			if err := c.describeStatement(ctx, ps, nil); err != nil {
				c.updateTxStatusOnError(ps.txInfo, err)
				return err
			}
		}
		if err := c.writeFrame(encodeParameterDescription(ps.paramOIDs)); err != nil {
			return err
		}
		if !ps.hasColumns {
			return c.writeFrame(encodeNoData())
		}
		return c.writeFrame(encodeRowDescription(ps.columns))

	case 'P':
		p, exists := c.portals[name]
		if !exists {
			return &wireError{
				Severity: "ERROR",
				Code:     "34000",
				Message:  fmt.Sprintf("portal %q does not exist", name),
			}
		}
		if p.started && len(p.cols) > 0 {
			if err := validateColumnFormats(p.cols); err != nil {
				c.updateTxStatusOnError(p.stmt.txInfo, err)
				return err
			}
			return c.writeFrame(encodeRowDescription(p.cols))
		}
		if !p.stmt.described {
			if err := c.describeStatement(ctx, p.stmt, p.args); err != nil {
				c.updateTxStatusOnError(p.stmt.txInfo, err)
				return err
			}
		}
		if !p.stmt.hasColumns {
			return c.writeFrame(encodeNoData())
		}
		cols := make([]columnDesc, len(p.stmt.columns))
		for i, col := range p.stmt.columns {
			col.FormatCode = p.resultFormat(i)
			cols[i] = col
		}
		if err := validateColumnFormats(cols); err != nil {
			c.updateTxStatusOnError(p.stmt.txInfo, err)
			return err
		}
		return c.writeFrame(encodeRowDescription(cols))

	default:
		return &wireError{
			Severity: "ERROR",
			Code:     "08P01",
			Message:  fmt.Sprintf("invalid Describe target type %q", targetType),
		}
	}
}

func (c *clientConn) handleExecute(ctx context.Context, body []byte) error {
	portalName, pos, ok := readCString(body, 0)
	if !ok || len(body)-pos < 4 {
		return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Execute message"}
	}
	maxRows := int(int32(binary.BigEndian.Uint32(body[pos : pos+4])))
	p, exists := c.portals[portalName]
	if !exists {
		return &wireError{
			Severity: "ERROR",
			Code:     "34000",
			Message:  fmt.Sprintf("portal %q does not exist", portalName),
		}
	}
	if p.stmt.isEmpty {
		return c.writeFrame(encodeEmptyQueryResponse())
	}
	if p.completed {
		return c.writeFrame(encodeCommandComplete(formatRowCommandTag(p.stmt.verb, 0)))
	}
	if c.txStatus == txStatusFailed && !isTxRecoveryStmt(p.stmt.txInfo) {
		return &wireError{
			Severity: "ERROR",
			Code:     "25P02",
			Message:  "current transaction is aborted, commands ignored until end of transaction block",
		}
	}
	if p.stmt.txInfo.kind == txStmtRollback || (c.txStatus == txStatusFailed && p.stmt.txInfo.kind == txStmtCommit) {
		c.closeStreamingPortals(portalName)
	} else if active := c.activeStreamingPortal(portalName); active != nil {
		return portalBusyError(active.name)
	}

	if !p.stmt.returnsRows {
		execCtx, cancel := context.WithCancel(ctx)
		c.setActiveCancel(cancel)
		defer func() {
			c.setActiveCancel(nil)
			cancel()
		}()
		if c.shouldRewriteAbortedCommit(p.stmt.txInfo) {
			rollbackSQL := "ROLLBACK"
			if p.stmt.txInfo.chain {
				rollbackSQL = "ROLLBACK AND CHAIN"
			}
			execer, ok := c.driverConn.(driver.ExecerContext)
			if !ok {
				return &wireError{Severity: "ERROR", Code: "XX000", Message: "driver connection does not support ExecContext"}
			}
			if _, err := execer.ExecContext(execCtx, rollbackSQL, nil); err != nil {
				c.updateTxStatusOnError(txStmtInfo{kind: txStmtRollback, chain: p.stmt.txInfo.chain}, err)
				return err
			}
			p.started = true
			p.completed = true
			c.updateTxStatusOnSuccess(txStmtInfo{kind: txStmtRollback, chain: p.stmt.txInfo.chain}, "ROLLBACK")
			return c.writeFrame(encodeCommandComplete("ROLLBACK"))
		}
		var res driver.Result
		var err error
		if stmtExec, ok := p.stmt.driverStmt.(driver.StmtExecContext); ok && p.stmt.driverStmt != nil {
			res, err = stmtExec.ExecContext(execCtx, p.args)
		} else if pe, ok := c.driverConn.(parsedExecer); ok && p.stmt.parsed != nil {
			res, err = pe.ExecParsedContext(execCtx, p.stmt.sql, p.stmt.parsed, p.args)
		} else if execer, ok := c.driverConn.(driver.ExecerContext); ok {
			res, err = execer.ExecContext(execCtx, p.stmt.sql, p.args)
		} else {
			return &wireError{Severity: "ERROR", Code: "XX000", Message: "driver connection does not support ExecContext"}
		}
		if err != nil {
			c.updateTxStatusOnError(p.stmt.txInfo, err)
			return err
		}
		p.started = true
		p.completed = true
		tag := extractCommandTag(res, p.stmt.raw)
		c.updateTxStatusOnSuccess(p.stmt.txInfo, tag)
		return c.writeFrame(encodeCommandComplete(tag))
	}

	// Row-returning portal: keep its cancelable context alive across
	// PortalSuspended ('s') calls until the portal finishes or is closed.
	if !p.started {
		p.ctx, p.cancel = context.WithCancel(ctx)
	}
	c.setActiveCancel(p.cancel)
	defer c.setActiveCancel(nil)

	if !p.started {
		var rows driver.Rows
		var err error
		if stmtQuery, ok := p.stmt.driverStmt.(driver.StmtQueryContext); ok && p.stmt.driverStmt != nil {
			rows, err = stmtQuery.QueryContext(p.ctx, p.args)
		} else if pq, ok := c.driverConn.(parsedQueryer); ok && p.stmt.parsed != nil {
			rows, err = pq.QueryParsedContext(p.ctx, p.stmt.sql, p.stmt.parsed, p.args)
		} else if queryer, ok := c.driverConn.(driver.QueryerContext); ok {
			rows, err = queryer.QueryContext(p.ctx, p.stmt.sql, p.args)
		} else {
			_ = p.abort()
			return &wireError{Severity: "ERROR", Code: "XX000", Message: "driver connection does not support QueryContext"}
		}
		if err != nil {
			_ = p.abort()
			c.updateTxStatusOnError(p.stmt.txInfo, err)
			return err
		}
		cols := extractRowColumns(rows, p.resultFormats)
		p.rows = rows
		p.cols = cols
		if err := validateColumnFormats(cols); err != nil {
			_ = p.close()
			p.completed = true
			c.updateTxStatusOnError(p.stmt.txInfo, err)
			return err
		}
		p.started = true
	}

	var emitted int
	for {
		if maxRows > 0 && emitted >= maxRows {
			return c.writeFrame(encodePortalSuspended())
		}
		dest := c.acquireRowDest(len(p.cols))
		if err := p.rows.Next(dest); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			_ = p.close()
			p.completed = true
			c.updateTxStatusOnError(p.stmt.txInfo, err)
			return err
		}
		encErr, writeErr := c.writeDataRow(p.cols, dest)
		if encErr != nil {
			_ = p.close()
			p.completed = true
			c.updateTxStatusOnError(p.stmt.txInfo, encErr)
			return encErr
		}
		if writeErr != nil {
			_ = p.abort()
			p.completed = true
			return writeErr
		}
		emitted++
		p.totalRows++
	}

	closeErr := p.close()
	p.completed = true
	if closeErr != nil {
		c.updateTxStatusOnError(p.stmt.txInfo, closeErr)
		return closeErr
	}
	tag := formatRowCommandTag(p.stmt.verb, p.totalRows)
	c.updateTxStatusOnSuccess(p.stmt.txInfo, tag)
	return c.writeFrame(encodeCommandComplete(tag))
}

func (c *clientConn) handleClose(body []byte) error {
	if len(body) < 2 {
		return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Close message"}
	}
	targetType := body[0]
	name, _, ok := readCString(body, 1)
	if !ok {
		return &wireError{Severity: "ERROR", Code: "08P01", Message: "malformed Close message: missing name"}
	}
	switch targetType {
	case 'S':
		if ps, exists := c.stmts[name]; exists {
			ps.close()
			delete(c.stmts, name)
		}
	case 'P':
		if p, exists := c.portals[name]; exists {
			_ = p.close()
			delete(c.portals, name)
			c.syncTxStatus()
		}
	default:
		return &wireError{
			Severity: "ERROR",
			Code:     "08P01",
			Message:  fmt.Sprintf("invalid Close target type %q", targetType),
		}
	}
	return c.writeFrame(encodeCloseComplete())
}

// --- Statement Describe & Parameter OID Resolution ---

func (c *clientConn) resolveParamOIDs(ctx context.Context, ps *preparedStmt) ([]uint32, error) {
	count := max(len(ps.clientParamOIDs), ps.analysis.maxParam)
	if count == 0 {
		return nil, nil
	}
	if count < 0 || count > maxWireParams {
		return nil, tooManyParametersError(count)
	}
	oids := make([]uint32, count)
	for i := range count {
		if i < len(ps.clientParamOIDs) && ps.clientParamOIDs[i] != 0 {
			oids[i] = ps.clientParamOIDs[i]
			continue
		}
		if explicit, ok := ps.analysis.explicitOIDs[i+1]; ok && explicit != 0 {
			oids[i] = explicit
		}
	}

	// Resolve remaining parameters using table column hints when available.
	if len(ps.analysis.colHints) > 0 && c.txStatus != txStatusFailed {
		tableCache := make(map[string][]columnDesc)
		for pnum, hint := range ps.analysis.colHints {
			if pnum < 1 || pnum > count || oids[pnum-1] != 0 {
				continue
			}
			if active := c.activeStreamingPortal(""); active != nil {
				return nil, portalBusyError(active.name)
			}
			key := hint.table.qualifiedSQL()
			cols, cached := tableCache[key]
			if !cached {
				cols = c.probeTableColumns(ctx, key)
				tableCache[key] = cols
			}
			if len(cols) == 0 {
				continue
			}
			if hint.colName != "" {
				for _, col := range cols {
					if strings.EqualFold(col.Name, hint.colName) {
						oids[pnum-1] = col.TypeOID
						break
					}
				}
			} else if hint.colIndex >= 0 && hint.colIndex < len(cols) {
				oids[pnum-1] = cols[hint.colIndex].TypeOID
			}
		}
	}
	return oids, nil
}

func (c *clientConn) probeTableColumns(ctx context.Context, qualifiedTable string) []columnDesc {
	cols, err := c.runProtectedProbe(ctx, "SELECT * FROM "+qualifiedTable+" WHERE false", nil)
	if err != nil {
		return nil
	}
	return cols
}

func (c *clientConn) describeStatement(ctx context.Context, ps *preparedStmt, boundArgs []driver.NamedValue) error {
	if ps.isEmpty {
		ps.paramOIDs = nil
		ps.columns = nil
		ps.hasColumns = false
		ps.described = true
		return nil
	}
	if c.txStatus == txStatusFailed && !isTxRecoveryStmt(ps.txInfo) {
		return &wireError{
			Severity: "ERROR",
			Code:     "25P02",
			Message:  "current transaction is aborted, commands ignored until end of transaction block",
		}
	}

	paramOIDs, err := c.resolveParamOIDs(ctx, ps)
	if err != nil {
		return err
	}
	ps.paramOIDs = paramOIDs

	if !ps.returnsRows {
		ps.columns = nil
		ps.hasColumns = false
		ps.described = true
		return nil
	}

	if staticCols, isStatic := staticDescribeColumns(ps.raw); isStatic {
		ps.columns = staticCols
		ps.hasColumns = len(staticCols) > 0
		ps.described = true
		return nil
	}

	var (
		probeSQL        string
		probeParamCount int
	)
	if _, isDescriber := c.driverConn.(queryDescriber); isDescriber {
		var ok bool
		probeSQL, ok = buildDirectDescribeSQL(ps.raw, ps.sql)
		if !ok {
			ps.columns = nil
			ps.hasColumns = false
			ps.described = true
			return nil
		}
		probeParamCount = len(ps.paramOIDs)
	} else {
		var ok bool
		_, probeSQL, ok = buildDescribeProbe(ps.raw, ps.sql)
		if !ok {
			ps.columns = nil
			ps.hasColumns = false
			ps.described = true
			return nil
		}
		// Only pass parameters actually referenced by the synthetic fallback probe
		// (e.g. SELECT <returning> FROM <table> WHERE false for INSERT ... RETURNING).
		probeParamCount = len(ps.paramOIDs)
		if probeRaw, parseErr := parseSingleStatement(probeSQL); parseErr == nil {
			probeAnalysis, err := analyzeParams(probeRaw)
			if err != nil {
				return err
			}
			probeParamCount = probeAnalysis.maxParam
		}
	}
	if probeParamCount > maxWireParams {
		return tooManyParametersError(probeParamCount)
	}
	var probeOIDs []uint32
	if probeParamCount > 0 {
		probeOIDs = make([]uint32, probeParamCount)
		copy(probeOIDs, ps.paramOIDs)
	}
	var probeArgs []driver.NamedValue
	if probeParamCount > 0 {
		if len(boundArgs) >= probeParamCount {
			probeArgs = boundArgs[:probeParamCount]
		} else {
			probeArgs = buildProbeArgs(probeOIDs, false)
		}
	}
	cols, err := c.runProtectedProbe(ctx, probeSQL, probeArgs)
	if err != nil && boundArgs == nil && len(probeOIDs) > 0 {
		// Retry with empty-string fallback for completely untyped parameters
		// (e.g. "SELECT $1") so SuperSQL binds them as text like PostgreSQL.
		fallbackArgs := buildProbeArgs(probeOIDs, true)
		if retryCols, retryErr := c.runProtectedProbe(ctx, probeSQL, fallbackArgs); retryErr == nil {
			cols = retryCols
			err = nil
		}
	}
	if err != nil {
		return err
	}
	ps.columns = cols
	ps.hasColumns = len(cols) > 0
	ps.described = true
	return nil
}

func buildProbeArgs(paramOIDs []uint32, stringFallback bool) []driver.NamedValue {
	args := make([]driver.NamedValue, len(paramOIDs))
	for i, oid := range paramOIDs {
		var val driver.Value
		if stringFallback && oid == 0 {
			val = ""
		} else {
			val = nil
		}
		args[i] = driver.NamedValue{Ordinal: i + 1, Value: val}
	}
	return args
}

type queryDescriber interface {
	DescribeQuery(ctx context.Context, query string, args []driver.NamedValue) (names []string, oids []uint32, mods []int32, err error)
}

// runProtectedProbe extracts exact result column metadata for a Describe probe.
// When the driver connection supports bind-only DescribeQuery, it binds against
// the catalog snapshot without acquiring data-table locks (so Describe never
// blocks on or pollutes row locks in concurrent transactions). Otherwise it
// falls back to a 0-row SELECT probe wrapped in a SAVEPOINT inside active
// transactions.
func (c *clientConn) runProtectedProbe(ctx context.Context, probeSQL string, args []driver.NamedValue) ([]columnDesc, error) {
	if active := c.activeStreamingPortal(""); active != nil {
		return nil, portalBusyError(active.name)
	}
	if describer, ok := c.driverConn.(queryDescriber); ok {
		names, oids, mods, err := describer.DescribeQuery(ctx, probeSQL, args)
		if err != nil {
			return nil, err
		}
		cols := make([]columnDesc, len(names))
		for i, name := range names {
			var oid uint32 = oidText
			var mod int32 = -1
			if i < len(oids) && oids[i] != 0 {
				oid = oids[i]
				if i < len(mods) {
					mod = mods[i]
				}
			}
			if oid == oidUnknown {
				oid = oidText
			}
			cols[i] = columnDesc{
				Name:       name,
				TypeOID:    oid,
				TypeSize:   typeSize(oid),
				TypeMod:    mod,
				FormatCode: formatText,
			}
		}
		return cols, nil
	}
	queryer, ok := c.driverConn.(driver.QueryerContext)
	if !ok {
		return nil, &wireError{Severity: "ERROR", Code: "XX000", Message: "driver connection does not support QueryContext"}
	}
	execer, hasExec := c.driverConn.(driver.ExecerContext)
	useSavepoint := c.txStatus == txStatusInTx && hasExec
	if useSavepoint {
		if _, err := execer.ExecContext(ctx, "SAVEPOINT _pgwire_desc", nil); err != nil {
			useSavepoint = false
		}
	}
	rows, err := queryer.QueryContext(ctx, probeSQL, args)
	if err != nil {
		if useSavepoint {
			_, _ = execer.ExecContext(ctx, "ROLLBACK TO SAVEPOINT _pgwire_desc", nil)
			_, _ = execer.ExecContext(ctx, "RELEASE SAVEPOINT _pgwire_desc", nil)
		}
		return nil, err
	}
	cols := extractRowColumns(rows, nil)
	closeErr := rows.Close()
	if useSavepoint {
		_, _ = execer.ExecContext(ctx, "ROLLBACK TO SAVEPOINT _pgwire_desc", nil)
		_, _ = execer.ExecContext(ctx, "RELEASE SAVEPOINT _pgwire_desc", nil)
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return cols, nil
}

// --- Row & CommandTag Helpers ---

type oidColumnProvider interface {
	ColumnOIDs() ([]uint32, []int32)
}

type singleOIDColumnProvider interface {
	ColumnTypeOID(index int) (uint32, int32)
}

type commandTagProvider interface {
	CommandTag() string
}

func extractRowColumns(rows driver.Rows, resultFormats []int16) []columnDesc {
	names := rows.Columns()
	cols := make([]columnDesc, len(names))
	var oids []uint32
	var mods []int32
	if p, ok := rows.(oidColumnProvider); ok {
		oids, mods = p.ColumnOIDs()
	}
	single, hasSingle := rows.(singleOIDColumnProvider)
	for i, name := range names {
		var oid uint32 = oidText
		var mod int32 = -1
		if i < len(oids) && oids[i] != 0 {
			oid = oids[i]
			if i < len(mods) {
				mod = mods[i]
			}
		} else if hasSingle {
			if sOID, sMod := single.ColumnTypeOID(i); sOID != 0 {
				oid = sOID
				mod = sMod
			}
		}
		if oid == oidUnknown {
			oid = oidText
		}
		fmtCode := formatText
		if len(resultFormats) == 1 {
			fmtCode = resultFormats[0]
		} else if i < len(resultFormats) {
			fmtCode = resultFormats[i]
		}
		cols[i] = columnDesc{
			Name:       name,
			TypeOID:    oid,
			TypeSize:   typeSize(oid),
			TypeMod:    mod,
			FormatCode: fmtCode,
		}
	}
	return cols
}

func validateColumnFormats(cols []columnDesc) error {
	for _, col := range cols {
		if col.FormatCode == formatBinary && !supportsBinaryOutput(col.TypeOID) {
			return &wireError{
				Severity: "ERROR",
				Code:     "0A000",
				Message:  fmt.Sprintf("binary output format not supported for column %q (type OID %d)", col.Name, col.TypeOID),
			}
		}
	}
	return nil
}

func validateResultFormats(cols []columnDesc, resultFormats []int16) error {
	for i, col := range cols {
		if paramFormatForIndex(resultFormats, i) == formatBinary && !supportsBinaryOutput(col.TypeOID) {
			return &wireError{
				Severity: "ERROR",
				Code:     "0A000",
				Message:  fmt.Sprintf("binary output format not supported for column %q (type OID %d)", col.Name, col.TypeOID),
			}
		}
	}
	return nil
}

func (c *clientConn) acquireRowDest(n int) []driver.Value {
	if cap(c.rowDest) < n {
		c.rowDest = make([]driver.Value, n)
	} else {
		c.rowDest = c.rowDest[:n]
		clear(c.rowDest)
	}
	return c.rowDest
}

func (c *clientConn) encodeRowFieldsInto(cols []columnDesc, values []driver.Value) ([][]byte, error) {
	if cap(c.rowFields) < len(cols) {
		c.rowFields = make([][]byte, len(cols))
	} else {
		c.rowFields = c.rowFields[:len(cols)]
	}
	for i, col := range cols {
		var v driver.Value
		if i < len(values) {
			v = values[i]
		}
		enc, err := encodeResultValue(col.TypeOID, col.FormatCode, v)
		if err != nil {
			clear(c.rowFields)
			return nil, err
		}
		c.rowFields[i] = enc
	}
	return c.rowFields, nil
}

func (c *clientConn) writeDataRow(cols []columnDesc, values []driver.Value) (encodeErr error, writeErr error) {
	fields, err := c.encodeRowFieldsInto(cols, values)
	if err != nil {
		return err, nil
	}
	c.frameBuf = appendDataRow(c.frameBuf[:0], fields)
	clear(fields)
	if err := c.writeFrame(c.frameBuf); err != nil {
		return nil, err
	}
	const maxRetainedFrameBuf = 256 * 1024
	if cap(c.frameBuf) > maxRetainedFrameBuf {
		c.frameBuf = nil
	}
	return nil, nil
}

func extractCommandTag(res driver.Result, raw *zpgparse.RawStmt) string {
	if res != nil {
		if tp, ok := res.(commandTagProvider); ok {
			if tag := strings.TrimSpace(tp.CommandTag()); tag != "" {
				return tag
			}
		}
		rows, _ := res.RowsAffected()
		verb := stmtCommandVerb(raw)
		return formatRowCommandTag(verb, rows)
	}
	return "OK"
}
