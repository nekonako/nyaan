/**
 * @module nyaan::net::tcp
 * @description Goroutine-aware TCP networking.
 *
 *   Listener* l = tcp::listen(":8080")!;
 *   while (true)
 *   {
 *       Conn c = l.accept()!;
 *       nyaan::goroutine::@go(&handle, conn_copy);
 *   }
 *
 * Reads/writes park only the calling goroutine. Deadlines turn blocked
 * operations into TIMEOUT faults, and close() wakes blocked goroutines
 * with CLOSED. Conn implements InStream/OutStream.
 */
module nyaan::net::tcp @feat(LINUX, X86_64);

import nyaan::goroutine::netpoll;
import nyaan::goroutine::lock;
import nyaan::goroutine::scheduler;
import nyaan::goroutine::timer;
import std::core::mem;
import std::core::string;
import std::io;
import std::time;
import libc;

faultdef CLOSED, TIMEOUT, ADDRESS_ERROR, CONNECT_FAILED, IO_ERROR, LISTEN_FAILED;

extern fn CInt socket(CInt domain, CInt type, CInt protocol);
extern fn CInt bind(CInt fd, void* addr, CUInt len);
extern fn CInt sys_listen(CInt fd, CInt backlog) @cname("listen");
extern fn CInt accept4(CInt fd, void* addr, CUInt* len, CInt flags);
extern fn CInt connect(CInt fd, void* addr, CUInt len);
extern fn CInt setsockopt(CInt fd, CInt level, CInt opt, void* val, CUInt len);
extern fn CInt getsockopt(CInt fd, CInt level, CInt opt, void* val, CUInt* len);
extern fn CInt getpeername(CInt fd, void* addr, CUInt* len);
extern fn CInt getsockname(CInt fd, void* addr, CUInt* len);
extern fn sz sys_read(CInt fd, void* buf, usz n) @cname("read");
extern fn sz send(CInt fd, void* buf, usz n, CInt flags);
extern fn CInt sys_close(CInt fd) @cname("close");
extern fn CInt shutdown(CInt fd, CInt how);
extern fn ZString inet_ntop(CInt af, void* src, char* dst, CUInt size);
extern fn CInt getaddrinfo(ZString node, ZString service, AddrInfo* hints, AddrInfo** res);
extern fn void freeaddrinfo(AddrInfo* res);

struct AddrInfo
{
    CInt ai_flags;
    CInt ai_family;
    CInt ai_socktype;
    CInt ai_protocol;
    CUInt ai_addrlen;
    void* ai_addr;
    ZString ai_canonname;
    AddrInfo* ai_next;
}

const CInt AF_INET = 2;
const CInt AF_INET6 = 10;
const CInt SOCK_STREAM = 1;
const CInt SOCK_NONBLOCK = 0x800;
const CInt SOCK_CLOEXEC = 0x80000;
const CInt SOL_SOCKET = 1;
const CInt SO_REUSEADDR = 2;
const CInt SO_ERROR = 4;
const CInt SO_KEEPALIVE = 9;
const CInt IPPROTO_TCP = 6;
const CInt TCP_NODELAY = 1;
const CInt IPPROTO_IPV6 = 41;
const CInt IPV6_V6ONLY = 26;
const CInt MSG_NOSIGNAL = 0x4000;
const CInt AI_PASSIVE = 1;
const CInt SHUT_WR = 1;

const CInt EINTR = 4;
const CInt EAGAIN = 11;
const CInt EMFILE = 24;
const CInt ENFILE = 23;
const CInt ENOBUFS = 105;
const CInt ENOMEM = 12;
const CInt ECONNABORTED = 103;
const CInt EINPROGRESS = 115;
const CInt ENOTCONN = 107;

struct Listener
{
    CInt fd;
    netpoll::PollDesc* pd;
    uint gen;
    int closed;
}

struct Conn (InStream, OutStream)
{
    CInt fd;
    netpoll::PollDesc* pd;
    uint gen;
}

macro int errno() => (int)libc::errno();

fn fault poll_fault(int err) @private
{
    return err == netpoll::ERR_TIMEOUT ? TIMEOUT : CLOSED;
}

/**
 * Splits "host:port", "[v6]:port" or ":port" into a NUL-terminated host
 * (empty for "any") and port, both allocated with tmem.
 */
fn void? split_host_port(String addr, ZString* host, ZString* port) @private
{
    sz? colon = addr.rindex_of_char(':');
    if (catch colon) return ADDRESS_ERROR~;
    usz ci = (usz)colon;
    String h = addr[:ci];
    String p = addr[ci + 1..];
    if (p.len == 0) return ADDRESS_ERROR~;
    if (h.len >= 2 && h[0] == '[' && h[^1] == ']') h = h[1 : h.len - 2];
    *host = h.zstr_tcopy();
    *port = p.zstr_tcopy();
}

fn AddrInfo*? resolve(String addr, bool passive) @private
{
    ZString host;
    ZString port;
    split_host_port(addr, &host, &port)!;
    AddrInfo hints = { .ai_socktype = SOCK_STREAM, .ai_flags = passive ? AI_PASSIVE : 0 };
    if (host.len() == 0 && passive) hints.ai_family = AF_INET6;  // dual-stack "any"
    AddrInfo* res;
    if (getaddrinfo(host.len() ? host : null, port, &hints, &res) != 0 || !res)
    {
        if (hints.ai_family == AF_INET6)
        {
            hints.ai_family = AF_INET;
            if (getaddrinfo(null, port, &hints, &res) == 0 && res) return res;
        }
        return ADDRESS_ERROR~;
    }
    return res;
}

/**
 * Listens for TCP connections on addr ("host:port", ":port", "[::1]:port").
 * ":port" listens on all IPv4 and IPv6 addresses.
 */
fn Listener*? listen(String addr, int backlog = 1024)
{
    AddrInfo* res;
    @pool()
    {
        res = resolve(addr, true)!;
    };
    defer freeaddrinfo(res);
    for (AddrInfo* ai = res; ai; ai = ai.ai_next)
    {
        CInt fd = socket(ai.ai_family, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (fd < 0) continue;
        CInt one = 1;
        CInt zero = 0;
        setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, CInt::size);
        if (ai.ai_family == AF_INET6) setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &zero, CInt::size);
        if (bind(fd, ai.ai_addr, ai.ai_addrlen) < 0 || sys_listen(fd, backlog) < 0)
        {
            sys_close(fd);
            continue;
        }
        netpoll::PollDesc* pd = netpoll::open(fd);
        if (!pd)
        {
            sys_close(fd);
            return LISTEN_FAILED~;
        }
        return mem::new(Listener, { .fd = fd, .pd = pd, .gen = pd.gen });
    }
    return LISTEN_FAILED~;
}

/** Waits for and returns the next connection. Returns CLOSED after close(). */
fn Conn? Listener.accept(&l)
{
    netpoll::PollDesc* lpd = l.pd;
    CInt lfd = l.fd;
    if (!netpoll::acquire(lpd, l.gen)) return CLOSED~;
    defer netpoll::release(lpd);
    if (int err = netpoll::prepare(lpd, netpoll::MODE_READ)) return poll_fault(err)~;
    while (true)
    {
        CInt fd = accept4(lfd, null, null, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd >= 0)
        {
            CInt one = 1;
            setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, CInt::size);
            netpoll::PollDesc* pd = netpoll::open(fd);
            if (!pd)
            {
                sys_close(fd);
                continue;
            }
            return { .fd = fd, .pd = pd, .gen = pd.gen };
        }
        switch (errno())
        {
            case EAGAIN:
                if (int err = netpoll::wait(lpd, netpoll::MODE_READ)) return poll_fault(err)~;
            case EINTR:
            case ECONNABORTED:
                continue;
            case EMFILE:
            case ENFILE:
            case ENOBUFS:
            case ENOMEM:
                // Out of descriptors/memory: back off instead of spinning or dying.
                timer::sleep(time::ms(10));
                if (netpoll::check_err(lpd, netpoll::MODE_READ) == netpoll::ERR_CLOSING) return CLOSED~;
            default:
                if (netpoll::check_err(lpd, netpoll::MODE_READ) == netpoll::ERR_CLOSING) return CLOSED~;
                return IO_ERROR~;
        }
    }
}

/** Closes the listener. Goroutines blocked in accept() get CLOSED. */
fn void Listener.close(&l)
{
    // Read the fields first: once accept() wakes, the owner may free l.
    netpoll::PollDesc* pd = l.pd;
    uint gen = l.gen;
    if (lock::@xchg(l.closed, 1)) return;
    netpoll::close_fd(pd, gen);
}

/** Closes the listener and frees it. */
fn void Listener.free(&l)
{
    l.close();
    mem::free(l);
}

/** Returns the local port the listener is bound to. */
fn ushort Listener.port(&l)
{
    char[128] buf;
    CUInt len = 128;
    if (getsockname(l.fd, &buf, &len) < 0) return 0;
    // sin_port / sin6_port are both at offset 2, big endian
    return (ushort)(buf[2] << 8 | buf[3]);
}

/** Connects to addr ("host:port"), optionally giving up after timeout. */
fn Conn? dial(String addr, Duration timeout = (Duration)0)
{
    AddrInfo* res;
    @pool()
    {
        res = resolve(addr, false)!;
    };
    defer freeaddrinfo(res);
    for (AddrInfo* ai = res; ai; ai = ai.ai_next)
    {
        CInt fd = socket(ai.ai_family, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (fd < 0) continue;
        // Register only after connect(): an unconnected socket reports EPOLLOUT|EPOLLHUP.
        bool pending = connect(fd, ai.ai_addr, ai.ai_addrlen) < 0;
        if (pending && errno() != EINPROGRESS)
        {
            sys_close(fd);
            continue;
        }
        netpoll::PollDesc* pd = netpoll::open(fd);
        if (!pd)
        {
            sys_close(fd);
            continue;
        }
        Conn c = { .fd = fd, .pd = pd, .gen = pd.gen };
        if (pending)
        {
            if ((long)timeout > 0) c.set_write_timeout(timeout);
            bool ok = false;
            while (true)
            {
                int err = netpoll::wait(pd, netpoll::MODE_WRITE);
                if (err)
                {
                    (void)c.close();
                    if (err == netpoll::ERR_TIMEOUT) return TIMEOUT~;
                    break;
                }
                CInt soerr = 0;
                CUInt len = CInt::size;
                getsockopt(fd, SOL_SOCKET, SO_ERROR, &soerr, &len);
                if (soerr)
                {
                    (void)c.close();
                    break;
                }
                char[128] peer;
                CUInt plen = 128;
                if (getpeername(fd, &peer, &plen) == 0)
                {
                    ok = true;
                    break;
                }
                if (errno() != ENOTCONN)
                {
                    (void)c.close();
                    break;
                }
            }
            if (!ok) continue;
            c.set_write_deadline(0);
        }
        CInt one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, CInt::size);
        return c;
    }
    return CONNECT_FAILED~;
}

/** Reads up to buf.len bytes. Returns 0 at end of stream. */
fn sz? Conn.read(&c, char[] buf) @dynamic
{
    netpoll::PollDesc* pd = c.pd;
    CInt fd = c.fd;
    if (!pd || !netpoll::acquire(pd, c.gen)) return CLOSED~;
    defer netpoll::release(pd);
    if (int err = netpoll::prepare(pd, netpoll::MODE_READ)) return poll_fault(err)~;
    while (true)
    {
        sz r = sys_read(fd, buf.ptr, buf.len);
        if (r >= 0) return r;
        switch (errno())
        {
            case EAGAIN:
                if (int err = netpoll::wait(pd, netpoll::MODE_READ)) return poll_fault(err)~;
            case EINTR:
                continue;
            default:
                return IO_ERROR~;
        }
    }
}

/** Writes all of buf (handling partial writes). */
fn sz? Conn.write(&c, char[] buf) @dynamic
{
    netpoll::PollDesc* pd = c.pd;
    CInt fd = c.fd;
    if (!pd || !netpoll::acquire(pd, c.gen)) return CLOSED~;
    defer netpoll::release(pd);
    if (int err = netpoll::prepare(pd, netpoll::MODE_WRITE)) return poll_fault(err)~;
    usz off = 0;
    while (off < buf.len)
    {
        sz r = send(fd, buf.ptr + off, buf.len - off, MSG_NOSIGNAL);
        if (r >= 0)
        {
            off += (usz)r;
            continue;
        }
        switch (errno())
        {
            case EAGAIN:
                if (int err = netpoll::wait(pd, netpoll::MODE_WRITE)) return poll_fault(err)~;
            case EINTR:
                continue;
            default:
                return IO_ERROR~;
        }
    }
    return (sz)buf.len;
}

fn void? Conn.write_all(&c, char[] buf) => (void)c.write(buf)!;

fn char? Conn.read_byte(&c) @dynamic => io::read_byte_using_read(c);
fn void? Conn.write_byte(&c, char byte) @dynamic => io::write_byte_using_write(c, byte);

/** Closes the connection, waking goroutines blocked on it with CLOSED. */
fn void? Conn.close(&c) @dynamic
{
    // The fd stays open until in-flight read/write calls return (see netpoll::close_fd).
    netpoll::PollDesc* pd = c.pd;
    if (!pd) return;
    c.pd = null;
    netpoll::close_fd(pd, c.gen);
}

/** Shuts down the writing side (sends FIN) while still allowing reads. */
fn void Conn.close_write(&c)
{
    netpoll::PollDesc* pd = c.pd;
    if (!pd || !netpoll::acquire(pd, c.gen)) return;
    shutdown(c.fd, SHUT_WR);
    netpoll::release(pd);
}

/** Absolute deadline as returned by net::deadline_after(); 0 clears it. */
fn void Conn.set_read_deadline(&c, long when) => c.set_mode_deadline(netpoll::MODE_READ, when);
fn void Conn.set_write_deadline(&c, long when) => c.set_mode_deadline(netpoll::MODE_WRITE, when);

fn void Conn.set_mode_deadline(&c, char mode, long when)
{
    netpoll::PollDesc* pd = c.pd;
    if (!pd || !netpoll::acquire(pd, c.gen)) return;
    netpoll::set_deadline(pd, mode, when);
    netpoll::release(pd);
}

fn void Conn.set_deadline(&c, long when)
{
    c.set_read_deadline(when);
    c.set_write_deadline(when);
}

/** Convenience: deadline = now + d (d <= 0 clears it). */
fn void Conn.set_read_timeout(&c, Duration d) => c.set_read_deadline(deadline_after(d));
fn void Conn.set_write_timeout(&c, Duration d) => c.set_write_deadline(deadline_after(d));

/** Absolute deadline for d from now (0 if d <= 0). */
fn long deadline_after(Duration d) => (long)d <= 0 ? 0 : timer::nanotime() + (long)d.to_nano();

/** Remote address as "ip:port", allocated with the given allocator. */
fn String Conn.remote_addr(&c, Allocator alloc)
{
    char[128] sa;
    CUInt len = 128;
    if (getpeername(c.fd, &sa, &len) < 0) return "";
    char[64] ip;
    ushort family = *(ushort*)&sa;
    ushort port = (ushort)(sa[2] << 8 | sa[3]);
    if (family == AF_INET)
    {
        inet_ntop(AF_INET, &sa[4], &ip, 64);
        return string::format(alloc, "%s:%d", ((ZString)&ip).str_view(), port);
    }
    inet_ntop(AF_INET6, &sa[8], &ip, 64);
    return string::format(alloc, "[%s]:%d", ((ZString)&ip).str_view(), port);
}
