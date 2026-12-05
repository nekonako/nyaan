/**
 * @module nyaan::goroutine::chan
 *
 *   Chan{int} c;              // zero value: unbuffered, ready to use
 *   c.init(16);               // or buffered (call before sharing it)
 *   nyaan::goroutine::@go(fn () => c.send(42));
 *   int v = c.recv();
 *   if (!c.recv_ok(&v)) { ... closed ... }
 *   c.close();
 *
 * Works from goroutines and from plain threads (including main).
 * Use nyaan::goroutine::select for multiplexing and timeouts.
 */
module nyaan::goroutine::chan <Type> @feat(LINUX, X86_64);

import nyaan::goroutine::hchan;

struct Chan
{
    HChan h;
}

/** Returns the type-erased header (used by select). */
fn HChan* Chan.hdr(&c) @inline
{
    c.h.elem_size = Type::size;
    return &c.h;
}

/** Makes the channel buffered with room for cap values. Call before use. */
fn void Chan.init(&c, usz cap = 0) => c.h.init(Type::size, cap);

/** Releases the buffer of a buffered channel. */
fn void Chan.free(&c) => c.h.free();
fn void Chan.destroy(&c) => c.h.free();

/** Sends v, blocking until a receiver or buffer slot is available. Panics if closed. */
fn void Chan.send(&c, Type v)
{
    c.hdr().send(&v, true);
}

/** Receives a value; returns the zero value once the channel is closed and drained. */
fn Type Chan.recv(&c)
{
    Type v;
    c.hdr().recv(&v, true);
    return v;
}

/** Receives into *out. Returns false if the channel is closed and drained. */
fn bool Chan.recv_ok(&c, Type* out) => c.hdr().recv(out, true) == hchan::RECV_OK;

/** Sends without blocking. Returns false if the send would block. */
fn bool Chan.try_send(&c, Type v) => c.hdr().send(&v, false);

/** Receives without blocking. Returns true if a value was received. */
fn bool Chan.try_recv(&c, Type* out) => c.hdr().recv(out, false) == hchan::RECV_OK;

/** Closes the channel. Blocked receivers get the zero value, blocked senders panic. */
fn void Chan.close(&c) => c.hdr().close();

fn usz Chan.len(&c) => c.h.len();
fn usz Chan.cap(&c) => c.h.cap;
