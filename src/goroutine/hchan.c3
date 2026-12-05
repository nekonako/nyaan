/**
 * @module nyaan::goroutine::hchan
 * @description Type-erased channel core shared by Chan{Type} and select.
 *
 * Semantics follow Go: unbuffered channels rendezvous, buffered channels
 * block when full/empty, receiving from a closed channel drains the buffer
 * and then returns the zero value with ok = false, sending on a closed
 * channel or closing twice panics.
 *
 * A Sudog describes one blocked send/receive. For select, one goroutine
 * has a Sudog on several channels; the first waker to win the select's
 * `done` CAS gets to complete it, the others skip it.
 */
module nyaan::goroutine::hchan @feat(LINUX, X86_64);

import nyaan::goroutine::lock;
import nyaan::goroutine;
import nyaan::goroutine::scheduler;
import std::core::mem;

const int WOULD_BLOCK = 0;
const int RECV_OK = 1;
const int RECV_CLOSED = 2;

struct SelectState
{
    int done;
    int winner;
}

struct Sudog
{
    Goroutine* g;
    void* elem;
    Sudog* next;
    Sudog* prev;
    HChan* c;
    SelectState* sel;
    int case_idx;
    bool success;
    bool queued;
    bool is_send;
}

struct WaitQ
{
    Sudog* first;
    Sudog* last;
}

struct HChan
{
    Lock lock;
    usz elem_size;
    usz cap;
    usz count;
    usz sendx;
    usz recvx;
    char* buf;
    bool closed;
    WaitQ recvq;
    WaitQ sendq;
}

fn void WaitQ.enqueue(&q, Sudog* s)
{
    s.next = null;
    s.prev = q.last;
    if (q.last)
    {
        q.last.next = s;
    }
    else
    {
        q.first = s;
    }
    q.last = s;
    s.queued = true;
}

fn void WaitQ.remove(&q, Sudog* s)
{
    if (!s.queued) return;
    if (s.prev)
    {
        s.prev.next = s.next;
    }
    else
    {
        q.first = s.next;
    }
    if (s.next)
    {
        s.next.prev = s.prev;
    }
    else
    {
        q.last = s.prev;
    }
    s.next = s.prev = null;
    s.queued = false;
}

/** Pops the first waiter that can still be completed (skipping lost selects). */
fn Sudog* WaitQ.dequeue(&q)
{
    while (Sudog* s = q.first)
    {
        q.remove(s);
        if (s.sel)
        {
            if (!lock::@cas(s.sel.done, 0, 1)) continue;
            s.sel.winner = s.case_idx;
        }
        return s;
    }
    return null;
}

/** Allocates the buffer for a buffered channel. */
fn void HChan.init(&c, usz elem_size, usz cap)
{
    c.elem_size = elem_size;
    c.cap = cap;
    if (cap > 0 && elem_size > 0) c.buf = mem::calloc((sz)(cap * elem_size));
}

fn void HChan.free(&c)
{
    if (c.buf) mem::free(c.buf);
    c.buf = null;
    c.cap = 0;
}

macro void copy_elem(void* dst, void* src, usz n) @private
{
    if (n && dst) mem::copy(dst, src, (sz)n);
}

macro void zero_elem(void* dst, usz n) @private
{
    if (n && dst) mem::clear(dst, (sz)n);
}

fn void* HChan.slot(&c, usz i) @inline => c.buf + i * c.elem_size;

fn bool unlock_commit(Goroutine* g, void* l)
{
    ((Lock*)l).unlock();
    return true;
}

/**
 * Locked part of send: completes the send if possible.
 * Returns false if the caller has to block. c stays locked.
 */
fn bool HChan.send_locked(&c, void* elem)
{
    if (c.closed)
    {
        c.lock.unlock();
        abort("send on closed channel");
    }
    if (Sudog* r = c.recvq.dequeue())
    {
        copy_elem(r.elem, elem, c.elem_size);
        r.success = true;
        scheduler::ready(r.g);
        return true;
    }
    if (c.count < c.cap)
    {
        copy_elem(c.slot(c.sendx), elem, c.elem_size);
        if (++c.sendx == c.cap) c.sendx = 0;
        c.count++;
        return true;
    }
    return false;
}

/**
 * Locked part of receive. Returns WOULD_BLOCK, RECV_OK or RECV_CLOSED.
 * c stays locked.
 */
fn int HChan.recv_locked(&c, void* out)
{
    if (Sudog* s = c.sendq.dequeue())
    {
        if (c.cap == 0)
        {
            copy_elem(out, s.elem, c.elem_size);
        }
        else
        {
            // Buffer is full: take the head, put the sender's value at the tail.
            copy_elem(out, c.slot(c.recvx), c.elem_size);
            copy_elem(c.slot(c.recvx), s.elem, c.elem_size);
            if (++c.recvx == c.cap) c.recvx = 0;
            c.sendx = c.recvx;
        }
        s.success = true;
        scheduler::ready(s.g);
        return RECV_OK;
    }
    if (c.count > 0)
    {
        copy_elem(out, c.slot(c.recvx), c.elem_size);
        zero_elem(c.slot(c.recvx), c.elem_size);
        if (++c.recvx == c.cap) c.recvx = 0;
        c.count--;
        return RECV_OK;
    }
    if (c.closed)
    {
        zero_elem(out, c.elem_size);
        return RECV_CLOSED;
    }
    return WOULD_BLOCK;
}

/** Sends *elem. Returns false only if block is false and the send would block. */
fn bool HChan.send(&c, void* elem, bool block)
{
    c.lock.lock();
    if (c.send_locked(elem))
    {
        c.lock.unlock();
        return true;
    }
    if (!block)
    {
        c.lock.unlock();
        return false;
    }
    Sudog s = { .g = scheduler::self(), .elem = elem, .c = c, .is_send = true };
    c.sendq.enqueue(&s);
    scheduler::park(&unlock_commit, &c.lock);
    if (!s.success) abort("send on closed channel");
    return true;
}

/** Receives into *out (may be null). Returns WOULD_BLOCK, RECV_OK or RECV_CLOSED. */
fn int HChan.recv(&c, void* out, bool block)
{
    c.lock.lock();
    int r = c.recv_locked(out);
    if (r != WOULD_BLOCK || !block)
    {
        c.lock.unlock();
        return r;
    }
    Sudog s = { .g = scheduler::self(), .elem = out, .c = c };
    c.recvq.enqueue(&s);
    scheduler::park(&unlock_commit, &c.lock);
    return s.success ? RECV_OK : RECV_CLOSED;
}

/** Closes the channel, waking every blocked sender (which panic) and receiver. */
fn void HChan.close(&c)
{
    c.lock.lock();
    if (c.closed)
    {
        c.lock.unlock();
        abort("close of closed channel");
    }
    c.closed = true;
    Sudog* wake = null;
    while (Sudog* s = c.recvq.dequeue())
    {
        zero_elem(s.elem, c.elem_size);
        s.success = false;
        s.next = wake;
        wake = s;
    }
    while (Sudog* s = c.sendq.dequeue())
    {
        s.success = false;
        s.next = wake;
        wake = s;
    }
    c.lock.unlock();
    while (wake)
    {
        // Read next before ready(): the sudog lives on the woken goroutine's stack.
        Sudog* next = wake.next;
        scheduler::ready(wake.g);
        wake = next;
    }
}

fn usz HChan.len(&c)
{
    c.lock.lock();
    defer c.lock.unlock();
    return c.count;
}
