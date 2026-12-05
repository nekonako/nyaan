/**
 * @module nyaan::goroutine::select
 * @description Go's select statement.
 *
 *   int v; bool ok;
 *   switch (select::wait({ select::recv(&a, &v, &ok), select::send(&b, &x) }))
 *   {
 *       case 0: // received v from a (ok == false if a is closed)
 *       case 1: // sent x on b
 *   }
 *
 *   select::poll(cases)                // non-blocking, -1 if nothing is ready ("default:")
 *   select::wait_timeout(cases, d)     // -1 on timeout
 *
 * Ready cases are chosen uniformly at random, like Go.
 */
module nyaan::goroutine::select @feat(LINUX, X86_64);

import nyaan::goroutine::hchan;
import nyaan::goroutine::lock;
import nyaan::goroutine;
import nyaan::goroutine::scheduler;
import nyaan::goroutine::timer;
import std::time;

const int MAX_CASES = 64;

struct Case
{
    HChan* c;
    void* elem;
    bool* ok;
    bool is_send;
}

/** A receive case: stores the value in *out (may be null) and closed-ness in *ok (may be null). */
macro Case recv(ch, out, bool* ok = null) =>
{
    .c = ch.hdr(), .elem = out, .ok = ok
};

/** A send case: sends *value. */
macro Case send(ch, value) =>
{
    .c = ch.hdr(), .elem = value, .is_send = true
};

/** Blocks until one case can proceed and returns its index. */
fn int wait(Case[] cases) => run(cases, true, -1);

/** Like wait, but returns -1 immediately if no case is ready. */
fn int poll(Case[] cases) => run(cases, false, -1);

/** Like wait, but returns -1 if no case is ready within d. */
fn int wait_timeout(Case[] cases, Duration d) => run(cases, true, (long)d <= 0 ? 0 : (long)d.to_nano());

struct SelCtx @private
{
    HChan** locks;
    int nlocks;
    Timer* tm;
    long when;
    SelectState* st;
    Goroutine* g;
}

uint seed @private;

fn void lock_all(HChan** locks, int n) @private
{
    for (int i = 0; i < n; i++) locks[i].lock.lock();
}

fn void unlock_all(HChan** locks, int n) @private
{
    // Never touch `locks` after the last unlock: it lives on a stack that may
    // be resumed and popped as soon as the channels are released.
    for (int i = n - 1; i >= 0; i--) locks[i].lock.unlock();
}

fn bool sel_commit(Goroutine* g, void* arg) @private
{
    SelCtx* ctx = arg;
    if (ctx.tm) ctx.tm.reset_at(ctx.when);
    unlock_all(ctx.locks, ctx.nlocks);
    return true;
}

fn void sel_timeout(void* arg, ulong seq) @private
{
    SelCtx* ctx = arg;
    if (lock::@cas(ctx.st.done, 0, 1))
    {
        ctx.st.winner = -1;
        scheduler::ready(ctx.g);
    }
}

/** timeout_ns < 0 means no timeout. */
fn int run(Case[] cases, bool block, long timeout_ns) @private
{
    int n = (int)cases.len;
    if (n > MAX_CASES) abort("select: too many cases");

    // Random poll order.
    int[MAX_CASES] order;
    uint r = lock::@fadd(seed, 0x9E3779B9u) | 1;
    for (int i = 0; i < n; i++)
    {
        r ^= r << 13; r ^= r >> 17; r ^= r << 5;
        int j = (int)(r % (uint)(i + 1));
        order[i] = order[j];
        order[j] = i;
    }

    // Lock order: by address, without duplicates.
    HChan*[MAX_CASES] locks;
    int nlocks = 0;
    for (int i = 0; i < n; i++)
    {
        HChan* c = cases[i].c;
        if (!c) continue;
        int k = nlocks;
        bool dup = false;
        while (k > 0 && (uptr)locks[k - 1] >= (uptr)c)
        {
            if (locks[k - 1] == c)
            {
                dup = true; break;
            }
            k--;
        }
        if (dup) continue;
        for (int m = nlocks; m > k; m--) locks[m] = locks[m - 1];
        locks[k] = c;
        nlocks++;
    }

    lock_all(&locks, nlocks);

    // Pass 1: anything ready right now?
    for (int i = 0; i < n; i++)
    {
        int k = order[i];
        Case* cs = &cases[k];
        if (!cs.c) continue;
        if (cs.is_send)
        {
            if (cs.c.send_locked(cs.elem))
            {
                unlock_all(&locks, nlocks);
                return k;
            }
            continue;
        }
        int res = cs.c.recv_locked(cs.elem);
        if (res != hchan::WOULD_BLOCK)
        {
            unlock_all(&locks, nlocks);
            if (cs.ok) * cs.ok = res == hchan::RECV_OK;
            return k;
        }
    }

    if (!block || timeout_ns == 0)
    {
        unlock_all(&locks, nlocks);
        return -1;
    }

    // Pass 2: enqueue on every channel and park.
    SelectState st;
    Sudog[MAX_CASES] sgs;
    Goroutine* g = scheduler::self();
    for (int i = 0; i < n; i++)
    {
        Case* cs = &cases[i];
        if (!cs.c) continue;
        sgs[i] = { .g = g, .elem = cs.elem, .c = cs.c, .sel = &st, .case_idx = i, .is_send = cs.is_send };
        if (cs.is_send)
        {
            cs.c.sendq.enqueue(&sgs[i]);
        }
        else
        {
            cs.c.recvq.enqueue(&sgs[i]);
        }
    }

    Timer tm;
    SelCtx ctx = { .locks = &locks, .nlocks = nlocks, .st = &st, .g = g };
    if (timeout_ns > 0)
    {
        tm = { .f = &sel_timeout, .arg = &ctx };
        ctx.tm = &tm;
        ctx.when = timer::nanotime() + timeout_ns;
    }
    scheduler::park(&sel_commit, &ctx);

    // Pass 3: dequeue from the channels that did not fire.
    lock_all(&locks, nlocks);
    for (int i = 0; i < n; i++)
    {
        Case* cs = &cases[i];
        if (!cs.c) continue;
        if (cs.is_send)
        {
            cs.c.sendq.remove(&sgs[i]);
        }
        else
        {
            cs.c.recvq.remove(&sgs[i]);
        }
    }
    unlock_all(&locks, nlocks);
    if (ctx.tm) tm.stop();

    int w = st.winner;
    if (w < 0) return -1;
    Case* cs = &cases[w];
    if (cs.is_send)
    {
        if (!sgs[w].success) abort("send on closed channel");
    }
    else if (cs.ok)
    {
        *cs.ok = sgs[w].success;
    }
    return w;
}
