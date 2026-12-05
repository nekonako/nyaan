/**
 * @module nyaan::goroutine::netpoll
 * @description epoll-based network poller.
 *
 * Every fd is registered once, edge-triggered, for both directions.
 * Each PollDesc has independent read and write wait slots, so one
 * goroutine can read while another writes. Slots hold:
 *   NIL   nobody waiting, no pending notification
 *   READY an edge arrived while nobody was waiting
 *   WAIT  a goroutine is about to park
 *   g     the parked goroutine
 * A dedicated poller thread blocks in epoll_wait and makes goroutines
 * runnable in batches. Deadlines and close() wake waiters with an error.
 */
module nyaan::goroutine::netpoll @feat(LINUX, X86_64);

import nyaan::goroutine::lock;
import nyaan::goroutine;
import nyaan::goroutine::scheduler;
import nyaan::goroutine::timer;
import std::thread;
import std::os::linux;
import std::core::mem;
import libc;

const uptr PD_NIL = 0;
const uptr PD_READY = 1;
const uptr PD_WAIT = 2;

const int OK = 0;
const int ERR_CLOSING = 1;
const int ERR_TIMEOUT = 2;

const char MODE_READ = 'r';
const char MODE_WRITE = 'w';

const CInt EINTR = 4;
const CInt EAGAIN = 11;

extern fn CInt epoll_create1(CInt flags);
extern fn CInt sys_close(CInt fd) @cname("close");
extern fn CInt epoll_ctl(CInt epfd, CInt op, CInt fd, linux::EpollEvent* event);
extern fn CInt epoll_wait(CInt epfd, linux::EpollEvent* events, CInt maxevents, CInt timeout);

const CInt EPOLL_CLOEXEC = 0x80000;

struct PollDesc
{
    CInt fd;
    Lock lock;
    uptr rg;
    uptr wg;
    bool closing;
    long rd;  // read deadline (monotonic ns), 0 = none, -1 = expired
    long wd;
    ulong rseq;  // invalidates stale deadline timers
    ulong wseq;
    Timer rt;
    Timer wt;
    PollDesc* link;
    uint gen;  // bumped when the fd is finally closed; stale handles fail acquire()
    int refs;  // in-flight I/O calls (acquire/release)
    bool close_req;  // close_fd() called; the fd is closed when refs drops to 0
}

CInt epfd @private = -1;
// std::thread's callback reads the Thread struct after create() returns, so it must outlive the call.
Thread poller_thread @private;
int started @private;
Lock start_lock @private;
Lock pool_lock @private;
PollDesc* pool @private;

fn void ensure_started() @private
{
    if (lock::@aload(started)) return;
    start_lock.lock();
    defer start_lock.unlock();
    if (started) return;
    scheduler::ensure_started();
    epfd = epoll_create1(EPOLL_CLOEXEC);
    if (epfd < 0) abort("netpoll: epoll_create1 failed");
    if (catch poller_thread.create(&poller_main, null)) abort("netpoll: cannot create poller thread");
    (void)poller_thread.detach();
    lock::@astore(started, 1);
}

fn PollDesc* alloc() @private
{
    pool_lock.lock();
    defer pool_lock.unlock();
    if (!pool)
    {
        // PollDescs are never freed: late epoll events may still refer to them.
        const int BLOCK = 64;
        PollDesc* block = mem::new_array(PollDesc, BLOCK);
        for (int i = 0; i < BLOCK; i++)
        {
            block[i].link = pool;
            pool = &block[i];
        }
    }
    PollDesc* pd = pool;
    pool = pd.link;
    return pd;
}

/** Registers fd (already non-blocking) with the poller. Returns null on failure. */
fn PollDesc* open(CInt fd)
{
    ensure_started();
    PollDesc* pd = alloc();
    pd.lock.lock();
    pd.fd = fd;
    pd.closing = false;
    pd.refs = 0;
    pd.close_req = false;
    pd.rd = 0;
    pd.wd = 0;
    pd.rseq++;
    pd.wseq++;
    lock::@astore(pd.rg, PD_NIL);
    lock::@astore(pd.wg, PD_NIL);
    pd.lock.unlock();

    linux::EpollEvent ev = { .events = linux::EPOLLIN | linux::EPOLLOUT | linux::EPOLLRDHUP | linux::EPOLLET };
    ev.data.ptr = pd;
    if (epoll_ctl(epfd, (CInt)linux::EPOLL_CTL_ADD, fd, &ev) < 0)
    {
        free(pd);
        return null;
    }
    return pd;
}

fn void free(PollDesc* pd) @private
{
    pool_lock.lock();
    pd.link = pool;
    pool = pd;
    pool_lock.unlock();
}

/**
 * Pins pd for an I/O call. Fails if the handle (pd, gen) was closed, so a
 * recycled PollDesc or fd number is never used through a stale handle.
 */
fn bool acquire(PollDesc* pd, uint gen)
{
    pd.lock.lock();
    bool ok = pd.gen == gen && !pd.closing;
    if (ok) pd.refs++;
    pd.lock.unlock();
    return ok;
}

fn void release(PollDesc* pd)
{
    pd.lock.lock();
    bool last = --pd.refs == 0 && pd.close_req;
    pd.lock.unlock();
    if (last) finish_close(pd);
}

/**
 * Closes the fd behind (pd, gen): waiters wake with ERR_CLOSING at once, and
 * the fd itself is closed and pd recycled once no I/O call is using it.
 */
fn void close_fd(PollDesc* pd, uint gen)
{
    pd.lock.lock();
    if (pd.gen != gen || pd.close_req)
    {
        pd.lock.unlock();
        return;
    }
    pd.close_req = true;
    lock::@astore(pd.closing, true);
    pd.rseq++;
    pd.wseq++;
    Goroutine* rg = unblock(pd, MODE_READ, false);
    Goroutine* wg = unblock(pd, MODE_WRITE, false);
    pd.refs++;  // keep pd from being recycled until the timers are stopped
    pd.lock.unlock();
    pd.rt.stop();
    pd.wt.stop();
    if (rg) scheduler::ready(rg);
    if (wg) scheduler::ready(wg);
    release(pd);
}

fn void finish_close(PollDesc* pd) @private
{
    epoll_ctl(epfd, (CInt)linux::EPOLL_CTL_DEL, pd.fd, null);
    sys_close(pd.fd);
    pd.lock.lock();
    pd.gen++;
    pd.fd = -1;
    pd.lock.unlock();
    free(pd);
}

fn int check_err(PollDesc* pd, char mode) @inline
{
    if (lock::@aload(pd.closing)) return ERR_CLOSING;
    if (mode == MODE_READ && lock::@aload(pd.rd) < 0) return ERR_TIMEOUT;
    if (mode == MODE_WRITE && lock::@aload(pd.wd) < 0) return ERR_TIMEOUT;
    return OK;
}

/**
 * Prepares for an I/O attempt: returns an error if pd is closing or the
 * deadline passed, otherwise clears any stale readiness notification.
 */
fn int prepare(PollDesc* pd, char mode)
{
    int err = check_err(pd, mode);
    if (err) return err;
    if (mode == MODE_READ)
    {
        lock::@astore(pd.rg, PD_NIL);
    }
    else
    {
        lock::@astore(pd.wg, PD_NIL);
    }
    return OK;
}

fn bool block_commit(Goroutine* g, void* gpp) @private
{
    return lock::@cas(*(uptr*)gpp, PD_WAIT, (uptr)g);
}

fn bool block(PollDesc* pd, char mode) @private
{
    uptr* gpp = mode == MODE_READ ? &pd.rg : &pd.wg;
    while (true)
    {
        uptr old = lock::@aload(*gpp);
        if (old == PD_READY)
        {
            if (lock::@cas(*gpp, PD_READY, PD_NIL)) return true;
            continue;
        }
        if (old != PD_NIL) abort("netpoll: two goroutines waiting on the same fd direction");
        if (lock::@cas(*gpp, PD_NIL, PD_WAIT)) break;
    }
    if (check_err(pd, mode) == OK) scheduler::park(&block_commit, gpp);
    uptr old = lock::@xchg(*gpp, PD_NIL);
    if (old > PD_WAIT) abort("netpoll: corrupted wait state");
    return old == PD_READY;
}

/** Blocks until fd is ready for mode. Returns OK, ERR_CLOSING or ERR_TIMEOUT. */
fn int wait(PollDesc* pd, char mode)
{
    int err = check_err(pd, mode);
    if (err) return err;
    while (!block(pd, mode))
    {
        err = check_err(pd, mode);
        if (err) return err;
    }
    return OK;
}

/** Wakes the waiter for mode, returning the goroutine to make runnable (if any). */
fn Goroutine* unblock(PollDesc* pd, char mode, bool ioready) @private
{
    uptr* gpp = mode == MODE_READ ? &pd.rg : &pd.wg;
    while (true)
    {
        uptr old = lock::@aload(*gpp);
        if (old == PD_READY) return null;
        if (old == PD_NIL && !ioready) return null;
        uptr new = ioready ? PD_READY : PD_NIL;
        if (lock::@cas(*gpp, old, new))
        {
            return old > PD_WAIT ? (Goroutine*)old : null;
        }
    }
}

fn void deadline_fire(PollDesc* pd, ulong seq, char mode) @private
{
    pd.lock.lock();
    Goroutine* g = null;
    if (mode == MODE_READ && seq == pd.rseq)
    {
        lock::@astore(pd.rd, -1);
        g = unblock(pd, MODE_READ, false);
    }
    else if (mode == MODE_WRITE && seq == pd.wseq)
    {
        lock::@astore(pd.wd, -1);
        g = unblock(pd, MODE_WRITE, false);
    }
    pd.lock.unlock();
    if (g) scheduler::ready(g);
}

fn void read_deadline_fire(void* pd, ulong seq) @private => deadline_fire(pd, seq, MODE_READ);
fn void write_deadline_fire(void* pd, ulong seq) @private => deadline_fire(pd, seq, MODE_WRITE);

/**
 * Sets the deadline for mode to the absolute monotonic time `when` (ns).
 * 0 clears the deadline; a time in the past expires it immediately.
 */
fn void set_deadline(PollDesc* pd, char mode, long when)
{
    long now = timer::nanotime();
    pd.lock.lock();
    if (pd.closing)
    {
        pd.lock.unlock();
        return;
    }
    bool read = mode == MODE_READ;
    ulong seq = read ? ++pd.rseq : ++pd.wseq;
    long d = when == 0 ? 0 : (when <= now ? -1 : when);
    if (read)
    {
        lock::@astore(pd.rd, d);
    }
    else
    {
        lock::@astore(pd.wd, d);
    }
    Goroutine* g = d < 0 ? unblock(pd, mode, false) : null;
    pd.lock.unlock();

    Timer* t = read ? &pd.rt : &pd.wt;
    if (d > 0)
    {

        t.stop();
        t.f = read ? &read_deadline_fire : &write_deadline_fire;
        t.arg = pd;
        t.seq = seq;
        t.reset_at(d);
    }
    else
    {
        t.stop();
    }
    if (g) scheduler::ready(g);
}

fn int poller_main(void* arg) @private
{
    linux::EpollEvent[128] events;
    while (true)
    {
        CInt n = epoll_wait(epfd, &events, 128, -1);
        if (n < 0)
        {
            if ((int)libc::errno() == EINTR) continue;
            abort("netpoll: epoll_wait failed");
        }
        Goroutine* head = null;
        Goroutine* tail = null;
        int count = 0;
        for (int i = 0; i < n; i++)
        {
            PollDesc* pd = events[i].data.ptr;
            uint ev = events[i].events;
            if (!pd) continue;
            Goroutine*[2] gs;
            if (ev & (linux::EPOLLIN | linux::EPOLLRDHUP | linux::EPOLLHUP | linux::EPOLLERR))
            {
                gs[0] = unblock(pd, MODE_READ, true);
            }
            if (ev & (linux::EPOLLOUT | linux::EPOLLHUP | linux::EPOLLERR))
            {
                gs[1] = unblock(pd, MODE_WRITE, true);
            }
            foreach (g : gs)
            {
                if (!g || !g.cas_state(WAITING, RUNNABLE)) continue;
                if (g.is_thread)
                {
                    lock::futex_wake(&g.state, 1);
                    continue;
                }
                g.next = null;
                if (tail)
                {
                    tail.next = g;
                }
                else
                {
                    head = g;
                }
                tail = g;
                count++;
            }
        }
        scheduler::inject(head, tail, count);
    }
}
