/**
 * @module nyaan::goroutine::scheduler
 * @description G-M-P scheduler.
 *
 * One worker thread (M) is started per processor (P). Each P has a
 * lock-free local run queue; there is a mutex-protected global queue for
 * goroutines made runnable from non-worker threads (timers, netpoll) and
 * for overflow. Idle workers try to steal half of another P's queue, then
 * sleep on a futex. Wakeups use Go's spinning protocol so work is never
 * stranded while a worker is idle.
 *
 * The runtime starts itself on first use; there is nothing to initialise.
 *
 * Blocking:
 *   park(commit, arg) suspends the caller. `commit(g, arg)` runs after the
 *   goroutine's stack is saved (so a waker can never resume a goroutine that
 *   is still running) and typically releases the lock protecting the wait
 *   queue. If commit returns false the goroutine is resumed immediately.
 *   ready(g) makes a parked goroutine runnable again; it is safe to call
 *   from any thread and only the first call has an effect.
 *
 * park/ready also work from plain OS threads (including `main`), which
 * block on a futex instead of switching stacks. This is what lets channels,
 * WaitGroup and GoMutex be used from anywhere.
 */
module nyaan::goroutine::scheduler @feat(LINUX, X86_64);

import nyaan::goroutine;
import nyaan::goroutine::processor;
import nyaan::goroutine::context;
import nyaan::goroutine::lock;
import nyaan::goroutine::tsan;
import std::thread;
import std::os;
import std::core::mem;
import std::core::mem::allocators;
import libc;

alias ParkFn = fn bool(Goroutine* g, void* arg);

enum Action : char
{
    NONE, PARK, YIELD, EXIT
}

/** Per-thread state. */
struct Machine
{
    Context sched_ctx;
    Processor* p;
    Goroutine* g;
    Goroutine* thread_g;
    Action action;
    ParkFn park_fn;
    void* park_arg;
    Allocator lazy_temp;

    void* tsan_fiber;
}

tlocal Machine tls_m @private;

Processor* allp @private;
int nprocs @private;
int max_procs @private;
int started @private;
// std::thread's callback reads the Thread struct after create() returns, so it must outlive the call.
Thread* threads @private;
Lock start_lock @private;

Lock gq_lock @private;
Goroutine* gq_head @private;
Goroutine* gq_tail @private;
int gq_size @private;

Lock idle_lock @private;
Processor* idle_list @private;
int npidle @private;
int nspinning @private;

int ngoroutines @private;
Allocator lazy_temp @private;

// TLS accessors are @noinline: a goroutine may resume on a different OS
// thread, so a thread-local address must never be cached across a switch.
fn Machine* m_self() @noinline => &tls_m;

/** The running goroutine, or null when called from a plain thread. */
fn Goroutine* current() @noinline => tls_m.g;

/** Returns true when running inside a goroutine. */
fn bool in_goroutine() @noinline => tls_m.g != null;

/** The goroutine (or the thread's pseudo-goroutine) that is executing. */
fn Goroutine* self() @noinline
{
    Machine* m = &tls_m;
    if (m.g) return m.g;
    if (!m.thread_g) m.thread_g = goroutine::g_new_thread();
    return m.thread_g;
}

fn int procs()
{
    ensure_started();
    return nprocs;
}

fn int num_goroutine() => lock::@aload(ngoroutines);

/** Sets the number of processors. Only effective before the runtime starts. */
fn void set_max_procs(int n)
{
    max_procs = n;
}

fn void ensure_started() @inline
{
    if (lock::@aload(started)) return;
    start();
}

fn void start() @noinline @private
{
    start_lock.lock();
    defer start_lock.unlock();
    if (started) return;

    libc::signal(libc::SIGPIPE, (SignalFunction)(uptr)1);  // SIG_IGN: report EPIPE instead
    int n = max_procs;
    if (n <= 0)
    {
        ZString env = libc::getenv("GOMAXPROCS");
        if (env) n = env.str_view().to_int() ?? 0;
    }
    if (n <= 0) n = os::num_cpu();
    if (n <= 0) n = 1;
    if (n > 256) n = 256;
    nprocs = n;
    allp = mem::new_array(Processor, n);
    for (int i = 0; i < n; i++)
    {
        allp[i].id = i;
        allp[i].rand_state = (uint)(i + 1) * 2654435761u;
    }
    threads = mem::new_array(Thread, n);
    for (int i = 0; i < n; i++)
    {
        Thread* t = &threads[i];
        if (catch t.create(&worker_main, &allp[i])) abort("scheduler: cannot create worker thread");
        (void)t.detach();
    }
    lock::@astore(started, 1);
}

// ---------------------------------------------------------------------------
// Global queue
// ---------------------------------------------------------------------------

fn void global_put_batch(Goroutine* head, Goroutine* tail, int n)
{
    tail.next = null;
    gq_lock.lock();
    if (gq_tail)
    {
        gq_tail.next = head;
    }
    else
    {
        gq_head = head;
    }
    gq_tail = tail;
    lock::@astore(gq_size, gq_size + n);
    gq_lock.unlock();
}

fn void global_put(Goroutine* g) => global_put_batch(g, g, 1);

/** Takes a batch from the global queue, moving all but the returned one to p. */
fn Goroutine* global_get(Processor* p, int max) @private
{
    if (lock::@aload(gq_size) == 0) return null;
    gq_lock.lock();
    int n = gq_size;
    if (n == 0)
    {
        gq_lock.unlock();
        return null;
    }
    int share = n / nprocs + 1;
    if (n > share) n = share;
    if (max > 0 && n > max) n = max;
    if (n > (int)processor::RUNQ_SIZE / 2) n = (int)processor::RUNQ_SIZE / 2;
    lock::@astore(gq_size, gq_size - n);
    Goroutine* g = gq_head;
    gq_head = g.next;
    Goroutine* batch = gq_head;
    for (int i = 1; i < n; i++) gq_head = gq_head.next;
    if (!gq_head) gq_tail = null;
    gq_lock.unlock();
    // Ring has room: we only get here when the local queue is (nearly) empty.
    for (int i = 1; i < n; i++)
    {
        Goroutine* next = batch.next;
        runq_put(p, batch, false);
        batch = next;
    }
    return g;
}

fn void runq_put(Processor* p, Goroutine* g, bool next) @private
{
    if (p.put(g, next)) return;
    Goroutine* tail;
    int n;
    Goroutine* head = p.take_half(&tail, &n);
    global_put_batch(head, tail, n);
}

// ---------------------------------------------------------------------------
// Idle workers
// ---------------------------------------------------------------------------

/** Wakes an idle worker if there is one and nobody is already looking for work. */
fn void wakep()
{
    if (lock::@aload(npidle) == 0) return;
    if (lock::@aload(nspinning) != 0 || !lock::@cas(nspinning, 0, 1)) return;
    idle_lock.lock();
    Processor* p = idle_list;
    if (p)
    {
        idle_list = p.idle_next;
        p.idle = false;
        lock::@astore(npidle, npidle - 1);
    }
    idle_lock.unlock();
    if (!p)
    {
        lock::@fadd(nspinning, -1);
        return;
    }
    lock::@astore(p.wake, 1);
    lock::futex_wake(&p.wake, 1);
}

fn bool any_work() @private
{
    if (lock::@aload(gq_size) > 0) return true;
    for (int i = 0; i < nprocs; i++)
    {
        if (!allp[i].empty()) return true;
    }
    return false;
}

fn Goroutine* findrunnable(Processor* p) @private
{
    bool spinning = false;
    while (true)
    {
        Goroutine* g;
        // Check the global queue now and then so it cannot starve.
        if (p.sched_tick++ % 61 == 0 && (g = global_get(p, 1)))
        {
            nonspinning(&spinning);
            return g;
        }
        if ((g = p.get()) || (g = global_get(p, 0)))
        {
            nonspinning(&spinning);
            return g;
        }

        if (nprocs > 1 && (spinning || 2 * lock::@aload(nspinning) < nprocs - lock::@aload(npidle)))
        {
            if (!spinning)
            {
                spinning = true;
                lock::@fadd(nspinning, 1);
            }
            for (int attempt = 0; attempt < 4; attempt++)
            {
                uint start = p.rand();
                for (int i = 0; i < nprocs; i++)
                {
                    Processor* victim = &allp[(start + (uint)i) % (uint)nprocs];
                    if (victim == p) continue;
                    if ((g = p.steal_from(victim, attempt == 3)))
                    {
                        nonspinning(&spinning);
                        return g;
                    }
                }
            }
        }

        // Go to sleep. Publish idleness first, then re-check for work, so a
        // concurrent wakep() either sees us idle or we see its work.
        idle_lock.lock();
        if (lock::@aload(gq_size) > 0)
        {
            idle_lock.unlock();
            continue;
        }
        lock::@astore(p.wake, 0);
        p.idle = true;
        p.idle_next = idle_list;
        idle_list = p;
        lock::@astore(npidle, npidle + 1);
        idle_lock.unlock();

        if (spinning)
        {
            spinning = false;
            lock::@fadd(nspinning, -1);
        }

        if (any_work())
        {
            idle_lock.lock();
            if (p.idle)
            {
                remove_idle(p);
                idle_lock.unlock();
                continue;
            }
            idle_lock.unlock();
            // Someone already woke us; fall through and consume the wakeup.
        }
        while (lock::@aload(p.wake) == 0) lock::futex_wait(&p.wake, 0);
        // wakep() counted us as spinning.
        spinning = true;
    }
}

fn void remove_idle(Processor* p) @private
{
    Processor** link = &idle_list;
    while (*link != p) link = &(*link).idle_next;
    *link = p.idle_next;
    p.idle = false;
    lock::@astore(npidle, npidle - 1);
}

fn void nonspinning(bool* spinning) @private
{
    if (!* spinning) return;
    *spinning = false;
    // The last spinning worker found work: wake another one in case there is more.
    if (lock::@fadd(nspinning, -1) == 1) wakep();
}

// ---------------------------------------------------------------------------
// Workers
// ---------------------------------------------------------------------------

fn int worker_main(void* arg) @private
{
    Processor* p = arg;
    Machine* m = m_self();
    m.p = p;
    $if (env::THREAD_SANITIZER):
        m.tsan_fiber = tsan::__tsan_get_current_fiber();
    $endif
    // A fresh thread still has the lazy temp allocator: remember it so each
    // goroutine can start with its own lazily created temp allocator.
    if (!m.lazy_temp) m.lazy_temp = allocators::current_temp;
    allocators::auto_create_temp = true;
    while (true)
    {
        Goroutine* g = findrunnable(p);
        execute(m, p, g);
    }
}

fn void execute(Machine* m, Processor* p, Goroutine* g) @private
{
    g.set_state(RUNNING);
    m.g = g;
    m.action = NONE;

    Allocator saved_temp = allocators::current_temp;
    TempAllocator* saved_top = allocators::top_temp;
    allocators::current_temp = g.temp_current ?: m.lazy_temp;
    allocators::top_temp = g.temp_top;

    $if (env::THREAD_SANITIZER):
        tsan::__tsan_switch_to_fiber(g.tsan_fiber, 0);
        context::ctx_switch(&m.sched_ctx, &g.ctx);
        tsan::__tsan_switch_to_fiber(m.tsan_fiber, 0);
    $else
        context::ctx_switch(&m.sched_ctx, &g.ctx);
    $endif

    g.temp_current = allocators::current_temp;
    g.temp_top = allocators::top_temp;
    allocators::current_temp = saved_temp;
    allocators::top_temp = saved_top;
    m.g = null;

    switch (m.action)
    {
        case PARK:
            ParkFn f = m.park_fn;
            void* a = m.park_arg;
            m.park_fn = null;
            g.set_state(WAITING);
            if (f && !f(g, a))
            {
                g.set_state(RUNNABLE);
                runq_put(p, g, true);
            }
        case YIELD:
            g.set_state(RUNNABLE);
            global_put(g);
        case EXIT:
            g.set_state(DEAD);
            lock::@fadd(ngoroutines, -1);
            goroutine::g_release(g);
        case NONE:
            abort("scheduler: goroutine switched out without an action");
    }
}

fn void g_entry() @private
{
    Goroutine* g = current();
    g.func(g.arg);
    g_exit();
}

/** Terminates the calling goroutine. */
fn void g_exit()
{
    Goroutine* g = current();
    if (!g) abort("g_exit called outside a goroutine");
    Machine* m = m_self();
    m.action = EXIT;
    context::ctx_switch(&g.ctx, &m.sched_ctx);
    unreachable();
}

// ---------------------------------------------------------------------------
// Public scheduling primitives
// ---------------------------------------------------------------------------

/** Starts a new goroutine running f(arg). */
fn void spawn(GoFn f, void* arg)
{
    ensure_started();
    Goroutine* g = goroutine::g_new(f, arg, &g_entry);
    lock::@fadd(ngoroutines, 1);
    Machine* m = m_self();
    if (m.p)
    {
        runq_put(m.p, g, true);
    }
    else
    {
        global_put(g);
    }
    wakep();
}

/**
 * Suspends the caller until ready() is called on it.
 * See the module documentation for the meaning of commit.
 */
fn void park(ParkFn commit, void* arg)
{
    Machine* m = m_self();
    Goroutine* g = m.g;
    if (!g)
    {
        park_thread(m, commit, arg);
        return;
    }
    m.action = PARK;
    m.park_fn = commit;
    m.park_arg = arg;
    context::ctx_switch(&g.ctx, &m.sched_ctx);
}

fn void park_thread(Machine* m, ParkFn commit, void* arg) @private
{
    if (!m.thread_g) m.thread_g = goroutine::g_new_thread();
    Goroutine* tg = m.thread_g;
    tg.set_state(WAITING);
    if (commit && !commit(tg, arg))
    {
        tg.set_state(RUNNING);
        return;
    }
    while (lock::@aload(tg.state) == (int)GoState.WAITING.ordinal)
    {
        lock::futex_wait(&tg.state, (int)GoState.WAITING.ordinal);
    }
    tg.set_state(RUNNING);
}

/**
 * Makes a parked goroutine runnable. Returns false if it was not parked
 * (e.g. someone else already woke it).
 */
fn bool ready(Goroutine* g)
{
    if (!g.cas_state(WAITING, RUNNABLE)) return false;
    if (g.is_thread)
    {
        lock::futex_wake(&g.state, 1);
        return true;
    }
    Machine* m = m_self();
    if (m.p)
    {
        runq_put(m.p, g, true);
    }
    else
    {
        global_put(g);
    }
    wakep();
    return true;
}

/** Makes a list of goroutines (linked through .next, already RUNNABLE) runnable. */
fn void inject(Goroutine* head, Goroutine* tail, int n)
{
    if (!head) return;
    global_put_batch(head, tail, n);
    for (int i = 0; i < n && lock::@aload(npidle) > 0; i++)
    {
        int before = lock::@aload(npidle);
        wakep();
        if (lock::@aload(npidle) == before) break;
    }
}

/** Lets other goroutines run. From a plain thread this yields the OS thread. */
fn void yield()
{
    Machine* m = m_self();
    Goroutine* g = m.g;
    if (!g)
    {
        thread::yield();
        return;
    }
    m.action = YIELD;
    context::ctx_switch(&g.ctx, &m.sched_ctx);
}
