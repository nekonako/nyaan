/**
 * @module nyaan::goroutine::timer
 * @description Runtime timers: a min-heap served by one timer thread.
 *
 * Timers are intrusive (no allocation) and can be re-armed and stopped.
 * Callbacks run on the timer thread and must be short and non-blocking
 * (typically they just call scheduler::ready). `stop` guarantees that the
 * callback is not running when it returns, so a Timer may live on a
 * goroutine stack.
 */
module nyaan::goroutine::timer @feat(LINUX, X86_64);

import nyaan::goroutine::lock;
import nyaan::goroutine::scheduler;
import nyaan::goroutine;
import std::thread;
import std::time;
import std::core::mem;

alias TimerFn = fn void(void* arg, ulong seq);

struct Timer
{
    long when;  // monotonic nanoseconds
    TimerFn f;
    void* arg;
    ulong seq;  // passed to f, lets owners detect stale firings
    int idx;  // heap index + 1, 0 when not queued
}

Lock tlock @private;
Timer** heap @private;
int heap_len @private;
int heap_cap @private;
int wake_seq @private;
Timer* running @private;
int started @private;
// std::thread's callback reads the Thread struct after create() returns, so it must outlive the call.
Thread timer_thread @private;

/** Monotonic time in nanoseconds. */
fn long nanotime() => (long)clock::now();

fn void ensure_started() @private
{
    if (lock::@aload(started)) return;
    tlock.lock();
    if (!started)
    {
        if (catch timer_thread.create(&timer_main, null)) abort("timer: cannot create timer thread");
        (void)timer_thread.detach();
        lock::@astore(started, 1);
    }
    tlock.unlock();
}

fn bool less(int i, int j) @private @inline => heap[i].when < heap[j].when;

fn void swap(int i, int j) @private @inline
{
    Timer* t = heap[i];
    heap[i] = heap[j];
    heap[j] = t;
    heap[i].idx = i + 1;
    heap[j].idx = j + 1;
}

fn void sift_up(int i) @private
{
    while (i > 0)
    {
        int parent = (i - 1) / 2;
        if (!less(i, parent)) break;
        swap(i, parent);
        i = parent;
    }
}

fn void sift_down(int i) @private
{
    while (true)
    {
        int l = 2 * i + 1;
        if (l >= heap_len) break;
        int m = l;
        if (l + 1 < heap_len && less(l + 1, l)) m = l + 1;
        if (!less(m, i)) break;
        swap(i, m);
        i = m;
    }
}

fn void remove_locked(Timer* t) @private
{
    int i = t.idx - 1;
    t.idx = 0;
    heap_len--;
    if (i == heap_len) return;
    heap[i] = heap[heap_len];
    heap[i].idx = i + 1;
    sift_down(i);
    sift_up(i);
}

/** Arms (or re-arms) t to fire at monotonic time `when` (ns). */
fn void Timer.reset_at(&t, long when)
{
    ensure_started();
    tlock.lock();
    if (t.idx) remove_locked(t);
    t.when = when;
    if (heap_len == heap_cap)
    {
        heap_cap = heap_cap ? heap_cap * 2 : 64;
        heap = mem::realloc(heap, (sz)heap_cap * (sz)usz::size);
    }
    heap[heap_len] = t;
    t.idx = ++heap_len;
    sift_up(heap_len - 1);
    bool earliest = heap[0] == t;
    if (earliest) lock::@fadd(wake_seq, 1);
    tlock.unlock();
    if (earliest) lock::futex_wake(&wake_seq, 1);
}

/** Arms t to fire after d. */
fn void Timer.reset(&t, Duration d) => t.reset_at(nanotime() + (long)d.to_nano());

/**
 * Stops t. Returns true if it was pending (and will now never fire).
 * When it returns, the callback is guaranteed not to be running.
 */
fn bool Timer.stop(&t)
{
    if (!lock::@aload(started)) return false;
    tlock.lock();
    if (t.idx)
    {
        remove_locked(t);
        tlock.unlock();
        return true;
    }
    while (running == t)
    {
        tlock.unlock();
        thread::yield();
        tlock.lock();
    }
    tlock.unlock();
    return false;
}

fn int timer_main(void* arg) @private
{
    tlock.lock();
    while (true)
    {
        if (heap_len == 0)
        {
            int seq = wake_seq;
            tlock.unlock();
            lock::futex_wait(&wake_seq, seq);
            tlock.lock();
            continue;
        }
        Timer* t = heap[0];
        long now = nanotime();
        if (t.when > now)
        {
            int seq = wake_seq;
            long timeout = t.when - now;
            tlock.unlock();
            lock::futex_wait_timeout(&wake_seq, seq, timeout);
            tlock.lock();
            continue;
        }
        remove_locked(t);
        running = t;
        TimerFn f = t.f;
        void* a = t.arg;
        ulong s = t.seq;
        tlock.unlock();
        f(a, s);
        tlock.lock();
        running = null;
    }
}

// ---------------------------------------------------------------------------
// sleep
// ---------------------------------------------------------------------------

fn void sleep_fire(void* g, ulong seq) @private
{
    scheduler::ready((Goroutine*)g);
}

fn bool sleep_commit(Goroutine* g, void* t) @private
{
    Timer* tm = t;
    tm.arg = g;
    tm.reset_at(tm.when);
    return true;
}

/** Pauses the current goroutine (or thread) for at least d. */
fn void sleep(Duration d)
{
    if ((long)d <= 0)
    {
        scheduler::yield();
        return;
    }
    if (!scheduler::in_goroutine())
    {
        (void)thread::sleep(d);
        return;
    }
    Timer t = { .when = nanotime() + (long)d.to_nano(), .f = &sleep_fire };
    scheduler::park(&sleep_commit, &t);
}
