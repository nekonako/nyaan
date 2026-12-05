/**
 * @module nyaan::goroutine::processor
 * @description Per-processor run queue.
 *
 * The queue is a fixed 256-entry ring buffer. Only the owning worker
 * writes `tail`; the owner and thieves consume by CAS on `head`, so pushes
 * and pops are lock-free and stealing is safe. `runnext` holds the
 * goroutine that should run next (e.g. the one just woken by the running
 * goroutine), which gives channel ping-pong good locality.
 */
module nyaan::goroutine::processor @feat(LINUX, X86_64);

import nyaan::goroutine;
import nyaan::goroutine::lock;

const uint RUNQ_SIZE = 256;

struct Processor
{
    int id;
    uint head;
    uint tail;
    Goroutine* runnext;
    Goroutine* runq_overflow;
    Goroutine*[RUNQ_SIZE] runq;
    uint sched_tick;
    uint rand_state;
    // Idle-parking state (protected by the scheduler idle lock, `wake` is the futex word).
    int wake;
    bool idle;
    Processor* idle_next;
}

/** Returns true if the processor has no local work. */
fn bool Processor.empty(&p)
{
    return lock::@aload(p.head) == lock::@aload(p.tail) && lock::@aload(p.runnext) == null;
}

/**
 * Tries to put g on the local queue (owner only).
 * If next is true, g goes into runnext and the previous runnext is queued.
 * Returns false when the ring is full; the caller then takes half of the
 * ring with `take_half` and moves it to the global queue.
 */
fn bool Processor.put(&p, Goroutine* g, bool next)
{
    if (next)
    {
        Goroutine* old = lock::@xchg(p.runnext, g);
        if (!old) return true;
        g = old;
    }
    uint h = lock::@aload(p.head);
    uint t = p.tail;
    if (t - h < RUNQ_SIZE)
    {
        p.runq[t % RUNQ_SIZE] = g;
        lock::@astore(p.tail, t + 1);
        return true;
    }
    // Full: put g back where the caller can find it.
    p.runq_overflow = g;
    return false;
}

/**
 * Grabs half of the local ring into a linked list (owner only), used when the
 * ring is full. Returns the list head, with `count` set to its length.
 * Includes the overflowing goroutine left by `put`.
 */
fn Goroutine* Processor.take_half(&p, Goroutine** tail_out, int* count)
{
    while (true)
    {
        uint h = lock::@aload(p.head);
        uint t = p.tail;
        uint n = (t - h) / 2;
        if (n == 0)
        {
            Goroutine* g = p.runq_overflow;
            p.runq_overflow = null;
            g.next = null;
            *tail_out = g;
            *count = 1;
            return g;
        }
        Goroutine*[RUNQ_SIZE / 2 + 1] batch;
        for (uint i = 0; i < n; i++) batch[i] = p.runq[(h + i) % RUNQ_SIZE];
        if (!lock::@cas(p.head, h, h + n)) continue;
        batch[n] = p.runq_overflow;
        p.runq_overflow = null;
        for (uint i = 0; i < n; i++) batch[i].next = batch[i + 1];
        batch[n].next = null;
        *tail_out = batch[n];
        *count = (int)n + 1;
        return batch[0];
    }
}

/** Pops the next local goroutine (owner only). */
fn Goroutine* Processor.get(&p)
{
    Goroutine* next = lock::@aload(p.runnext);
    if (next && lock::@cas(p.runnext, next, null)) return next;
    while (true)
    {
        uint h = lock::@aload(p.head);
        uint t = p.tail;
        if (t == h) return null;
        Goroutine* g = p.runq[h % RUNQ_SIZE];
        if (lock::@cas(p.head, h, h + 1)) return g;
    }
}

/**
 * Steals half of victim's queue into p's ring and returns one goroutine to run.
 * Called by p's owner only. Safe against concurrent owner/thief operations on victim.
 */
fn Goroutine* Processor.steal_from(&p, Processor* victim, bool steal_next)
{
    uint t = p.tail;
    uint n;
    while (true)
    {
        uint h = lock::@aload(victim.head);
        uint vt = lock::@aload(victim.tail);
        n = vt - h;
        n = n - n / 2;
        if (n == 0)
        {
            if (!steal_next) return null;
            Goroutine* next = lock::@aload(victim.runnext);
            if (!next) return null;
            if (lock::@cas(victim.runnext, next, null)) return next;
            return null;
        }
        if (n > RUNQ_SIZE / 2) continue;  // inconsistent snapshot, retry
        for (uint i = 0; i < n; i++)
        {
            p.runq[(t + i) % RUNQ_SIZE] = victim.runq[(h + i) % RUNQ_SIZE];
        }
        if (lock::@cas(victim.head, h, h + n)) break;
    }
    n--;
    Goroutine* g = p.runq[(t + n) % RUNQ_SIZE];
    if (n > 0) lock::@astore(p.tail, t + n);
    return g;
}

/** Cheap per-processor pseudo random number (xorshift). */
fn uint Processor.rand(&p)
{
    uint x = p.rand_state;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    p.rand_state = x;
    return x;
}
