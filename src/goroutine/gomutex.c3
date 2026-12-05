/**
 * @module nyaan::goroutine::gomutex
 * @description A mutex that parks goroutines instead of blocking threads.
 * The zero value is unlocked. Waiters are served in FIFO order (direct
 * hand-off), so it is starvation free. Usable from plain threads too.
 *
 *   GoMutex mu;
 *   mu.@in_lock() { counter++; };
 */
module nyaan::goroutine::gomutex @feat(LINUX, X86_64);

import nyaan::goroutine::lock;
import nyaan::goroutine;
import nyaan::goroutine::scheduler;
import nyaan::goroutine::hchan;

struct MutexWaiter @private
{
    Goroutine* g;
    MutexWaiter* next;
}

struct GoMutex
{
    Lock l;
    bool locked;
    MutexWaiter* head;
    MutexWaiter* tail;
}

/** Kept for compatibility; the zero value is already initialised. */
fn void GoMutex.init(&m)
{
    *m = {};
}

fn bool GoMutex.try_lock(&m)
{
    m.l.lock();
    defer m.l.unlock();
    if (m.locked) return false;
    m.locked = true;
    return true;
}

fn void GoMutex.lock(&m)
{
    m.l.lock();
    if (!m.locked)
    {
        m.locked = true;
        m.l.unlock();
        return;
    }
    MutexWaiter w = { .g = scheduler::self() };
    if (m.tail)
    {
        m.tail.next = &w;
    }
    else
    {
        m.head = &w;
    }
    m.tail = &w;
    // Ownership is handed to us by unlock(); nothing to do after waking.
    scheduler::park(&hchan::unlock_commit, &m.l);
}

fn void GoMutex.unlock(&m)
{
    m.l.lock();
    if (!m.locked)
    {
        m.l.unlock();
        abort("unlock of unlocked GoMutex");
    }
    MutexWaiter* w = m.head;
    if (!w)
    {
        m.locked = false;
        m.l.unlock();
        return;
    }
    m.head = w.next;
    if (!m.head) m.tail = null;
    Goroutine* g = w.g;
    m.l.unlock();
    scheduler::ready(g);
}

macro void GoMutex.@in_lock(&m; @body)
{
    m.lock();
    defer m.unlock();
    @body();
}
