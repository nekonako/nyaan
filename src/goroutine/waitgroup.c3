/**
 * @module nyaan::goroutine::waitgroup
 * @description Go's sync.WaitGroup. The zero value is ready to use.
 *
 *   WaitGroup wg;
 *   for (int i = 0; i < 10; i++) wg.go(&worker, null);   // add(1) + go + done()
 *   wg.wait();
 *
 * wait() works from goroutines and from plain threads.
 */
module nyaan::goroutine::waitgroup @feat(LINUX, X86_64);

import nyaan::goroutine::lock;
import nyaan::goroutine;
import nyaan::goroutine::scheduler;
import nyaan::goroutine::hchan;
import std::core::mem;

struct WaitNode @private
{
    Goroutine* g;
    WaitNode* next;
}

struct WaitGroup
{
    Lock l;
    int count;
    WaitNode* waiters;
}

/** Kept for compatibility; the zero value is already initialised. */
fn void WaitGroup.init(&w)
{
    *w = {};
}

fn void WaitGroup.add(&w, int delta)
{
    w.l.lock();
    w.count += delta;
    if (w.count < 0)
    {
        w.l.unlock();
        abort("negative WaitGroup counter");
    }
    WaitNode* list = null;
    if (w.count == 0)
    {
        list = w.waiters;
        w.waiters = null;
    }
    w.l.unlock();
    while (list)
    {
        WaitNode* next = list.next;
        scheduler::ready(list.g);
        list = next;
    }
}

fn void WaitGroup.done(&w) => w.add(-1);

/** Blocks until the counter is zero. */
fn void WaitGroup.wait(&w)
{
    w.l.lock();
    if (w.count == 0)
    {
        w.l.unlock();
        return;
    }
    WaitNode node = { .g = scheduler::self(), .next = w.waiters };
    w.waiters = &node;
    scheduler::park(&hchan::unlock_commit, &w.l);
}

struct WgTask @private
{
    WaitGroup* wg;
    GoFn f;
    void* arg;
}

fn void wg_trampoline(void* p) @private
{
    WgTask t = *(WgTask*)p;
    mem::free(p);
    t.f(t.arg);
    t.wg.done();
}

/** Runs f(arg) in a new goroutine tracked by the wait group. */
fn void WaitGroup.go(&w, GoFn f, void* arg = null)
{
    w.add(1);
    WgTask* t = mem::new(WgTask, { w, f, arg });
    scheduler::spawn(&wg_trampoline, t);
}
