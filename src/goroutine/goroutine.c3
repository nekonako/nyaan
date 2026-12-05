/**
 * @module nyaan::goroutine
 * @description Goroutine objects, stacks and the goroutine free-list.
 *
 * Each goroutine runs on its own mmap'd stack with a guard page at the low
 * end. Finished goroutines (and their stacks) are cached and reused, so
 * spawning is cheap and does not hit mmap/munmap on the hot path.
 */
module nyaan::goroutine @feat(LINUX, X86_64);

import nyaan::goroutine::context;
import nyaan::goroutine::lock;
import nyaan::goroutine::tsan;
import std::os::posix;
import std::core::mem;
import std::core::mem::allocators;
import std::time;

/** Default usable stack size for goroutines (256 KiB, committed lazily by the kernel). */
const usz DEFAULT_STACK = 256 * 1024;
const usz GUARD = 4096;
/** Maximum number of finished goroutines kept for reuse. */
const int MAX_CACHED = 1024;
/** Page size of the per-goroutine arena (pages are only allocated on first use). */
const usz ARENA_PAGE = 32 * 1024;

const CInt MAP_NORESERVE = 0x4000;
const CInt MAP_STACK = 0x20000;

enum GoState :
char
{
    RUNNABLE, RUNNING, WAITING, DEAD
}

/** Function signature for goroutine entry point. */
alias GoFn = fn void(void*);

/**
 * Goroutine represents a lightweight thread managed by the scheduler.
 *
 *   ctx          saved stack pointer for context switching
 *   func, arg    entry point
 *   stack_base   start of the mapping (guard page included), stack_len its size
 *   state        GoState ordinal, accessed atomically
 *   next         intrusive link for run queues / free list
 *   id           unique goroutine id
 *   is_thread    true for the pseudo-goroutine representing a plain OS thread
 *   temp_*       the goroutine's own temp allocator state (tmem / @pool)
 *   arena        growable arena freed when the goroutine exits
 */
struct Goroutine
{
    Context ctx;
    GoFn func;
    void* arg;
    void* stack_base;
    usz stack_len;
    int state;
    Goroutine* next;
    long id;
    bool is_thread;
    Allocator temp_current;
    TempAllocator* temp_top;
    DynamicArenaAllocator arena;

    void* tsan_fiber;
}

Lock free_lock @private;
Goroutine* free_list @private;
int free_count @private;
long next_id @private;
usz stack_size = DEFAULT_STACK;

macro GoState Goroutine.get_state(&g) => (GoState)lock::@aload(g.state);
macro void Goroutine.set_state(&g, GoState s) => lock::@astore(g.state, (int)s.ordinal);

/** Returns true if the state was `from` and is now `to`. */
macro bool Goroutine.cas_state(&g, GoState from, GoState to) => lock::@cas(g.state, (int)from.ordinal, (int)to.ordinal);

/**
 * g_new returns a goroutine ready to run f(arg), reusing a cached one if possible.
 * entry is the function that ctx_switch will jump into.
 */
fn Goroutine* g_new(GoFn f, void* arg, void* entry)
{
    Goroutine* g = null;
    free_lock.lock();
    if (free_list)
    {
        g = free_list;
        free_list = g.next;
        free_count--;
    }
    free_lock.unlock();

    if (!g)
    {
        g = mem::new(Goroutine);
        usz len = stack_size + GUARD;
        void* base = posix::mmap(null, len, posix::PROT_READ | posix::PROT_WRITE,
            posix::MAP_PRIVATE | posix::MAP_ANONYMOUS | MAP_NORESERVE | MAP_STACK, -1, 0);
        if (base == posix::MAP_FAILED) abort("goroutine: out of memory allocating stack");
        posix::mprotect(base, GUARD, posix::PROT_NONE);
        g.stack_base = base;
        g.stack_len = len;
    }
    g.func = f;
    g.arg = arg;
    g.next = null;
    g.is_thread = false;
    g.temp_current = null;
    g.temp_top = null;
    g.id = lock::@fadd(next_id, 1) + 1;
    g.arena.init(mem, ARENA_PAGE);
    $if (env::THREAD_SANITIZER):
        g.tsan_fiber = tsan::__tsan_create_fiber(0);
    $endif
    g.set_state(RUNNABLE);
    context::ctx_init(&g.ctx, g.stack_base + g.stack_len, entry);
    return g;
}

/** g_release frees per-run resources and caches the goroutine for reuse. */
fn void g_release(Goroutine* g)
{
    g.arena.free();
    if (g.temp_top)
    {
        g.temp_top.free();
        g.temp_top = null;
    }
    g.temp_current = null;
    g.func = null;
    g.arg = null;

    free_lock.lock();
    if (free_count < MAX_CACHED)
    {
        g.next = free_list;
        free_list = g;
        free_count++;
        free_lock.unlock();
        return;
    }
    free_lock.unlock();
    posix::munmap(g.stack_base, g.stack_len);
    mem::free(g);
}

/** Allocates the pseudo-goroutine used to park a plain OS thread. */
fn Goroutine* g_new_thread()
{
    Goroutine* g = mem::new(Goroutine);
    g.is_thread = true;
    g.id = lock::@fadd(next_id, 1) + 1;
    g.set_state(RUNNING);
    return g;
}

/**
 * Starts a goroutine running f() or f(arg).
 * f must be a function pointer taking zero arguments or one pointer argument.
 */
macro void @go(f, arg = null)
{
    $assert $Typeof(f)::kind == TypeKind.FUNC || $Typeof(f)::kind == TypeKind.POINTER: "Expected a function pointer";
    // Calling a fn void() through fn void(void*) is fine on SysV x86_64:
    // the extra argument register is simply ignored.
    scheduler::spawn((GoFn)f, (void*)arg);
}

/** Pauses the current goroutine (or thread) for at least d. */
fn void sleep(Duration d) => timer::sleep(d);

/** Lets other goroutines run. */
fn void yield() => scheduler::yield();

/** Terminates the calling goroutine (deferred statements do not run). */
fn void exit() => scheduler::g_exit();

/** Returns true when called from inside a goroutine. */
fn bool in_goroutine() => scheduler::in_goroutine();

/** Number of live goroutines. */
fn int num_goroutine() => scheduler::num_goroutine();

/** Sets the number of worker threads. Must be called before the runtime starts. */
fn void set_max_procs(int n) => scheduler::set_max_procs(n);

/** Number of worker threads (0 until the runtime starts). */
fn int max_procs() => scheduler::procs();

/**
 * Returns an arena allocator owned by the current goroutine; everything
 * allocated from it is freed when the goroutine exits. Outside a goroutine
 * this returns the heap allocator.
 */
fn Allocator current_allocator()
{
    Goroutine* g = scheduler::current();
    if (!g) return mem;
    return &g.arena;
}
