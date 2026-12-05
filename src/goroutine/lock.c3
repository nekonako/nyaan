/**
 * @module nyaan::goroutine::lock
 * @description Futex-based primitives used by the runtime.
 *
 * Lock is a zero-value-usable mutex (no init required), suitable for the
 * short critical sections inside channels, timers and the scheduler.
 * It spins briefly and then sleeps in the kernel via futex.
 */
module nyaan::goroutine::lock @feat(LINUX, X86_64);

import std::atomic;

extern fn long syscall(long number, ...);

const long SYS_FUTEX = 202;
const int FUTEX_WAIT_PRIVATE = 128;
const int FUTEX_WAKE_PRIVATE = 129;

struct Timespec
{
    long tv_sec;
    long tv_nsec;
}

/** Sleep while *addr == val. May return spuriously. */
fn void futex_wait(int* addr, int val)
{
    syscall(SYS_FUTEX, addr, FUTEX_WAIT_PRIVATE, val, null, null, 0);
}

/** Sleep while *addr == val, for at most timeout_ns nanoseconds. */
fn void futex_wait_timeout(int* addr, int val, long timeout_ns)
{
    if (timeout_ns <= 0) return;
    Timespec ts = { .tv_sec = timeout_ns / 1_000_000_000, .tv_nsec = timeout_ns % 1_000_000_000 };
    syscall(SYS_FUTEX, addr, FUTEX_WAIT_PRIVATE, val, &ts, null, 0);
}

/** Wake up to n threads sleeping on addr. */
fn void futex_wake(int* addr, int n)
{
    syscall(SYS_FUTEX, addr, FUTEX_WAKE_PRIVATE, n, null, null, 0);
}

macro void cpu_relax()
{
    asm("pause");
}

// Sequentially consistent atomic helpers on plain fields (pointers go through uptr).
macro @aload(#v)
{
    $if $Typeof(#v)::kind == TypeKind.POINTER:
        return ($Typeof(#v))(uptr)@atomic_load(*(uptr*)&#v);
    $else
        return @atomic_load(#v);
    $endif
}

macro void @astore(#v, x)
{
    $if $Typeof(#v)::kind == TypeKind.POINTER:
        @atomic_store(*(uptr*)&#v, (uptr)x);
    $else
        @atomic_store(#v, x);
    $endif
}

macro bool @cas(#v, old, new)
{
    $if $Typeof(#v)::kind == TypeKind.POINTER:
        return mem::compare_exchange((uptr*)&#v, (uptr)old, (uptr)new, $volatile: false) == (uptr)old;
    $else
        return mem::compare_exchange(&#v, old, new, $volatile: false) == old;
    $endif
}

macro @xchg(#v, x)
{
    while (true)
    {
        $Typeof(#v) old = @aload(#v);
        if (@cas(#v, old, x)) return old;
    }
}

macro @fadd(#v, x) => atomic::fetch_add(&#v, x);

/**
 * Lock is a futex mutex (Drepper's 3-state algorithm).
 * state: 0 = unlocked, 1 = locked, 2 = locked with waiters.
 * The zero value is an unlocked Lock.
 */
struct Lock
{
    int state;
}

fn void Lock.lock(&l) @inline
{
    if (@cas(l.state, 0, 1)) return;
    l.lock_slow();
}

fn bool Lock.try_lock(&l) @inline
{
    return @cas(l.state, 0, 1);
}

fn void Lock.lock_slow(&l) @noinline
{
    for (int i = 0; i < 64; i++)
    {
        cpu_relax();
        if (@aload(l.state) == 0 && @cas(l.state, 0, 1)) return;
    }
    int c = @xchg(l.state, 2);
    while (c != 0)
    {
        futex_wait(&l.state, 2);
        c = @xchg(l.state, 2);
    }
}

fn void Lock.unlock(&l) @inline
{
    if (@xchg(l.state, 0) == 2) futex_wake(&l.state, 1);
}
