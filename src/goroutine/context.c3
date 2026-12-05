/**
 * @module nyaan::goroutine::context
 * @description Machine context (CPU register) management for goroutine switching.
 *
 * Provides low-level context switching primitives using x86_64 assembly.
 * Implements save/restore of callee-saved registers and stack pointer
 * for cooperative multitasking.
 *
 * Platform requirements: Linux x86_64
 */
module nyaan::goroutine::context @feat(LINUX, X86_64);

/**
 * Context holds the saved machine state for a goroutine.
 *
 * Fields:
 *   sp - Saved stack pointer (rsp on x86_64)
 *
 * The stack pointed to by sp must contain properly formatted register
 * state as constructed by ctx_init().
 */
struct Context
{
    void* sp;
}

/**
 * ctx_switch performs a context switch between two goroutines.
 *
 * Saves all callee-saved registers (rbp, rbx, r12-r15) and the stack
 * pointer to 'save' context, then restores the same registers from
 * 'load' context. This implements cooperative context switching where
 * control is explicitly transferred.
 *
 * Assembly calling convention: System V AMD64 ABI
 * - rdi = save context pointer
 * - rsi = load context pointer
 *
 * @noinline is required: the asm assumes args are in rdi/rsi per the
 * SysV calling convention. Inlining breaks that assumption → SIGSEGV
 *
 * @param save Context pointer where current state is saved
 * @param load Context pointer from which state is restored
 */
fn void ctx_switch(Context* save, Context* load) @naked @nostrip @noinline
{
    asm
    {
        pushq $rbp;
        pushq $rbx;
        pushq $r12;
        pushq $r13;
        pushq $r14;
        pushq $r15;
        movq[$rdi], $rsp;
        movq $rsp, [$rsi];
        popq $r15;
        popq $r14;
        popq $r13;
        popq $r12;
        popq $rbx;
        popq $rbp;
        ret;
    }
}

/**
 * ctx_init initializes a context for a new goroutine.
 *
 * Sets up the stack frame and register state so that when ctx_switch
 * loads this context, execution begins at the entry point. Aligns the
 * stack pointer to 16-byte boundary (System V ABI requirement) and
 * initializes all callee-saved registers to zero.
 *
 * Stack layout after initialization:
 *   [sp+48]  ← r15 (0)
 *   [sp+40]  ← r14 (0)
 *   [sp+32]  ← r13 (0)
 *   [sp+24]  ← r12 (0)
 *   [sp+16]  ← rbx (0)
 *   [sp+8]   ← rbp (0) - must be 0 for frame chain termination
 *   [sp]     ← entry function pointer
 *   stack_top (16-byte aligned entry)
 *
 * @param c Context structure to initialize
 * @param stack_top Top of allocated stack (high address)
 * @param entry Function pointer to execute when context is loaded
 */
fn void ctx_init(Context* c, void* stack_top, void* entry)
{
    ulong* sp = (ulong*)((uptr)stack_top & ~0xFul);
    *--sp = 0;
    *--sp = (ulong)entry;
    sp -= 6;
    sp[0] = 0;
    sp[1] = 0;
    sp[2] = 0;
    sp[3] = 0;
    sp[4] = 0;
    sp[5] = 0;
    c.sp = sp;
}
