module nyaan::goroutine::tsan @feat(LINUX, X86_64, TSAN);

extern fn void* __tsan_get_current_fiber();
extern fn void* __tsan_create_fiber(uint flags);
extern fn void __tsan_switch_to_fiber(void* fiber, uint flags);
extern fn void __tsan_destroy_fiber(void* fiber);
