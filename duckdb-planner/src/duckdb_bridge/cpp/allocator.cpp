// DuckDB allocates every plan object with `new`. These definitions replace the
// global allocation operators so that C++ shares the allocator the Rust side of
// the process uses, which serves small allocations from a per-thread cache
// without taking a lock.

#include <cstddef>
#include <new>

extern "C" {
void *_rjem_malloc(std::size_t size);
void _rjem_free(void *pointer);
int _rjem_posix_memalign(void **pointer, std::size_t alignment, std::size_t size);
}

void *operator new(std::size_t size) {
	auto pointer = _rjem_malloc(size);
	if (!pointer) {
		throw std::bad_alloc();
	}
	return pointer;
}

void *operator new(std::size_t size, std::align_val_t alignment) {
	void *pointer = nullptr;
	if (_rjem_posix_memalign(&pointer, static_cast<std::size_t>(alignment), size) != 0) {
		throw std::bad_alloc();
	}
	return pointer;
}

void *operator new(std::size_t size, const std::nothrow_t &) noexcept {
	return _rjem_malloc(size);
}

void *operator new(std::size_t size, std::align_val_t alignment, const std::nothrow_t &) noexcept {
	void *pointer = nullptr;
	if (_rjem_posix_memalign(&pointer, static_cast<std::size_t>(alignment), size) != 0) {
		return nullptr;
	}
	return pointer;
}

void *operator new[](std::size_t size) {
	return operator new(size);
}

void *operator new[](std::size_t size, std::align_val_t alignment) {
	return operator new(size, alignment);
}

void *operator new[](std::size_t size, const std::nothrow_t &tag) noexcept {
	return operator new(size, tag);
}

void *operator new[](std::size_t size, std::align_val_t alignment, const std::nothrow_t &tag) noexcept {
	return operator new(size, alignment, tag);
}

void operator delete(void *pointer) noexcept {
	_rjem_free(pointer);
}

void operator delete(void *pointer, std::size_t) noexcept {
	_rjem_free(pointer);
}

void operator delete(void *pointer, std::align_val_t) noexcept {
	_rjem_free(pointer);
}

void operator delete(void *pointer, std::size_t, std::align_val_t) noexcept {
	_rjem_free(pointer);
}

void operator delete(void *pointer, const std::nothrow_t &) noexcept {
	_rjem_free(pointer);
}

void operator delete(void *pointer, std::align_val_t, const std::nothrow_t &) noexcept {
	_rjem_free(pointer);
}

void operator delete[](void *pointer) noexcept {
	_rjem_free(pointer);
}

void operator delete[](void *pointer, std::size_t) noexcept {
	_rjem_free(pointer);
}

void operator delete[](void *pointer, std::align_val_t) noexcept {
	_rjem_free(pointer);
}

void operator delete[](void *pointer, std::size_t, std::align_val_t) noexcept {
	_rjem_free(pointer);
}

void operator delete[](void *pointer, const std::nothrow_t &) noexcept {
	_rjem_free(pointer);
}

void operator delete[](void *pointer, std::align_val_t, const std::nothrow_t &) noexcept {
	_rjem_free(pointer);
}
