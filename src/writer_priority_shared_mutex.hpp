#pragma once

#include <pthread.h>

#include <cerrno>
#include <system_error>

namespace sidecar {

// A SharedMutex (usable with std::unique_lock/std::shared_lock) whose waiting writer blocks NEW
// readers, so a writer only ever waits for the readers already inside to finish.
//
// Why not std::shared_mutex: on glibc it is a default-initialized pthread_rwlock_t, which
// prefers readers - a reader may enter while a writer is waiting. subscription_manager's readers
// are worker threads matching back to back; as soon as two of them overlap, the reader count
// never drops to zero and the writer (the single ASIO I/O thread, doing a subscribe/restore/
// remove) can wait indefinitely - stalling every NATS read, publish and PING/PONG with it.
// Measured with benchmarks/reload_latency_bench.cpp: 4 saturated workers starved a single
// restore() for the whole 10 s run; 2 saturated workers gave 158 ms worst-case per call.
//
// The one constraint this adds: a thread must never take the shared lock while already holding
// it (PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP deadlocks if a writer queues in between).
// Production readers never nest: a worker holds acquire_tree()'s guard only across synchronous
// deserialize+match calls that take no subscription_manager lock of their own.
class writer_priority_shared_mutex {
public:
    writer_priority_shared_mutex() {
        pthread_rwlockattr_t attr;
        pthread_rwlockattr_init(&attr);
#if defined(__GLIBC__)
        pthread_rwlockattr_setkind_np(&attr, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
#endif
        const int rc = pthread_rwlock_init(&m_lock, &attr);
        pthread_rwlockattr_destroy(&attr);
        if (rc != 0) throw std::system_error(rc, std::generic_category(), "pthread_rwlock_init");
    }
    ~writer_priority_shared_mutex() { pthread_rwlock_destroy(&m_lock); }

    writer_priority_shared_mutex(const writer_priority_shared_mutex&) = delete;
    writer_priority_shared_mutex& operator=(const writer_priority_shared_mutex&) = delete;

    void lock() { check(pthread_rwlock_wrlock(&m_lock), "pthread_rwlock_wrlock"); }
    bool try_lock() { return pthread_rwlock_trywrlock(&m_lock) == 0; }
    void unlock() { pthread_rwlock_unlock(&m_lock); }

    void lock_shared() { check(pthread_rwlock_rdlock(&m_lock), "pthread_rwlock_rdlock"); }
    bool try_lock_shared() { return pthread_rwlock_tryrdlock(&m_lock) == 0; }
    void unlock_shared() { pthread_rwlock_unlock(&m_lock); }

private:
    static void check(int rc, const char* what) {
        if (rc != 0) throw std::system_error(rc, std::generic_category(), what);
    }

    pthread_rwlock_t m_lock;
};

}  // namespace sidecar
