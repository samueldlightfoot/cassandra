// Runs ON the Cassandra node. Hardware scaling H(N): N independent single-threaded jobs, one pinned per listed
// CPU, for S seconds; prints total operations. Kernel "l2": dependent read-modify-write walk over a private 1 MiB
// buffer (L2-resident, ALU + load/store) — the pre-registered H(N). Kernel "mem": the same walk over a private
// 64 MiB buffer (memory-bound), reported for context.
// Usage: calib <l2|mem> <seconds> <cpu> [cpu...]
#define _GNU_SOURCE
#include <pthread.h>
#include <sched.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <stdatomic.h>
static size_t words; static double secs; static atomic_int go, stop;
typedef struct { int cpu; uint64_t ops; } job;
static void *run(void *a) {
  job *j = a; cpu_set_t s; CPU_ZERO(&s); CPU_SET(j->cpu, &s); pthread_setaffinity_np(pthread_self(), sizeof s, &s);
  uint64_t *b = malloc(words * 8); for (size_t i = 0; i < words; i++) b[i] = i * 0x9E3779B97F4A7C15ull;
  uint64_t x = j->cpu + 1, n = 0; size_t m = words - 1;
  while (!atomic_load(&go));
  while (!atomic_load_explicit(&stop, memory_order_relaxed)) {
    for (int k = 0; k < 4096; k++) { size_t i = (x >> 17) & m; x ^= b[i]; x *= 0xff51afd7ed558ccdull; b[i] = x; }
    n += 4096;
  }
  j->ops = n; free(b); return 0;
}
int main(int c, char **v) {
  words = (strcmp(v[1], "l2") == 0 ? (1u << 20) : (64u << 20)) / 8; secs = atof(v[2]);
  int n = c - 3; pthread_t t[n]; job j[n];
  for (int i = 0; i < n; i++) { j[i].cpu = atoi(v[i + 3]); pthread_create(&t[i], 0, run, &j[i]); }
  struct timespec w = {1, 0}; nanosleep(&w, 0); atomic_store(&go, 1);
  w.tv_sec = (time_t) secs; nanosleep(&w, 0); atomic_store(&stop, 1);
  uint64_t tot = 0; for (int i = 0; i < n; i++) { pthread_join(t[i], 0); tot += j[i].ops; }
  printf("%s n=%d ops_per_s=%.0f per_cpu=%.0f cpus=", v[1], n, tot / secs, tot / secs / n);
  for (int i = 0; i < n; i++) printf("%s%d:%.0f", i ? "," : "", j[i].cpu, j[i].ops / secs);
  printf("\n");
}
