// thrash <MiB> <threads>: fills memory with bytes that hardly compress, then writes to random pages.
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/mman.h>
static uint8_t *mem;
static uint64_t pages;
static uint64_t next(uint64_t *s) { *s ^= *s << 13; *s ^= *s >> 7; *s ^= *s << 17; return *s; }
static void *run(void *arg) {
  uint64_t s = 88172645463325252ull + (uintptr_t)arg * 7919;
  for (;;) {
    uint64_t *p = (uint64_t *)(mem + (next(&s) % pages) * 4096);
    p[next(&s) % 512] = next(&s);
  }
  return 0;
}
int main(int argc, char **argv) {
  uint64_t mib = strtoull(argv[1], 0, 10);
  int threads = atoi(argv[2]);
  (void)argc;
  pages = mib << 8;
  mem = mmap(0, mib << 20, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  uint64_t s = 1234567;
  for (uint64_t i = 0; i < pages * 512; i++) ((uint64_t *)mem)[i] = next(&s);
  puts("filled");
  fflush(stdout);
  pthread_t t;
  for (long i = 1; i < threads; i++) pthread_create(&t, 0, run, (void *)i);
  run(0);
}
