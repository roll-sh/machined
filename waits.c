// waits <file> <seconds>: writes and syncs 4 KiB every 100 ms, and says how long each took.
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>
static double now(void) {
  struct timespec t;
  clock_gettime(CLOCK_MONOTONIC, &t);
  return t.tv_sec + t.tv_nsec / 1e9;
}
static int by(const void *a, const void *b) {
  double x = *(const double *)a, y = *(const double *)b;
  return (x > y) - (x < y);
}
int main(int argc, char **argv) {
  static double took[1 << 16];
  int n = 0;
  char b[4096] = "x";
  double end = now() + atof(argv[2]);
  int fd = open(argv[1], O_CREAT | O_WRONLY, 0600);
  (void)argc;
  while (now() < end && n < (1 << 16)) {
    double at = now();
    if (pwrite(fd, b, sizeof b, (n % 64) * 4096L) != sizeof b || fsync(fd)) {
      perror("write");
      return 1;
    }
    took[n] = now() - at;
    if (took[n] > 1) {
      printf("  waited %.1f s, with %.0f s to go\n", took[n], end - now());
      fflush(stdout);
    }
    n++;
    usleep(100000);
  }
  qsort(took, n, sizeof *took, by);
  printf("RESULT writes=%d half=%.3fs p90=%.3fs p99=%.3fs longest=%.1fs\n", n, took[n / 2], took[n * 9 / 10],
         took[n * 99 / 100], took[n - 1]);
}
