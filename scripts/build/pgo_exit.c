// Preloaded into an instrumented coordd by scripts/build/pgo.sh: SIGTERM ends
// the process through exit(), which writes the profile's counters.
#include <pthread.h>
#include <signal.h>
#include <stdlib.h>

static void *wait_for_term(void *unused) {
    sigset_t term;
    int got;
    sigemptyset(&term);
    sigaddset(&term, SIGTERM);
    sigwait(&term, &got);
    exit(0);
    return unused;
}

__attribute__((constructor)) static void exit_on_term(void) {
    sigset_t term;
    pthread_t thread;
    sigemptyset(&term);
    sigaddset(&term, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &term, NULL);
    pthread_create(&thread, NULL, wait_for_term, NULL);
}
