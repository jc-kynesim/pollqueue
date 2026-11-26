#include <inttypes.h>
#include <semaphore.h>
#include <stdint.h>
#include <stdio.h>

#include <pollqueue.h>

#include "test_common.h"

struct timer_env_ss
{
	short revents;
	uint64_t time;
	sem_t sem;
};

static void
timer_cb(void *v, short revents)
{
	struct timer_env_ss * const te = v;
	te->revents = revents;
	te->time = time_ms();
	sem_post(&te->sem);
}

static int
test_timer(void)
{
	struct pollqueue * pq;
	struct polltask * pt;
	struct timer_env_ss env = {0};
	uint64_t now;
	uint64_t delta;
	int rv = 0;

	printf("Timers\n");

	sem_init(&env.sem, 0, 0);

	pq = pollqueue_new();
	if (pq == NULL) {
		printf("Pollqueue create failed\n");
		return 1;
	}
	pt = polltask_new_timer(pq, timer_cb, &env);
	if (pt == NULL) {
		printf("Polltask create failed\n");
		return 1;
	}
	now = time_ms();
	pollqueue_add_task(pt, 500);

	sem_wait(&env.sem);
	delta = env.time - now;
	printf("Delta = %" PRIu64 "ms\n", delta);
	polltask_delete(&pt);
	if (pt != NULL) {
		printf("PT not NULL after delete\n");
		rv = 1;
	}

	if (delta < 490 || delta > 600) {
		printf("Delta out of range - should be 500 (allow 490-600)\n");
		rv = 1;
	}

	pollqueue_finish(&pq);
	if (pq != NULL) {
		printf("PQ not NULL after finish\n");
		rv = 1;
	}
	printf(rv ? "FAIL\n" : "OK\n");

	sem_destroy(&env.sem);
	return rv;
}

//----------------------------------------------------------------------------

int
main(void)
{
	return test_timer();
}
