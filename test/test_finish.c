#include <assert.h>
#include <errno.h>
#include <inttypes.h>
#include <semaphore.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>

#include <pollqueue.h>

#include "test_common.h"

static int
test_create_finish(void)
{
	struct pollqueue * pq;
	printf("Create & finish\n");
	pq = pollqueue_new();
	if (pq == NULL) {
		printf("Pollqueue create failed\n");
		return 1;
	}
	pollqueue_finish(&pq);
	if (pq != NULL) {
		printf("PQ not NULL after finish\n");
		return 1;
	}
	printf("OK\n");
	return 0;
}

//----------------------------------------------------------------------------

struct finish_wait_env_ss
{
	short revents;
	uint64_t time;
	struct polltask * pt;
};

static void
finish_wait_cb(void *v, short revents)
{
	struct finish_wait_env_ss * const te = v;
	te->revents = revents;
	te->time = time_ms();
	polltask_delete(&te->pt);
}

static int
test_finish_wait(void)
{
	struct pollqueue * pq;
	struct finish_wait_env_ss env = {0};
	uint64_t now;
	uint64_t delta;
	int rv = 0;

	printf("Finish waits for timer task\n");

	pq = pollqueue_new();
	if (pq == NULL) {
		printf("Pollqueue create failed\n");
		return 1;
	}
	env.pt = polltask_new_timer(pq, finish_wait_cb, &env);
	if (env.pt == NULL) {
		printf("Polltask create failed\n");
		return 1;
	}
	now = time_ms();
	pollqueue_add_task(env.pt, 500);

	pollqueue_finish(&pq);
	if (pq != NULL) {
		printf("PQ not NULL after finish\n");
		rv = 1;
	}

	delta = time_ms() - now;
	printf("Delta to finish = %" PRIu64 "ms\n", delta);
	if (delta < 490 || delta > 600) {
		printf("Delta out of range - should be 500 (allow 490-600)\n");
		rv = 1;
	}

	delta = env.time - now;
	printf("Delta to cb = %" PRIu64 "ms\n", delta);
	if (delta < 490 || delta > 600) {
		printf("Delta out of range - should be 500 (allow 490-600)\n");
		rv = 1;
	}

	if (env.revents != 0) {
		printf("Revents not zero\n");
		rv = 1;
	}

	printf(rv ? "FAIL\n" : "OK\n");
	return rv;
}

//----------------------------------------------------------------------------

static void
finish_timeout_cb(void *v, short revents)
{
	(void)v;
	(void)revents; // Avoid unused warning if NDEBUG
	assert(revents == 0);
}

static int
test_finish_timeout(void)
{
	struct pollqueue * pq;
	uint64_t now;
	uint64_t delta;
	int t;
	int rv = 0;
	printf("Finish timeout\n");

	pq = pollqueue_new();
	if (pq == NULL) {
		printf("Pollqueue create failed\n");
		return 1;
	}
	now = time_ms();
	pollqueue_timer_once(pq, finish_timeout_cb, NULL, 1000);
	t = pollqueue_finish_timeout(&pq, 0);
	if (t != 1) {
		printf("First finish did not timeout (0)\n");
		rv = 1;
	}
	t = pollqueue_finish_timeout(&pq, 500);
	if (t != 1) {
		printf("Second finish did not timeout (500)\n");
		rv = 1;
	}
	delta = time_ms() - now;
	printf("Delta to finish 2 = %" PRIu64 "ms\n", delta);
	if (delta < 490 || delta > 650) {
		printf("Delta out of range - should be 500 (allow 490-650)\n");
		rv = 1;
	}
	t = pollqueue_finish_timeout(&pq, 1000);
	if (t != 0) {
		printf("Third finish timedout (1000)\n");
		rv = 1;
	}
	delta = time_ms() - now;
	printf("Delta to finish 3 = %" PRIu64 "ms\n", delta);
	if (delta < 990 || delta > 1100) {
		printf("Delta out of range - should be 1000 (allow 990-1100)\n");
		rv = 1;
	}

	if (pq != NULL) {
		printf("PQ not NULL after finish\n");
		return 1;
	}
	printf(rv ? "FAIL\n" : "OK\n");
	return rv;
}

//----------------------------------------------------------------------------

struct finish_in_thread_env_ss
{
	struct pollqueue * pq;
	int finish_rv;
	bool pq_null;
	sem_t sem;
};

static void
finish_in_thread_cb(void *v, short revents)
{
	struct finish_in_thread_env_ss * const te = v;
	(void)revents;

	// Should fail with -EDEADLK and leave our ref intact
	te->finish_rv = pollqueue_finish(&te->pq);
	te->pq_null = (te->pq == NULL);
	// Non-waiting unref is OK in thread
	pollqueue_unref(&te->pq);
	sem_post(&te->sem);
}

static int
test_finish_in_thread(void)
{
	struct finish_in_thread_env_ss env = {0};
	int rv = 0;

	printf("Finish in pollqueue thread\n");

	env.pq = pollqueue_new();
	if (env.pq == NULL) {
		printf("Pollqueue create failed\n");
		return 1;
	}
	sem_init(&env.sem, 0, 0);

	// Ownership of our ref passes to the callback
	if (pollqueue_callback_once(env.pq, finish_in_thread_cb, &env) != 0) {
		printf("Callback once failed\n");
		return 1;
	}

	while (sem_wait(&env.sem) == -1 && errno == EINTR)
		/* loop */;
	sem_destroy(&env.sem);

	if (env.finish_rv != -EDEADLK) {
		printf("Finish in thread returned %d, expected %d (-EDEADLK)\n", env.finish_rv, -EDEADLK);
		rv = 1;
	}
	if (env.pq_null) {
		printf("PQ NULL after failed finish\n");
		rv = 1;
	}

	printf(rv ? "FAIL\n" : "OK\n");
	return rv;
}

//----------------------------------------------------------------------------

int
main(void)
{
	int fail_count = 0;

	fail_count += test_create_finish();
	fail_count += test_finish_wait();
	fail_count += test_finish_timeout();
	fail_count += test_finish_in_thread();

	if (fail_count)
		printf("Tests failed: %d\n", fail_count);
	else
		printf("All tests OK\n");
	return fail_count;
}
