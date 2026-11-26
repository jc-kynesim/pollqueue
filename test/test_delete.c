#include <inttypes.h>
#include <semaphore.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <unistd.h>

#include <pollqueue.h>

#include "test_common.h"

// Delete a task that has requeued itself from within its own callback.
// The task must be removed from the Q before it is freed

struct delete_env_ss
{
	bool del_in_cb;
	int count;
	struct polltask * pt;
	sem_t sem;
};

static void
delete_cb(void *v, short revents)
{
	struct delete_env_ss * const te = v;
	(void)revents;

	++te->count;
	pollqueue_add_task(te->pt, 1000);

	if (te->del_in_cb) {
		polltask_delete(&te->pt);
		sem_post(&te->sem);
	}
	else {
		// Let the main thread delete us whilst we are still in the callback
		sem_post(&te->sem);
		usleep(100000);
	}
}

static int
requeue_delete_run(const bool del_in_cb)
{
	struct pollqueue * pq;
	struct delete_env_ss te = {.del_in_cb = del_in_cb};
	uint64_t now;
	uint64_t delta;
	int rv = 0;

	printf("Requeue then delete %s\n", del_in_cb ? "in callback" : "from other thread");

	sem_init(&te.sem, 0, 0);

	pq = pollqueue_new();
	if (pq == NULL) {
		printf("Pollqueue create failed\n");
		return 1;
	}
	te.pt = polltask_new_timer(pq, delete_cb, &te);
	if (te.pt == NULL) {
		printf("Polltask create failed\n");
		return 1;
	}
	now = time_ms();
	pollqueue_add_task(te.pt, 10);

	sem_wait(&te.sem);
	if (!del_in_cb)
		polltask_delete(&te.pt);
	if (te.pt != NULL) {
		printf("PT not NULL after delete\n");
		rv = 1;
	}

	// Finish forces further Q scans which will trip over the task if it
	// was left in the Q
	pollqueue_finish(&pq);
	if (pq != NULL) {
		printf("PQ not NULL after finish\n");
		rv = 1;
	}

	delta = time_ms() - now;
	printf("Delta to finish = %" PRIu64 "ms\n", delta);
	if (delta > 500) {
		printf("Finish waited for the deleted task's timeout\n");
		rv = 1;
	}
	if (te.count != 1) {
		printf("Callback count %d, expected 1\n", te.count);
		rv = 1;
	}

	sem_destroy(&te.sem);
	return rv;
}

static int
test_requeue_delete(void)
{
	int rv;
	printf("Delete after requeue in callback\n");

	rv = requeue_delete_run(true);
	rv |= requeue_delete_run(false);

	printf(rv ? "FAIL\n" : "OK\n");
	return rv;
}

//----------------------------------------------------------------------------

int
main(void)
{
	return test_requeue_delete();
}
