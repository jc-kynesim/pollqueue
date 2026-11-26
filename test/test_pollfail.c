#include <stdio.h>
#include <unistd.h>
#include <sys/resource.h>

#include <pollqueue.h>

// Poll failure
// Force poll() to fail by dropping RLIMIT_NOFILE below the number of fds
// polled (gives EINVAL). Whilst failing no callbacks should occur but
// delete etc. must still work and the Q must recover once the error clears

struct pollfail_env_ss
{
	int count;
	short revents;
};

static void
pollfail_cb(void *v, short revents)
{
	struct pollfail_env_ss * const te = v;
	++te->count;
	te->revents = revents;
}

static int
test_pollfail(void)
{
	struct pollqueue * pq;
	struct polltask * pt1;
	struct polltask * pt2;
	struct pollfail_env_ss te1 = {0};
	struct pollfail_env_ss te2 = {0};
	struct rlimit rlim_old;
	struct rlimit rlim_zero;
	int rv = 0;

	printf("Poll failure (expect a \"Poll error\" log)\n");

	if (getrlimit(RLIMIT_NOFILE, &rlim_old) != 0) {
		printf("getrlimit failed\n");
		return 1;
	}
	rlim_zero = rlim_old;
	rlim_zero.rlim_cur = 0;

	pq = pollqueue_new();
	if (pq == NULL) {
		printf("Pollqueue create failed\n");
		return 1;
	}
	pt1 = polltask_new_timer(pq, pollfail_cb, &te1);
	pt2 = polltask_new_timer(pq, pollfail_cb, &te2);
	if (pt1 == NULL || pt2 == NULL) {
		printf("Polltask create failed\n");
		return 1;
	}

	if (setrlimit(RLIMIT_NOFILE, &rlim_zero) != 0) {
		printf("setrlimit failed\n");
		return 1;
	}

	// The add prods the poll thread out of its current (good) poll, all
	// subsequent polls will then fail
	pollqueue_add_task(pt1, 50);
	pollqueue_add_task(pt2, 50);
	usleep(300000);

	if (te1.count != 0 || te2.count != 0) {
		printf("Callbacks whilst poll failing (%d,%d)\n", te1.count, te2.count);
		rv = 1;
	}

	// These must not hang
	polltask_delete(&pt2);
	if (pt2 != NULL) {
		printf("PT not NULL after delete\n");
		rv = 1;
	}
	pollqueue_set_pre_post(pq, NULL, NULL, NULL);

	if (setrlimit(RLIMIT_NOFILE, &rlim_old) != 0) {
		printf("setrlimit restore failed\n");
		return 1;
	}
	usleep(300000);

	// Timer that expired during the failure should fire on recovery
	if (te1.count != 1 || te1.revents != 0) {
		printf("Bad callback after recovery: count=%d, revents=%d\n", te1.count, te1.revents);
		rv = 1;
	}
	if (te2.count != 0) {
		printf("Callback from deleted task\n");
		rv = 1;
	}

	polltask_delete(&pt1);
	pollqueue_finish(&pq);
	if (pq != NULL) {
		printf("PQ not NULL after finish\n");
		rv = 1;
	}

	printf(rv ? "FAIL\n" : "OK\n");
	return rv;
}

//----------------------------------------------------------------------------

int
main(void)
{
	return test_pollfail();
}
