#include <stdbool.h>
#include <stdio.h>

#include <pollqueue.h>

static void
exit_cb(void *v)
{
	*(bool *)v = true;
}

static int
test_exit(void)
{
	struct pollqueue * pq;
	bool exit1 = false;
	bool exit2 = false;
	printf("On exit\n");

	pq = pollqueue_new();
	if (pq == NULL) {
		printf("Pollqueue create failed\n");
		return 1;
	}
	pollqueue_set_exit(pq, exit_cb, &exit1);
	pollqueue_set_exit(pq, exit_cb, &exit2);
	pollqueue_finish(&pq);
	if (pq != NULL) {
		printf("PQ not NULL after finish\n");
		return 1;
	}
	if (!(exit1 && exit2)) {
		printf("Failed to get both exit CBs (%d,%d)\n", exit1, exit2);
		return 1;
	}
	printf("OK\n");
	return 0;
}

//----------------------------------------------------------------------------

int
main(void)
{
	return test_exit();
}
