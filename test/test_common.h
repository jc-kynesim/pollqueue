#ifndef TEST_COMMON_H_
#define TEST_COMMON_H_

#include <stdint.h>
#include <time.h>

// Current CLOCK_MONOTONIC time in ms
static inline uint64_t time_ms(void)
{
    struct timespec now;

    if (clock_gettime(CLOCK_MONOTONIC, &now))
        return 0;
    return (now.tv_nsec / 1000000) + (uint64_t)now.tv_sec * 1000;
}

#endif /* TEST_COMMON_H_ */
