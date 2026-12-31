/* Private, local Mac arm64 lab ABI. One file per fresh capture or per persistent session. */
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/time.h>
#include <sys/resource.h>
#include <fcntl.h>
#include <unistd.h>
#include <time.h>
#include <errno.h>
#include <stdint.h>
#include <string.h>
#include "common/pg_prng.h"
#include "codec.h"
_Static_assert(__atomic_always_lock_free(8,0), "need native atomic 64-bit loads/stores");
typedef struct ObsSetup {
	uint64 serial;
	uint64 schedule;
	pg_prng_state reservoir;
	uint32 cap;
	uint32 first;
	uint32 pid;
	char path[128];
} ObsSetup;
typedef struct ObsReply {
	uint64 serial, delivered, resets;
	uint32 retained;
	uint16 rows;
	uint16 status;
} ObsReply;
static inline uint64
obs_clock(void)
{
	struct timespec t;
	clock_gettime(CLOCK_MONOTONIC,&t);
	return (uint64) t.tv_sec*1000000000+t.tv_nsec;
}
/* One absolute deadline per exchange. No blocking send/recv on the target. */
#define OBS_BUDGET_NS UINT64CONST(750000000)
static uint64 deadline;
static bool
wait_fd(int fd, bool put)
{
	while (fd>=0 && fd<FD_SETSIZE)
	{
		uint64 now=obs_clock();
		struct timeval tv;
		fd_set f;
		int n;
		if (now>=deadline) break;
		tv.tv_sec=0;
		tv.tv_usec=(deadline-now+999)/1000;
		FD_ZERO(&f);
		FD_SET(fd,&f);
		n=select(fd+1,put ? NULL : &f,put ? &f : NULL,NULL,&tv);
		if(n<0 && errno==EINTR) continue;
		return n>0;
	}
	return false;
}
static bool
io_all(int fd,void *v,size_t n,bool put)
{
	char *p=v;
	while(n && obs_clock()<deadline)
	{
		ssize_t z=put ? send(fd,p,n,MSG_DONTWAIT) : recv(fd,p,n,MSG_DONTWAIT);
		if(z<0 && errno==EINTR) continue;
		if(z<0 && (errno==EAGAIN || errno==EWOULDBLOCK) && wait_fd(fd,put)) continue;
		if(z<=0) return false;
		p+=z;
		n-=z;
	}
	return n==0;
}
