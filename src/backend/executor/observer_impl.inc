/* Lab experiment only, included by execWaitSample.c. Never installed as a patch. */
#include "wire.h"
#include "miscadmin.h"
#include "storage/fd.h"

uint64 *obs_slot;
static uint64 job;
static uint64 started;
static int parked_fd = -1;
static uint64 *parked_word;
static char obs_path[128];

/* Borrow either a new page or a parked session, never a shared global file.
 * No ACK, bad generation, truncated payload or timeout -> retire both handles.
 * A new connection gets a new inode; a stale reader cannot see another job. */
static void
retire(ExecWaitSampler *s)
{
    if (s->fd>=0) {close(s->fd);ReleaseExternalFD();}
    if (s->slot && s->slot!=MAP_FAILED) munmap(s->slot,4096);
    if (s->mapfd>=0) {close(s->mapfd);ReleaseExternalFD();unlink(obs_path);}
    s->fd=s->mapfd=-1;
    s->slot=NULL;
}

/*
 * No allocation on the stop/error path. Row count and weight sum are both
 * bounded before a single sample becomes visible to EXPLAIN.
 */
static bool
receive_rows(ExecWaitSampler *s, const ObsReply *reply)
{
	uint32		left = reply->retained;

	if (reply->retained != Min(reply->delivered, s->capacity) ||
		!obs_frame_ok(reply->retained, reply->rows, reply->status))
		return false;
	if (!io_all(s->fd, s->samples, reply->rows * sizeof(ExecWaitSample), false))
		return false;
	if (reply->status == OBS_GROUPED)
	{
		for (uint32 i = 0; i < reply->rows; i++)
		{
			uint32		n = obs_weight(s->samples[i].context);

			if (n > left)
				return false;
			left -= n;
		}
		if (left != 0)
			return false;
	}
	s->rows = reply->rows;
	return true;
}

static void
obs_stop(ExecWaitSampler *s)
{
    int save=errno;
    s->stopped=true;
    s->failed=true;
    if (active_sampler==s && s->generation==job && obs_slot && s->slot==obs_slot)
    {
        uint64 stop;
        ObsReply reply;

        ExecContextProfileStopPublishing();
        __atomic_store_n(s->slot,UINT64_MAX,__ATOMIC_SEQ_CST);
        stop=obs_clock();
        active_sampler=NULL;
        s->elapsed_ms=(stop-started)/1000000.0;
        deadline=stop+OBS_BUDGET_NS;
        if(io_all(s->fd,&stop,sizeof(stop),true) &&
           io_all(s->fd,&reply,sizeof(reply),false) &&
           reply.serial==s->generation && receive_rows(s,&reply))
        {
            s->retained=reply.retained;
            s->delivered=reply.delivered;
            s->schedule_resets=reply.resets;
            s->failed=false;
            {
                parked_fd=s->fd;
                parked_word=s->slot;
                s->fd=-1;
                s->slot=NULL;
            }
        }
    }
    retire(s);
    errno=save;
}
static bool
obs_connect(int fd, const char *dir)
{
    struct sockaddr_un a={0};
    int err=0, one=1, flags=fcntl(fd,F_GETFL);
    socklen_t len=sizeof(err);
    a.sun_family=AF_UNIX;
    snprintf(a.sun_path,sizeof(a.sun_path),"%s/s",dir);
    if(fd<0 || fd>=FD_SETSIZE || flags<0 || fcntl(fd,F_SETFD,FD_CLOEXEC)<0 || fcntl(fd,F_SETFL,flags|O_NONBLOCK)<0 ||
       setsockopt(fd,SOL_SOCKET,SO_NOSIGPIPE,&one,sizeof(one))) return false;
    if(!connect(fd,(struct sockaddr *)&a,sizeof(a))) return true;
    if(errno!=EINPROGRESS || !wait_fd(fd,true)) return false;
    return getsockopt(fd,SOL_SOCKET,SO_ERROR,&err,&len)==0 && !err;
}

static void
obs_start(ExecWaitSampler *s,uint64 schedule,uint32 first)
{
    const char *dir=getenv("CF6753_PROBE");
    ObsSetup setup={0};
    uint64 ack;

    s->fd=s->mapfd=-1;
    if(!dir || strlen(dir)>70 || s->capacity!=8192 || job==PG_UINT64_MAX)
        elog(ERROR,"external WAITS reader is not configured");
    s->generation=++job;
    setup.pid=MyProcPid;
    setup.serial=job;
    setup.schedule=schedule;
    setup.reservoir=s->random;
    setup.first=first;
    setup.cap=OBS_GROUP_ABI | s->capacity;
    deadline=obs_clock()+OBS_BUDGET_NS;
    if (parked_fd>=0)
    {
        s->fd=parked_fd;
        s->slot=parked_word;
        parked_fd=-1;
        parked_word=NULL;
    }
    else
    {
        snprintf(obs_path,sizeof(obs_path),"%s/%d-%llu.dat",dir,MyProcPid,(unsigned long long)job);
        if (!AcquireExternalFD()) goto fail;
        s->mapfd=open(obs_path,O_CREAT|O_EXCL|O_RDWR,0600);
        if(s->mapfd<0) {ReleaseExternalFD();goto fail;}
        if(ftruncate(s->mapfd,4096)<0) goto fail;
        s->slot=mmap(NULL,4096,PROT_READ|PROT_WRITE,MAP_SHARED,s->mapfd,0);
        if(s->slot==MAP_FAILED) goto fail;
        __atomic_store_n(s->slot,UINT64_MAX,__ATOMIC_SEQ_CST);
        strlcpy(setup.path,obs_path,sizeof(setup.path));
        if (!AcquireExternalFD()) goto fail;
        s->fd=socket(AF_UNIX,SOCK_STREAM,0);
        if(s->fd<0) {ReleaseExternalFD();goto fail;}
        if(!obs_connect(s->fd,dir)) goto fail;
    }
    if(!io_all(s->fd,&setup,sizeof(setup),true) || !io_all(s->fd,&ack,sizeof(ack),false)
       || ack!=job) goto fail;
    if(s->mapfd>=0)
    {
        if(unlink(obs_path)!=0) goto fail;
        close(s->mapfd);ReleaseExternalFD();
        s->mapfd=-1;
    }
    active_sampler=s;
    started=obs_clock();
    ExecContextProfileStartPublishing(s->request, s->slot);
    if(!io_all(s->fd,&started,sizeof(started),true))
    {
        ExecContextProfileStopPublishing();
        active_sampler=NULL;
        __atomic_store_n(s->slot,UINT64_MAX,__ATOMIC_SEQ_CST);
        goto fail;
    }
    return;
fail:
    s->failed=s->stopped=true;
    retire(s);
    elog(ERROR,"observer handshake failed in external WAITS reader");
}
