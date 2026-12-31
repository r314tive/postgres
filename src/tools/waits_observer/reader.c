/* Standalone, cooperative observer. No signal to the database process. */
#include "postgres_fe.h"
#include "wire.h"
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
typedef ObsPair Pair;
static struct RawFrame {
	ObsReply header;
	Pair body[OBS_MAX_RETAINED];
} raw_frame;
static struct CompactFrame {
	ObsReply header;
	Pair body[OBS_MAX_ROWS];
} compact_frame;
_Static_assert(offsetof(struct RawFrame, body) == sizeof(ObsReply), "wire layout");
_Static_assert(offsetof(struct CompactFrame, body) == sizeof(ObsReply), "wire layout");
static uint64 used_us(void)
{
	struct rusage u;
	getrusage(RUSAGE_SELF,&u);
	return (uint64)(u.ru_utime.tv_sec+u.ru_stime.tv_sec)*1000000+u.ru_utime.tv_usec+u.ru_stime.tv_usec;
}
/* A connection owns one mapping. New pages are never aliased to an old reader.
 * One query runs at a time. Idle persistent clients do not prevent accept. */
typedef struct Peer {
	int fd;
	const uint64 *word;
	uint64 serial, session;
	uint32 pid;
} Peer;

static bool
capture(Peer *p,uint64 before)
{
	ObsSetup set;
	ObsReply ans={0};
	Pair *samples=raw_frame.body;
	uint32 grouped=0;
	void *frame;
	uint64 next,start,stop,first=0,last=0,maxgap=0,late=0;
	pg_prng_state schedule;
	int c=p->fd;
	bool hit=p->word!=NULL;
	const uint64 *word;

	deadline=obs_clock()+OBS_BUDGET_NS;
	if(!io_all(c,&set,sizeof(set),false) || set.cap!=(OBS_GROUP_ABI|OBS_MAX_RETAINED) || set.serial<=p->serial)
		return false;
	set.cap=OBS_MAX_RETAINED;
	if(!hit)
	{
		int fd=open(set.path,O_RDONLY);
		if(fd<0) return false;
		word=mmap(NULL,4096,PROT_READ,MAP_SHARED,fd,0);
		close(fd);
		if(word==MAP_FAILED) return false;
		p->word=word;
		p->pid=set.pid;
	}
	else if(p->pid!=set.pid || set.path[0]) return false;
	p->serial=set.serial;
	word=p->word;
	if(__atomic_load_n(word,__ATOMIC_SEQ_CST)!=UINT64_MAX) return false;
	ans.serial=set.serial;
	pg_prng_seed(&schedule,set.schedule);
	if(!io_all(c,&set.serial,sizeof(set.serial),true) ||
	   !io_all(c,&start,sizeof(start),false)) return false;
	next=start+set.first*1000;
	for(;;)
	{
		uint64 now=obs_clock(),delta,id,packed;
		if(now<next)
		{
			fd_set rfds;
			int rc;
			struct timeval tv={0,(int)((next-now+999)/1000)};
			FD_ZERO(&rfds);
			FD_SET(c,&rfds);
			rc=select(c+1,&rfds,NULL,NULL,&tv);
			if(rc>0) break;
			if(rc<0 && errno!=EINTR) return false;
			continue;
		}
		packed=__atomic_load_n(word,__ATOMIC_SEQ_CST);
		if(packed==UINT64_MAX) break;
		if(!first) first=now;
		if(last && now-last>maxgap) maxgap=now-last;
		if(now-next>late) late=now-next;
		last=now;
		if (ans.delivered==UINT64_MAX) return false;
		ans.delivered++;
		if(ans.retained<set.cap)
			id=ans.retained++;
		else if(!pg_prng_uint64_range_bounded(&set.reservoir,0,ans.delivered-1,64,&id))
		{ ans.status=OBS_FAILED;break; }
		if(id<set.cap) samples[id]=(Pair){(uint32)packed,(uint32)(packed>>32)};
		if(!pg_prng_uint64_range_bounded(&schedule,500,1500,64,&delta))
		{ ans.status=OBS_FAILED;break; }
		next+=1000*delta;
		now=obs_clock();
		if(next<=now){ans.resets++;next=now+1000*delta;}
	}
	deadline=obs_clock()+OBS_BUDGET_NS;
	if(!io_all(c,&stop,sizeof(stop),false)) return false;
	if(__atomic_load_n(word,__ATOMIC_SEQ_CST)!=UINT64_MAX) return false;
	/* No further access to this page until next SETUP. */
	/* Post-stop projection only. Never change the stream or random draws. */
	if(ans.status==OBS_RAW)
		grouped=obs_group(samples,ans.retained,compact_frame.body);
	ans.rows=grouped ? grouped : ans.retained;
	if(grouped)
	{
		ans.status=OBS_GROUPED;
		compact_frame.header=ans;
		frame=&compact_frame;
	}
	else
	{
		raw_frame.header=ans;
		frame=&raw_frame;
	}
	if(!io_all(c,frame,sizeof(ans)+ans.rows*sizeof(Pair),true)) return false;
	printf("%u %llu %llu %u %llu %llu %llu %llu %llu %llu %llu %llu %llu %d %u %u\n",
		   set.pid,(unsigned long long)ans.serial,(unsigned long long)ans.delivered,ans.retained,
		   (unsigned long long)ans.resets,(unsigned long long)start,(unsigned long long)stop,
		   (unsigned long long)first,(unsigned long long)last,(unsigned long long)maxgap,
		   (unsigned long long)late,(unsigned long long)(used_us()-before),
		   (unsigned long long)p->session,hit,(unsigned)ans.rows,(unsigned)ans.status);
	fflush(stdout);
	return true;
}

#define MAXCLIENT 16
int main(int argc,char **argv)
{
	struct sockaddr_un a={0};
	int s;
	Peer peers[MAXCLIENT];
	uint64 seq=0;
	if(argc!=2) return 1;
	signal(SIGPIPE,SIG_IGN);
	a.sun_family=AF_UNIX;
	snprintf(a.sun_path,sizeof(a.sun_path),"%s/s",argv[1]);
	s=socket(AF_UNIX,SOCK_STREAM,0);
	if(s<0 || s>=FD_SETSIZE || bind(s,(struct sockaddr *)&a,sizeof(a))!=0 || listen(s,8)<0) return 2;
	for(int i=0;i<MAXCLIENT;i++) peers[i].fd=-1;
	for(;;)
	{
		uint64 before=used_us();
		fd_set f;
		int n,top=s,idx=-1;
		FD_ZERO(&f);
		FD_SET(s,&f);
		for(int i=0;i<MAXCLIENT;i++) if(peers[i].fd>=0)
		{
			FD_SET(peers[i].fd,&f);
			if(peers[i].fd>top) top=peers[i].fd;
		}
		n=select(top+1,&f,NULL,NULL,NULL);
		if(n<0){if(errno==EINTR) continue;return 3;}
		for(int i=0;i<MAXCLIENT;i++) if(peers[i].fd>=0 && FD_ISSET(peers[i].fd,&f))
		{idx=i;break;}
		if(idx<0 && FD_ISSET(s,&f))
		{
			int c=accept(s,NULL,NULL);
			if(c<0) continue;
			for(int i=0;i<MAXCLIENT;i++) if(peers[i].fd<0){idx=i;break;}
			if(idx<0 || c>=FD_SETSIZE){close(c);continue;}
			peers[idx]=(Peer){.fd=c,.session=++seq};
		}
		if(idx>=0 && !capture(&peers[idx],before))
		{
			Peer *p=&peers[idx];
			if(p->word) munmap((void *)p->word,4096);
			close(p->fd);
			p->fd=-1;
		}
	}
}
