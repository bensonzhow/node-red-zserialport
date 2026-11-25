#include <assert.h>
#include <stdint.h>
#include <string.h>
typedef uint32_t DWORD;
typedef int LONG;
typedef struct { DWORD cbInQue; } COMSTAT;
static LONG alive=1,closingRequested;
static int serial=1, queries,reads,closeDuringQuery,failQuery,failRead;
static DWORD queued,requested,returned;
static LONG InterlockedCompareExchange(LONG *p,LONG value,LONG expected){LONG old=*p;if(old==expected)*p=value;return old;}
static void mark(const char *s){(void)s;}
static DWORD GetLastError(void){return 1450;}
static int ClearCommError(int handle,DWORD *errors,COMSTAT *s){assert(handle==1);queries++;*errors=0;s->cbInQue=queued;if(closeDuringQuery)closingRequested=1;return !failQuery;}
static int ReadFile(int handle,unsigned char *data,DWORD size,DWORD *n,void *overlap){assert(handle==1);assert(!overlap);(void)data;reads++;requested=size;*n=returned;return !failRead;}
#include "../../native/win32-sync/receive.h"
static void reset(void){alive=1;closingRequested=queries=reads=closeDuringQuery=failQuery=failRead=0;queued=requested=returned=0;}
int main(void){
 unsigned char data[4096];DWORD n;const char *phase;
 reset();assert(!pollSerial(data,sizeof(data),&n,&phase));assert(queries==1&&reads==0&&n==0);
 reset();closingRequested=1;assert(!pollSerial(data,sizeof(data),&n,&phase));assert(!queries&&!reads);
 reset();alive=0;assert(!pollSerial(data,sizeof(data),&n,&phase));assert(!queries&&!reads);
 reset();queued=22;returned=22;assert(!pollSerial(data,sizeof(data),&n,&phase));assert(reads==1&&requested==22&&n==22);
 reset();queued=8000;returned=4096;assert(!pollSerial(data,sizeof(data),&n,&phase));assert(requested==4096&&n==4096);
 reset();queued=22;closeDuringQuery=1;assert(!pollSerial(data,sizeof(data),&n,&phase));assert(!reads);
 reset();failQuery=1;assert(pollSerial(data,sizeof(data),&n,&phase)==1450);assert(!strcmp(phase,"ClearCommError")&&!reads);
 reset();queued=22;failRead=1;assert(pollSerial(data,sizeof(data),&n,&phase)==1450);assert(!strcmp(phase,"ReadFile"));
 reset();queued=22;assert(!pollSerial(data,sizeof(data),&n,&phase));assert(n==0); /* queue shrank: no waiting for missing bytes */
 return 0;
}
