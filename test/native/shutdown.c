#include <assert.h>
#include <string.h>
#include <stdlib.h>
typedef unsigned DWORD;
typedef int HANDLE;
typedef int LONG;
#define INVALID_HANDLE_VALUE -1
#define WAIT_OBJECT_0 0
#define ERROR_TIMEOUT 1460
static HANDLE serial=20,readerThread=1,watchThread=2,logThread=3,stopWatch=4,stopLog=5,parent=6,ioThread=7,cancelThread;
static LONG closingRequested;
static DWORD finalCode;
static unsigned closeId=8,count,head;
#define QUEUE_MAXIMUM 256
static char *queue[QUEUE_MAXIMUM];
static int closeFail,waitFail,readerStopped,freed,replyOk,closedSerial,readerCanceled;
static int serialCloseOrder,ackOrder,order;
static void mark(const char *s){(void)s;}
static LONG InterlockedExchange(LONG *p,LONG v){LONG old=*p;*p=v;return old;}
static int closeSerial(void){assert(closingRequested);closedSerial++;serialCloseOrder=++order;return !closeFail;}
static DWORD GetLastError(void){return 1450;}
static int WaitForSingleObject(HANDLE h,DWORD ms){(void)ms;if(h==readerThread){readerStopped=waitFail!=1;return readerStopped?0:258;}return h==waitFail?258:0;}
static int CancelSynchronousIo(HANDLE h){assert(h==readerThread);readerCanceled++;return 1;}
static int SetEvent(HANDLE h){(void)h;return 1;}
static int CloseHandle(HANDLE h){(void)h;return 1;}
static void reply(unsigned id,int ok,const char *phase,DWORD code,unsigned bytes){assert(id==8);assert(!strcmp(phase,"shutdown"));(void)code;(void)bytes;replyOk=ok;ackOrder=++order;}
static void trackedFree(void *p){assert(readerStopped);freed++;free(p);}
#define free trackedFree
#include "../../native/win32-sync/shutdown.h"
#undef free
static void reset(void){serial=20;closingRequested=finalCode=closeFail=waitFail=readerStopped=freed=closedSerial=readerCanceled=order=0;replyOk=-1;head=0;count=1;queue[0]=malloc(10);}
int main(void){
 reset();assert(finishShutdown()==0);assert(serial==INVALID_HANDLE_VALUE&&closedSerial==1&&freed==1&&replyOk==1&&ackOrder>serialCloseOrder);
 reset();closeFail=1;assert(finishShutdown()==1);assert(finalCode==1450&&replyOk==0&&closedSerial==1);
 reset();waitFail=1;assert(finishShutdown()==1);assert(!freed&&readerCanceled==1&&replyOk==0);free(queue[0]);
 reset();waitFail=3;assert(finishShutdown()==1);assert(replyOk==0&&finalCode==ERROR_TIMEOUT);
 reset();waitFail=2;assert(finishShutdown()==1);assert(finalCode==ERROR_TIMEOUT); /* even after ACK, process exit is failure */
 return 0;
}
