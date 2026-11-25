/* Bounded, best-effort diagnostics. Serial/input/watchdog threads never write
   to a pipe or wait for the logger lock. Dropped records are explicit. */
static CRITICAL_SECTION logLock;
static char logQueue[128][512];
static unsigned logHead,logCount;
static volatile LONG logDropped;
static void bridgeLog(int fd,const char *text) {
    (void)fd;
    if(!TryEnterCriticalSection(&logLock)){InterlockedIncrement(&logDropped);return;}
    if(logCount==128)InterlockedIncrement(&logDropped);
    else {
        char *dst=logQueue[(logHead+logCount)%128];
        size_t n=strlen(text);if(n>510)n=510;
        memcpy(dst,text,n);dst[n]=0;logCount++;
    }
    LeaveCriticalSection(&logLock);
}
static DWORD WINAPI diagnosticWriter(LPVOID ignored) {
    (void)ignored;DWORD last=0;
    for(;;){
        char line[512];BOOL have=FALSE;
        EnterCriticalSection(&logLock);
        if(logCount){strcpy(line,logQueue[logHead]);logHead=(logHead+1)%128;logCount--;have=TRUE;}
        LeaveCriticalSection(&logLock);
        if(have){fputs(line,stderr);continue;}
        DWORD now=GetTickCount();
        if(tracing && now-last>=500){
            last=now;
            snprintf(line,sizeof(line),"tick=%lu event=heartbeat stage=%s stageMs=%lu closing=%ld alive=%ld dropped=%ld\n",
                (unsigned long)now,(const char *)InterlockedCompareExchangePointer(&stage,NULL,NULL),
                (unsigned long)(now-(DWORD)InterlockedCompareExchange(&stageTick,0,0)),
                (long)closingRequested,(long)alive,(long)logDropped);
            fputs(line,stderr);
        }
        if(WaitForSingleObject(stopLog,25)==WAIT_OBJECT_0)return 0;
    }
}
