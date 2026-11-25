/* Called only by the serial owner after its operation loop stops. */
static int finishShutdown(void) {
    /* Only the serial owner closes its handle, after its last operation returns. */
    InterlockedExchange(&closingRequested,1);
    if(serial!=INVALID_HANDLE_VALUE){if(!closeSerial())finalCode=GetLastError();else serial=INVALID_HANDLE_VALUE;}
    mark("join-reader");
    if(WaitForSingleObject(readerThread,1000)!=WAIT_OBJECT_0){
        /* Parent EOF normally releases stdin. Do not cancel a serial operation here. */
        CancelSynchronousIo(readerThread);
        if(WaitForSingleObject(readerThread,500)!=WAIT_OBJECT_0)finalCode=ERROR_TIMEOUT;
    }
    mark("free-command-queue");
    /* Reader must be gone before freeing its queue. */
    if(WaitForSingleObject(readerThread,0)==WAIT_OBJECT_0){
        while(count){free(queue[head]);head=(head+1)%QUEUE_MAXIMUM;count--;}
    }
    mark("join-diagnostics");
    SetEvent(stopLog);
    DWORD logDone=WaitForSingleObject(logThread,500);
    if(logDone!=WAIT_OBJECT_0)finalCode=ERROR_TIMEOUT;
    /* Keep the watchdog active through stdout delivery; process exit is the
       final confirmation, not this acknowledgement alone. */
    if(closeId)reply(closeId,!finalCode,"shutdown",finalCode,0);
    SetEvent(stopWatch);
    DWORD watchDone=WaitForSingleObject(watchThread,500);
    DWORD cancelDone=cancelThread?WaitForSingleObject(cancelThread,500):WAIT_OBJECT_0;
    if(watchDone!=WAIT_OBJECT_0 || cancelDone!=WAIT_OBJECT_0)finalCode=ERROR_TIMEOUT;
    CloseHandle(readerThread);CloseHandle(watchThread);CloseHandle(logThread);
    if(cancelThread)CloseHandle(cancelThread);
    /* Never invalidate events/borrowed handles while another thread uses them.
       On failed joins, process teardown retains responsibility for these handles. */
    if(watchDone==WAIT_OBJECT_0){CloseHandle(stopWatch);CloseHandle(parent);}
    if(logDone==WAIT_OBJECT_0)CloseHandle(stopLog);
    if(watchDone==WAIT_OBJECT_0 && cancelDone==WAIT_OBJECT_0)CloseHandle(ioThread);
    return finalCode?1:0;
}
