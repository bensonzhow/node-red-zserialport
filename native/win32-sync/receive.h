/* One receive step, on the same thread that owns/configures/closes serial.
   Requires MAXDWORD/0/0 read timeouts. Never wait for future serial bytes.
   ClearCommError is still a driver call; this cannot repair a hung driver. */
static DWORD pollSerial(unsigned char *data,DWORD capacity,DWORD *received,const char **phase) {
    *received=0;
    if(!alive || InterlockedCompareExchange(&closingRequested,0,0))return 0;
    DWORD errors=0;
    COMSTAT status;
    memset(&status,0,sizeof(status));
    *phase="ClearCommError";mark(*phase);
    if(!ClearCommError(serial,&errors,&status))return GetLastError();
    mark("after-ClearCommError");
    /* Close/EOF may arrive while the driver answers the queue query. */
    if(!alive || InterlockedCompareExchange(&closingRequested,0,0) || !status.cbInQue)return 0;
    DWORD available=status.cbInQue<capacity?status.cbInQue:capacity;
    *phase="ReadFile";mark(*phase);
    if(!ReadFile(serial,data,available,received,NULL))return GetLastError();
    mark("after-ReadFile");
    return 0;
}
