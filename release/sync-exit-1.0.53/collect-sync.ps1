# Read-only capture. Compatible with Windows PowerShell 2.0; no network needed.
param([Parameter(Mandatory=$true)][string]$UserDir)
$ErrorActionPreference = 'Stop'
$base = Split-Path -Parent $MyInvocation.MyCommand.Path
$out = Join-Path $base ('capture-' + (Get-Date -Format yyyyMMdd-HHmmss) + '-' + $PID)
New-Item -ItemType Directory -Path $out | Out-Null
function Save-Section($name, [scriptblock]$action) {
    try { & $action | Out-String -Width 4096 | Out-File (Join-Path $out $name) -Encoding utf8 }
    catch { $_ | Out-String | Out-File (Join-Path $out ($name + '.error.txt')) -Encoding utf8 }
}
Save-Section 'environment.txt' {
    Get-Date -Format o
    'UserDir=' + $UserDir
    $PSVersionTable
    Get-WmiObject Win32_OperatingSystem | Format-List Caption,Version,OSArchitecture,LastBootUpTime,FreePhysicalMemory,FreeVirtualMemory,TotalVirtualMemorySize
    whoami.exe
}
Save-Section 'processes.txt' {
    Get-WmiObject Win32_Process -Filter "Name='zserial-sync.exe' OR Name='node.exe'" | Format-List Name,ProcessId,ParentProcessId,CreationDate,ThreadCount,HandleCount,WorkingSetSize,PrivatePageCount,ExecutablePath,CommandLine
    tasklist.exe /svc /fi 'IMAGENAME eq zserial-sync.exe'
}
Save-Section 'process-state.txt' {
    Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public static class SyncProcessProbe {
 [DllImport("kernel32.dll", SetLastError=true)] static extern IntPtr OpenProcess(uint a, bool i, uint p);
 [DllImport("kernel32.dll", SetLastError=true)] static extern uint WaitForSingleObject(IntPtr h, uint t);
 [DllImport("kernel32.dll", SetLastError=true)] static extern bool GetExitCodeProcess(IntPtr h, out uint c);
 [DllImport("kernel32.dll")] static extern bool CloseHandle(IntPtr h);
 public static string Read(uint pid) {
  IntPtr h=OpenProcess(0x101000,false,pid);
  if(h==IntPtr.Zero)return "pid="+pid+" OpenProcessError="+Marshal.GetLastWin32Error();
  try { uint c; uint w=WaitForSingleObject(h,0); bool ok=GetExitCodeProcess(h,out c);
   return "pid="+pid+" wait="+w+" exitCode="+c+" queryOK="+ok+" queryError="+(ok?0:Marshal.GetLastWin32Error());
  } finally { CloseHandle(h); }
 }
}
'@
    'wait=0: process signaled (terminated); 258: not signaled; 4294967295: wait failed. exitCode=259 alone is not proof of a healthy process.'
    1..3 | ForEach-Object {
        Get-Date -Format o
        Get-WmiObject Win32_Process -Filter "Name='zserial-sync.exe'" | ForEach-Object { [SyncProcessProbe]::Read([uint32]$_.ProcessId) }
        Start-Sleep -Seconds 1
    }
}
Save-Section 'drivers.txt' { Get-WmiObject Win32_SystemDriver | Sort-Object Name | Format-Table Name,DisplayName,State,StartMode,PathName -AutoSize }
Save-Section 'services.txt' { Get-WmiObject Win32_Service | Where-Object { $_.PathName -match 'node|swift|ncom|nport|serial' } | Format-List Name,State,ProcessId,StartName,PathName }
Save-Section 'serial-registry.txt' { reg.exe query 'HKLM\HARDWARE\DEVICEMAP\SERIALCOMM' }
Save-Section 'system-events.txt' { Get-EventLog -LogName System -After (Get-Date).AddHours(-2) -Newest 200 | Format-List TimeGenerated,Source,EventID,EntryType,Message }
Save-Section 'application-events.txt' { Get-EventLog -LogName Application -After (Get-Date).AddHours(-2) -Newest 100 | Format-List TimeGenerated,Source,EventID,EntryType,Message }
Save-Section 'package.txt' {
    $plugin = Join-Path $UserDir 'node_modules\node-zserial'
    Get-Content (Join-Path $plugin 'package.json')
    Get-Content (Join-Path $plugin 'bin\windows\manifest.json')
    foreach($arch in @('x86','x64')) {
        $exe = Join-Path $plugin ('bin\windows\' + $arch + '\zserial-sync.exe')
        Get-Item $exe | Format-List FullName,Length,LastWriteTime
        certutil.exe -hashfile $exe SHA256
    }
}
Save-Section 'copied-files.txt' {
    $diag = Join-Path $UserDir 'zserial-diagnostics'
    if(Test-Path $diag) {
        $dest=Join-Path $out 'zserial-diagnostics'
        New-Item -ItemType Directory -Path $dest | Out-Null
        Get-ChildItem $diag -Filter '*.jsonl' | Where-Object { $_.LastWriteTime -ge (Get-Date).AddDays(-2) } | ForEach-Object { Copy-Item $_.FullName $dest; $_.FullName }
    } else { 'MISSING DIAGNOSTICS: ' + $diag }
    Get-ChildItem $base -Filter 'sync-monitor-*.csv' | ForEach-Object { Copy-Item $_.FullName $out; $_.FullName }
    $flow=Join-Path $UserDir 'flows.json'
    if(Test-Path $flow){Copy-Item $flow $out; $flow}
}
Write-Host ('Capture saved: ' + $out)
Write-Host 'Also copy business logs and the operation record into this folder, then ZIP the folder.'
