& {
    $ErrorActionPreference = 'Stop'
    $ProgressPreference = 'SilentlyContinue'
    $dir = Join-Path $env:LOCALAPPDATA 'Programs\wpilogdb'
    $exe = Join-Path $dir 'wpilogdb.exe'
    New-Item -ItemType Directory -Force $dir | Out-Null
    Invoke-WebRequest 'https://github.com/tervay/wpilogdb/releases/latest/download/wpilogdb-windows-x86_64.exe' -OutFile $exe -UseBasicParsing
    Write-Host "installed wpilogdb to $exe"
    $path = [Environment]::GetEnvironmentVariable('Path', 'User')
    if (($path -split ';') -notcontains $dir) {
        [Environment]::SetEnvironmentVariable('Path', "$path;$dir".TrimStart(';'), 'User')
        $env:Path += ";$dir"
        Write-Host "added $dir to your PATH; open a new terminal to use it"
    }
}
