<#
.SYNOPSIS
  Before a build is handed over: do the tracked and changed files of People and native hold anything
  of the user's? Compares every phone number, WhatsApp ID, message ID and contact or group name in
  them with a temporary copy of the app's store, and prints counts and paths only (SEC-REL-04).

.DESCRIPTION
  25 Dec 2026: a real phone number and four real contact names had been in People's public history
  since 3 Dec, copied from a screenshot into a code comment, and a check by eye missed them. This
  script holds no values of its own: it reads them from the store, on this PC, and never prints them.

  - People must be closed: the store is copied, never opened in place.
  - The copy, and the file lists, go in a new temporary folder that is deleted at the end.
  - Matches are listed as "v<n> <kind> (<shape>)" with the repository, the file and whether it is
    tracked now or changed. Public values match too (the Meta AI and WhatsApp numbers in
    KnownAccounts.cs and the upstream library, common words that are also someone's name): look at
    each path; only a value that came from the user's chats, contacts or screenshots must go.
  - With -History, also every commit and commit message of both repositories.

.EXAMPLE
  powershell -ExecutionPolicy Bypass -File native\whatsapp-bridge\tools\privacy-check.ps1
#>
param([switch]$History)
$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '..\..\..')).Path
$git = (Get-Command git -ErrorAction SilentlyContinue).Source
if (-not $git) { $git = Get-ChildItem "$env:LOCALAPPDATA\GitHubDesktop" -Recurse -Filter git.exe -ErrorAction SilentlyContinue | Where-Object { $_.FullName -match '\\cmd\\git\.exe$' } | Select-Object -Last 1 -ExpandProperty FullName }
if (-not $git) { throw 'git was not found (on PATH or in GitHub Desktop).' }
if (Get-Process -ErrorAction SilentlyContinue | Where-Object { $_.ProcessName -eq 'People' }) { throw 'People is running: close it from the tray first, so that the store can be copied.' }

$package = Get-ChildItem "$env:LOCALAPPDATA\Packages" -Directory -Filter '*People_*' | Select-Object -First 1
$engine = Join-Path $package.FullName 'LocalState\engine'
if (-not (Test-Path "$engine\whatsapp_data.db")) { throw "No store in $engine." }

$work = Join-Path ([IO.Path]::GetTempPath()) ("people-privacy-" + [guid]::NewGuid().ToString('N'))
$store = Join-Path $work 'store'; $lists = Join-Path $work 'lists'
New-Item -ItemType Directory -Force $store, $lists | Out-Null
try {
    Copy-Item "$engine\whatsapp_data.db" $store
    Copy-Item "$engine\keys\db.key.dpapi" $store
    foreach ($repo in 'People', 'native') {
        $path = Join-Path $root $repo
        Set-Content "$lists\$repo-root.txt" $path -Encoding ascii
        # Tracked files and new ones that aren't ignored: what the next commit can hold.
        & $git -C $path -c core.quotepath=off ls-files -c -o --exclude-standard | Set-Content "$lists\$repo-files.txt" -Encoding utf8
        if ($History) {
            & $git -C $path -c core.quotepath=off log --all --no-color --format='@@C %h %ad' --date=short -p -U0 | Set-Content "$lists\$repo-history.txt" -Encoding utf8
            & $git -C $path log --all --no-color --format='@@C %h %ad%n%B' --date=short | Set-Content "$lists\$repo-messages.txt" -Encoding utf8
        }
    }
    $env:PEOPLE_INSPECT_FOLDER = $store; $env:PEOPLE_PII_DIR = $lists
    $env:RUSTUP_AUTO_INSTALL = '0'; $env:CARGO_NET_OFFLINE = 'true'; $env:RUST_TEST_NOCAPTURE = '1'
    $bridge = Join-Path $root 'native\whatsapp-bridge'
    $vswhere = "${env:ProgramFiles(x86)}\Microsoft Visual Studio\Installer\vswhere.exe"
    $env:PATH = "$env:PATH;${env:ProgramFiles(x86)}\Microsoft Visual Studio\Installer"
    $vcvars = & $vswhere -latest -prerelease -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -find 'VC\Auxiliary\Build\vcvars64.bat'
    $output = cmd /c "`"$vcvars`" >nul && cd /d `"$bridge`" && cargo test --lib --features engine personal_values -- --ignored 2>&1"
    $output | Where-Object { $_ -match '^(store:|distinct values|  \w)' } | ForEach-Object { $_ }
    if (Test-Path "$lists\matches.txt") {
        # A name found in more than 20 places is a common word; its places aren't listed.
        $skip = $false
        foreach ($line in Get-Content "$lists\matches.txt") {
            if ($line -match '^v\d+ name \(.*in (\d+) places\)') {
                $skip = [int]$Matches[1] -gt 20
                if ($skip) { "${line}: a common word, places not listed"; continue }
            } elseif ($line -match '^v') { $skip = $false }
            if (-not $skip) { $line }
        }
    } else { $output | Select-Object -Last 20; throw 'The comparison did not run.' }
}
finally {
    Remove-Item -Recurse -Force $work -ErrorAction SilentlyContinue
}
