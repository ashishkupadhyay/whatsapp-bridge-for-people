@echo off
rem Builds the release bridge that People.Interop copies into the app:
rem   target\release\whatsapp_bridge.dll
rem It has the new core (the cargo feature "engine", plan-09 C1), which the app uses
rem only when "Use the new engine (preview)" is on in Settings.
rem The Rust version comes from rust-toolchain.toml in this folder. The MSVC
rem linker and libraries come from the newest Visual Studio (or Build Tools)
rem install that has the C++ x64 tools, found with vswhere (-prerelease so
rem Visual Studio Insiders/Preview installs are found too).
rem Extra arguments are passed to cargo, for example: build_rust.bat --locked
rem "build_rust.bat recorder" builds the bridge with the fixture recorder instead
rem (plan-09 A3), into target\recorder. Only Debug builds of People use that one.
rem "build_rust.bat first-connection" builds the program that tries the new core with
rem a real account (tools\engine\Start-FirstConnection.ps1), into target\engine.
setlocal
cd /d "%~dp0"

if defined VCToolsInstallDir goto build

set "VSWHERE=%ProgramFiles(x86)%\Microsoft Visual Studio\Installer\vswhere.exe"
if not exist "%VSWHERE%" (
  echo vswhere.exe not found. Install Visual Studio or the Build Tools with the C++ workload.
  exit /b 1
)
set "VCVARS="
for /f "usebackq delims=" %%i in (`"%VSWHERE%" -latest -prerelease -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -find VC\Auxiliary\Build\vcvars64.bat`) do set "VCVARS=%%i"
if not defined VCVARS (
  rem -latest skips installs that Visual Studio Installer marks incomplete (for
  rem example one waiting for a restart). Fall back to any install with the tools.
  for /f "usebackq delims=" %%i in (`"%VSWHERE%" -all -prerelease -products * -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64 -find VC\Auxiliary\Build\vcvars64.bat`) do set "VCVARS=%%i"
  if defined VCVARS echo Warning: Visual Studio Installer reports this install as incomplete. Using it anyway.
)
if not defined VCVARS (
  echo vcvars64.bat not found. Install the "Desktop development with C++" workload.
  exit /b 1
)
rem vcvars64.bat calls vswhere.exe by name, so put the Installer folder on PATH.
set "PATH=%PATH%;%ProgramFiles(x86)%\Microsoft Visual Studio\Installer"
call "%VCVARS%" >nul || exit /b 1

:build
if /i "%~1"=="recorder" goto recorder
if /i "%~1"=="first-connection" goto first_connection
cargo build --release --features engine %*
exit /b %errorlevel%

:recorder
cargo build --profile recorder --features fixture-recorder
exit /b %errorlevel%

:first_connection
cargo test --lib --no-run --offline --profile recorder --features engine --target-dir target\engine
exit /b %errorlevel%
