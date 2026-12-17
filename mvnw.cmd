@REM Maven Wrapper launcher (Windows).
@REM Downloads the Maven distribution declared in .mvn\wrapper\maven-wrapper.properties
@REM into %MAVEN_USER_HOME% (default %USERPROFILE%\.m2)\wrapper\dists on first use, then runs it.
@echo off
setlocal EnableExtensions
set "MVNW_BASEDIR=%~dp0"
set "DIST_URL="
for /f "usebackq tokens=1,* delims==" %%A in ("%MVNW_BASEDIR%.mvn\wrapper\maven-wrapper.properties") do (
  if "%%A"=="distributionUrl" set "DIST_URL=%%B"
)
if not defined DIST_URL (
  echo mvnw: distributionUrl is not set 1>&2
  exit /b 1
)
set "MAVEN_HOME_DIR="
for /f "usebackq delims=" %%H in (`powershell -NoProfile -ExecutionPolicy Bypass -File "%MVNW_BASEDIR%.mvn\wrapper\mvnw-install.ps1" "%DIST_URL%"`) do set "MAVEN_HOME_DIR=%%H"
if not defined MAVEN_HOME_DIR exit /b 1
"%MAVEN_HOME_DIR%\bin\mvn.cmd" %*
exit /b %ERRORLEVEL%
