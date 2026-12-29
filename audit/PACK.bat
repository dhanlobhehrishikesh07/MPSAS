@echo off
rem Makes a zip of the latest repository, with history, for an AI chat that cannot clone.
setlocal
set "URL=https://github.com/dhanlobhehrishikesh07/MPSAS.git"
set "NAME=MPSAS"
set "W=%TEMP%\pack_%RANDOM%%RANDOM%"
git clone -q -c core.autocrlf=false %URL% "%W%\%NAME%" || goto fail
for /f %%i in ('git -C "%W%\%NAME%" log -1 --format^=%%h') do set C=%%i
tar -a -c -f "%USERPROFILE%\Downloads\%NAME%_pack_%C%.zip" -C "%W%" "%NAME%" || goto fail
echo SUCCESS - %NAME%_pack_%C%.zip is in Downloads
goto end
:fail
echo FAILED
:end
pause
