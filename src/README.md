# Start kafka server

```bash
cd C:\kafka
(Get-Content .\config\server.properties) -replace 'log.dirs=.*', 'log.dirs=C:/kafka/kafka-logs' | Set-Content .\config\server.properties
$UUID = .\bin\windows\kafka-storage.bat random-uuid
.\bin\windows\kafka-storage.bat format --standalone -t $UUID -c .\config\server.properties
