Get-ChildItem 'C:\Users\shiha\Downloads' -File -ErrorAction SilentlyContinue |
    Sort-Object Length -Descending |
    Select-Object -First 30 Name, @{N='SizeMB';E={[math]::Round($_.Length/1MB,1)}}, LastWriteTime |
    Format-Table -AutoSize
