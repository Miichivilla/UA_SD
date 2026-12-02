$env:KAFKA    = "yamanote.proxy.rlwy.net:41506"
$env:CENTRAL  = "iriguchi.proxy.rlwy.net:38867"
$env:REGISTRY = "https://autorack.proxy.rlwy.net:45746"
$env:API      = "https://apicentral-production-c14b1085.up.railway.app"
$env:RKEY     = "rkdajcpzJjnapo7LNU8Ly-eFAc78Z-znOtO5R4wSh20"
$env:MYIP     = (Get-NetIPConfiguration | Where-Object { $_.IPv4DefaultGateway } | Select-Object -First 1).IPv4Address.IPAddress