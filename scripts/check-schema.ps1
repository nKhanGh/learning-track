param([string]$Registry="http://127.0.0.1:18081")
$ErrorActionPreference="Stop"
$subject='learning.progress.v1-value'
$schema=(Invoke-RestMethod "$Registry/subjects/$subject/versions/1").schema
function Test-ReaderSchema($Candidate, [bool]$Expected) {
    $body=@{schema=($Candidate | ConvertTo-Json -Depth 30 -Compress);schemaType="AVRO"} | ConvertTo-Json -Compress
    $response=Invoke-RestMethod -Method Post -Uri "$Registry/compatibility/subjects/$subject/versions/latest?verbose=true" -ContentType 'application/vnd.schemaregistry.v1+json' -Body $body
    if ($response.is_compatible -ne $Expected) {throw "Unexpected compatibility result $($response.messages)"}
    Write-Output "PASS is_compatible=$($response.is_compatible) $($response.messages)"
}
$compatible=$schema | ConvertFrom-Json
$compatible.fields+=@{name='clientSource';type=@('null','string');default=$null}
Test-ReaderSchema $compatible $true
$incompatible=$schema | ConvertFrom-Json
($incompatible.fields | Where-Object name -eq completedCount).type='string'
Test-ReaderSchema $incompatible $false
