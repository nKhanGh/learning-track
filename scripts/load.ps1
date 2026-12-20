param([ValidateRange(1,100)][int]$Count=100)
$ErrorActionPreference="Stop"
foreach($n in 3..($Count+2)){
    $id='e0000000-0000-0000-0000-{0:D12}' -f $n
    foreach($i in 1..3){
        $lesson='10000000-0000-0000-0000-{0:D12}' -f $i
        Invoke-RestMethod -Method Put "http://127.0.0.1:8081/api/v1/enrollments/$id/lessons/$lesson/completion" | Out-Null
    }
}
Write-Output "Submitted $Count enrollments. Repeated PUTs are idempotent."
