param(
    [ValidateSet("Mvp","Full")][string]$Mode="Full",
    [ValidateRange(1,999999)][int]$Enrollment=1,
    [int]$TimeoutSeconds=60
)
$ErrorActionPreference="Stop"
$id="e0000000-0000-0000-0000-{0:D12}" -f $Enrollment
$resource="api/v1/enrollments/$id"
$seen=@{}
foreach($n in 1,1,3,2){
    $lesson="10000000-0000-0000-0000-{0:D12}" -f $n
    $response=Invoke-WebRequest -UseBasicParsing -Method Put -Uri "http://127.0.0.1:8081/$resource/lessons/$lesson/completion"
    $event=$response.Content | ConvertFrom-Json
    if ($seen.ContainsKey($n) -and ($response.StatusCode -ne 200 -or $seen[$n] -ne $event.eventId)) {
        throw "Duplicate PUT created a new completion"
    }
    $seen[$n]=$event.eventId
    Write-Output "L$n HTTP $($response.StatusCode) v$($event.version) eventId=$($event.eventId)"
}
if (@($seen.Values | Sort-Object -Unique).Count -ne 3) {throw "Expected 3 distinct events"}
$deadline=[datetime]::UtcNow.AddSeconds($TimeoutSeconds)
do {
    $view=$null
    try { $view=Invoke-RestMethod "http://127.0.0.1:8082/$resource/progress" }
    catch { if ([int]$_.Exception.Response.StatusCode -ne 404) { throw } }
    if ($Mode -eq "Full") { $badges=Invoke-RestMethod "http://127.0.0.1:8084/$resource/badges" }
    if ($view.appliedVersion -eq 3 -and $view.completedCount -eq 3 -and $view.status -eq 'COMPLETED' -and
        ($Mode -eq "Mvp" -or ($badges.Count -eq 1 -and $badges[0].badgeType -eq 'COURSE_FINISHER'))) {
        Write-Output "PASS $Mode $id 3/3 v3"
        if ($Mode -eq 'Full') { $badges | ConvertTo-Json }
        return
    }
    Start-Sleep -Milliseconds 400
} while ([datetime]::UtcNow -lt $deadline)
throw "Projection timeout. Check producer ACK, consumer lag, retry topics and DLT."
