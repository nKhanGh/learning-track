#Requires -Version 7.0
$ErrorActionPreference = 'Stop'

function Format-Coverage([long]$covered, [long]$total) {
    if ($total -eq 0) { return 'n/a' }
    return "$covered/$total ($([math]::Round(100 * $covered / $total, 2))%)"
}

$lines = $allLines = $branches = $allBranches = 0
Write-Output '## LearnTrack JaCoCo'
Write-Output '| Module | Lines | Branches |'
Write-Output '| --- | --- | --- |'
foreach ($module in 'contracts','enrollment-service','progress-service','completion-router','badge-service') {
    $path = "$PSScriptRoot/../$module/target/site/jacoco/jacoco.csv"
    if (-not (Test-Path -LiteralPath $path)) { throw "Missing report for $module. Run clean verify." }
    $rows = Import-Csv -LiteralPath $path
    $lc = ($rows | Measure-Object LINE_COVERED -Sum).Sum
    $lt = $lc + ($rows | Measure-Object LINE_MISSED -Sum).Sum
    $bc = ($rows | Measure-Object BRANCH_COVERED -Sum).Sum
    $bt = $bc + ($rows | Measure-Object BRANCH_MISSED -Sum).Sum
    if (!$lt) { throw "Empty report for $module" }
    Write-Output "| $module | $(Format-Coverage $lc $lt) | $(Format-Coverage $bc $bt) |"
    $lines += $lc
    $allLines += $lt
    $branches += $bc
    $allBranches += $bt
}
Write-Output "| **Total** | $(Format-Coverage $lines $allLines) | $(Format-Coverage $branches $allBranches) |"
