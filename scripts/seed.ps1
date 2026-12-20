param([ValidateRange(103,999999)][int]$Enrollment=103,
    [ValidateSet("local","ha")][string]$Environment="local")
$ErrorActionPreference="Stop"
$id='e0000000-0000-0000-0000-{0:D12}' -f $Enrollment
$query="INSERT INTO enrollment(id,course_id,total_lessons) VALUES ('$id','c0000000-0000-0000-0000-000000000001',3) ON CONFLICT DO NOTHING"
docker compose -f "$PSScriptRoot/../infra/compose.$Environment.yml" exec -T postgres psql -v ON_ERROR_STOP=1 -U enrollment -d enrollment_db -c $query
if($LASTEXITCODE){throw 'Seed failed'}
Write-Output "Enrollment $id. Existing records were preserved."
