#Requires -Version 7.0
[CmdletBinding()]
param([switch]$SkipBuild)

$ErrorActionPreference = 'Stop'
$project = "learntrack-bb-$([guid]::NewGuid().ToString('N'))"
$compose = @('compose','-p',$project,'-f','infra/compose.local.yml',
    '-f','infra/compose.apps.yml','-f','infra/compose.blackbox.yml')
$wrapper = if ($IsWindows) { '.\mvnw.cmd' } else { './mvnw' }

function Invoke-TestCompose {
    & docker @compose @args
    if ($LASTEXITCODE -ne 0) { throw "Compose failed ($LASTEXITCODE) $args" }
}

function Get-TestEndpoint([string]$Service, [int]$Port) {
    $address = Invoke-TestCompose port $Service $Port
    if ($address -notmatch '^127\.0\.0\.1:\d+$') { throw "Unexpected endpoint $address" }
    return "http://$address"
}

Push-Location "$PSScriptRoot/.."
try {
    if (-not $SkipBuild) {
        & $wrapper -B -ntp -DskipTests package
        if ($LASTEXITCODE) { throw 'Build failed' }
    }
    Invoke-TestCompose config -q
    try {
        Invoke-TestCompose up -d --wait --wait-timeout 180 postgres kafka1 registry
        Invoke-TestCompose run --rm --no-deps bootstrap
        & ./scripts/check-schema.ps1 -Registry (Get-TestEndpoint registry 8081)
        Invoke-TestCompose up -d --build --wait --wait-timeout 180 enrollment-service progress-service completion-router badge-service
        $urls = @(
            "-Denrollment.url=$(Get-TestEndpoint enrollment-service 8081)"
            "-Dprogress.url=$(Get-TestEndpoint progress-service 8082)"
            "-Dbadge.url=$(Get-TestEndpoint badge-service 8084)"
        )
        & $wrapper -B -ntp -f blackbox-tests/pom.xml clean verify @urls
        if ($LASTEXITCODE) { throw 'Black-box verification failed' }

        # Separately probe the two Kafka consumers with the same malformed value.
        $poison = "invalid-avro-$project"
        $poison | & docker @compose exec -T kafka1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:29092 --topic learning.progress.v1
        if ($LASTEXITCODE) { throw 'Failed to send the malformed record' }
        foreach ($handler in 'view','router') {
            $topic = "learning.progress.v1.$handler.dlt"
            $received = Invoke-TestCompose exec -T kafka1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:29092 --topic $topic --isolation-level read_committed --from-beginning --max-messages 1 --timeout-ms 35000
            if ($received -cne $poison) { throw "Unexpected bytes in $topic" }
            Write-Output "PASS $topic recovered the original value"
        }
    } catch {
        & docker @compose logs --tail 100
        throw
    } finally {
        # The unique project owns these test volumes. Never run down on learntrack-local.
        Invoke-TestCompose down --volumes --rmi local
    }
} finally {
    Pop-Location
}
