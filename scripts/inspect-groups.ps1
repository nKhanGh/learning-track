param([ValidateSet("local","ha")][string]$Environment="local",[string]$Group="progress-view-v1")
$ErrorActionPreference="Stop"
foreach($mode in @("--state","--members","--offsets")){
    $options=@($mode)
    if($mode -eq "--members"){ $options+="--verbose" }
    docker compose -f "$PSScriptRoot/../infra/compose.$Environment.yml" exec -T kafka1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:29092 --describe --group $Group @options
    if($LASTEXITCODE){ throw "Group inspection failed" }
}
