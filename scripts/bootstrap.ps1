param([ValidateSet("local","ha")][string]$Environment="local")
$ErrorActionPreference = "Stop"
Push-Location "$PSScriptRoot/.."
try {
    & .\mvnw.cmd -B -ntp -pl kafka-lab -am package
    if ($LASTEXITCODE) { throw "Build failed" }
    java -jar kafka-lab/target/kafka-lab-1.0.0-SNAPSHOT.jar bootstrap $Environment
    if ($LASTEXITCODE) { throw "Bootstrap failed" }
} finally { Pop-Location }
