param([switch]$IncludeKafka)

$ErrorActionPreference = 'Stop'
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path

function Invoke-Docker {
    # Une fonction sans paramètres nommés transmet aussi les options Docker -d/-e.
    $ErrorActionPreference = 'Continue'
    & docker @args
    $dockerExit = $LASTEXITCODE
    if ($dockerExit -ne 0) { throw "Docker a échoué ($dockerExit) : $($args -join ' ')" }
}

Push-Location $projectRoot
try {
    Invoke-Docker compose up -d --build namenode datanode-1 datanode-2
    Invoke-Docker compose run --rm hdfs-init
    Invoke-Docker compose exec -T namenode test-read-write.sh
    Invoke-Docker compose exec -T namenode test-replication.sh
    Invoke-Docker compose exec -T namenode test-raw-sync.sh
    Invoke-Docker compose exec -T namenode prepare-persistence.sh
    Invoke-Docker compose stop datanode-1 datanode-2 namenode
    Invoke-Docker compose up -d --force-recreate namenode datanode-1 datanode-2
    Invoke-Docker compose exec -T namenode verify-persistence.sh
    if ($IncludeKafka) {
        Invoke-Docker compose up -d --wait kafka
        Invoke-Docker compose run --rm kafka-init create-topics
        $testTopic = 'hdfs-test-' + [guid]::NewGuid().ToString('N')
        Invoke-Docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic $testTopic --partitions 1 --replication-factor 1
        Invoke-Docker compose run --rm --no-deps -e "TEST_TOPIC=$testTopic" -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 hdfs-init client test-kafka-sink.sh
        Invoke-Docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic $testTopic
        & (Join-Path $PSScriptRoot 'test-kevin-roundtrip.ps1')
    }
    Write-Output 'PASS : tous les tests demandés ont réussi.'
} finally {
    Pop-Location
}
