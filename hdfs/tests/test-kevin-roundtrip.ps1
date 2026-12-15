$ErrorActionPreference = 'Stop'
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
function Invoke-Docker {
    $ErrorActionPreference = 'Continue'
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker a échoué ($LASTEXITCODE) : $($args -join ' ')" }
}
Push-Location $projectRoot
try {
    $topic = 'census.test.hdfs-' + [guid]::NewGuid().ToString('N')
    Invoke-Docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic $topic --partitions 3 --replication-factor 1
    Invoke-Docker compose run --rm --no-deps -T --entrypoint python -e "TEST_TOPIC=$topic" -v ./hdfs/tests/producer_roundtrip.py:/opt/hdfs-contract-test.py:ro kafka-init /opt/hdfs-contract-test.py send
    Invoke-Docker compose run --rm --no-deps -e "KAFKA_TOPICS=$topic" -e "KAFKA_GROUP_ID=$topic" -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 -e MAX_RECORDS=12 -e MAX_IDLE_SECONDS=45 -e BRONZE_KAFKA_ROOT=/datalake/_tests/kevin hdfs-init kafka-sink

    # L'enveloppe Bronze est ASCII (octets du message stockés en Base64).
    # Le pipe PowerShell est donc sans perte même avec Windows PowerShell 5.
    function Verify-HdfsRecords {
        $ErrorActionPreference = 'Continue'
        $lines = & docker compose exec -T namenode hdfs dfs -cat "/datalake/_tests/kevin/topic=$topic/ingestion_date=*/partition=*/*.jsonl"
        if ($LASTEXITCODE -ne 0) { throw 'Lecture HDFS impossible' }
        ($lines -join "`n") | & docker compose run --rm --no-deps -T --entrypoint python -v ./hdfs/tests/producer_roundtrip.py:/opt/hdfs-contract-test.py:ro kafka-init /opt/hdfs-contract-test.py verify
        if ($LASTEXITCODE -ne 0) { throw 'Le contrat des enveloppes de Kevin a été altéré' }
    }
    Verify-HdfsRecords
    Invoke-Docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic $topic
    Write-Output 'PASS : producteurs de Kevin -> Kafka -> consommateur Java -> HDFS.'
} finally {
    Pop-Location
}
