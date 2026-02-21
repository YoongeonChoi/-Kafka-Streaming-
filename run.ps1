param(
  [Parameter(Position=0, Mandatory=$true)]
  [ValidateSet(
    'up','down','ps','logs','clean',
    'ch-metrics','ch-dlq','ch-truncate',
    'kafka-reset-offsets'
  )]
  [string]$Command
)

function Invoke-DockerCompose([string[]]$CommandArgs) {
  $exe = Get-Command docker -ErrorAction SilentlyContinue
  if (-not $exe) {
    Write-Error "docker 명령을 찾을 수 없습니다. Docker Desktop이 설치/실행 중인지 확인하세요."
    exit 1
  }
  & docker compose @CommandArgs
  if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

switch ($Command) {
  'up' {
    Invoke-DockerCompose @('up','-d','--build')
  }
  'down' {
    Invoke-DockerCompose @('down')
  }
  'clean' {
    Invoke-DockerCompose @('down','-v','--remove-orphans')
  }
  'ps' {
    Invoke-DockerCompose @('ps')
  }
  'logs' {
    Invoke-DockerCompose @('logs','-f','--tail=200')
  }
  'ch-metrics' {
    $q = "SELECT window_start, argMax(revenue_sum, updated_at) AS revenue_sum, argMax(payment_succeeded_cnt, updated_at) AS payment_succeeded_cnt, argMax(checkout_start_cnt, updated_at) AS checkout_start_cnt FROM streaming_demo.metrics_1m GROUP BY window_start ORDER BY window_start DESC LIMIT 20"
    Invoke-DockerCompose @('exec','-T','clickhouse','clickhouse-client','-q',$q)
  }
  'ch-dlq' {
    $q = "SELECT window_start, argMax(dlq_count, updated_at) AS dlq_count FROM streaming_demo.dlq_1m GROUP BY window_start ORDER BY window_start DESC LIMIT 20"
    Invoke-DockerCompose @('exec','-T','clickhouse','clickhouse-client','-q',$q)
  }
  'ch-truncate' {
    Invoke-DockerCompose @('exec','-T','clickhouse','clickhouse-client','-q','TRUNCATE TABLE IF EXISTS streaming_demo.metrics_1m')
    Invoke-DockerCompose @('exec','-T','clickhouse','clickhouse-client','-q','TRUNCATE TABLE IF EXISTS streaming_demo.dlq_1m')
    Invoke-DockerCompose @('exec','-T','clickhouse','clickhouse-client','-q','TRUNCATE TABLE IF EXISTS streaming_demo.alerts')
  }
  'kafka-reset-offsets' {
    Invoke-DockerCompose @(
      'exec','-T','kafka',
      '/opt/bitnami/kafka/bin/kafka-consumer-groups.sh',
      '--bootstrap-server','kafka:9092',
      '--group','flink-streaming-demo',
      '--reset-offsets','--to-earliest','--execute',
      '--topic','clickstream.raw.v1',
      '--topic','orders.raw.v1'
    )
  }
}
