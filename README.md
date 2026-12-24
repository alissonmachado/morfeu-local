# Morfeu Local

Lakehouse local para cruzar a topologia de redes de telecomunicações com
indicadores de acesso e velocidade da ANATEL por município e operadora.

## Arquitetura

```mermaid
flowchart LR
  A[Eventos sintéticos ou dados.gov.br] --> K[Kafka]
  K --> F[Flink SQL]
  K --> C[Consumidor de auditoria] --> M[MongoDB]
  B[CSV ou ZIP da ANATEL] --> L[Loader PyIceberg]
  L --> I[Iceberg REST]
  F --> I
  F --> S[RustFS / warehouse]
  L --> S
  T[Trino] --> I
  T --> S
  D[CloudBeaver] --> T
```

O RustFS substituiu o MinIO porque as imagens usadas pelo projeto deixaram de estar disponíveis no Docker Hub.

## Como rodar

Use Docker Compose v2 ou superior com cerca de 6 GB livres para streaming.
A demonstração usa apenas eventos sintéticos. Para um clone novo, execute
os comandos abaixo no PowerShell ou no terminal Linux/macOS.

```sh
git clone https://github.com/alissonmachado/morfeu-local.git
cd morfeu-local
```

No PowerShell, use `Copy-Item .env.example .env`. No Linux/macOS, use
`cp .env.example .env`. Preserve seu .env se já existir. Edite o arquivo
e substitua S3_ACCESS_KEY e S3_SECRET_KEY por valores aleatórios exclusivos
(por exemplo, 16 e 32 caracteres alfanuméricos, respectivamente).

```sh
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
```

Aguarde warehouse-init e kafka-init terminarem com código 0 e confira
se há um TaskManager no [Flink](http://127.0.0.1:8081).

**PowerShell**, sem Make

```powershell
cmd /c "docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic topologia.eventos < data/sample_events.json"
docker compose exec -T flink-jobmanager ./bin/sql-client.sh -f /opt/sql/morfeu_pipeline.sql
```

**Linux/macOS**

```sh
bash scripts/produce_sample.sh
bash scripts/submit_pipeline.sh
```

Com Make, os equivalentes são `make up`, `make produce` e `make pipeline`.
Aguarde um checkpoint concluído (intervalo de 30 s).

## Consultas

Abra `docker compose exec trino trino` ou o [CloudBeaver](docs/cloudbeaver.md)
em http://127.0.0.1:8978 (Trino em `trino:8080`, usuário `morfeu`, sem senha).

```sql
SELECT count(*) FROM iceberg.morfeu.topologia_rede;

SELECT uf, count(*) AS eventos
FROM iceberg.morfeu.topologia_rede
GROUP BY uf ORDER BY eventos DESC;
```

## Resultados publicados

Os números históricos incluem dados reais e não representam a demonstração sintética.

- **`topologia_rede`**: **1.006 eventos** de nós de rede (estações reais da
  ANATEL + eventos sintéticos de teste), streaming via Flink.
- **`acessos_banda_larga_fixa`**: **3.413.808 linhas** (ano 2026, recorte mais
  recente de uma série que a ANATEL disponibiliza desde 2007).
- **`velocidade_contratada_scm`**: **5.789.372 linhas** (2017-2020, arquivo
  único integral).
- **`acessos_telefonia_movel`**: **11.871.067 linhas** (2026, 1º semestre —
  recorte mais recente de uma série que vai de 2005 a 2026).
- **`acessos_tv_assinatura`**: **4.584.455 linhas** (arquivo único integral,
  todos os anos disponíveis).
- ~25,6 milhões de linhas analíticas carregadas em lote, direto no Iceberg via
  `pyiceberg`, sem passar por Kafka — ver [decisões](docs/guia.md#decisões-de-projeto-e-aprendizados).

## Limitações

O catálogo SQLite fica no volume `catalog_data` e os objetos do RustFS em
`rustfs_data`. Preserve ambos no mesmo projeto Compose. **Antes de atualizar
uma instalação antiga**, consulte a [nota de migração](docs/guia.md#migração-do-catálogo).
A carga em lote exige arquivos locais e cerca de 10–12 GB livres. Use apenas
em ambiente local, pois há serviços sem autenticação.

O [guia completo](docs/guia.md) reúne fontes, cargas, auditoria, comandos e decisões.

## Licença

[MIT](LICENSE).
