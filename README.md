# 📊 Projeto de Engenharia de Dados — Coleta da Câmara Municipal de Manaus

## 🕷️ Tecnologias Utilizadas

- Scrapy
- DuckDB
- Airflow
- Docker

# 🕸️ Comandos Scrapy Úteis

### Criar um spider
```shell
  scrapy genspider nome_do_spider dominio.com
```

### Executar um spider
```shell
  scrapy crawl nome_do_spider
```

### Exportar os dados para formato JSON
```shell
  scrapy crawl nome_do_spider -o output/dados.json
```

### Exportar os dados para formato CSV
```shell
  scrapy crawl nome_do_spider -o output/dados.csv
```