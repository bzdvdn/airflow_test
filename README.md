### airflow test etl project

### definition
```pre
project get user uids 
    >> get files by uids 
    >> get parse configs 
    >> push native data to kafka 
    >> get partitions from clickhouse
    >> parse data by configs from kafka topic 
```


airflow admin:
- username: admin
- password: admin

parsing data
- data files in folder data/files
- parse configs in folder data/configs


### up project
```bash

# build custom airflow image with etl package dependencies
docker compose build --force-rm

# up project
docker compose up -d

```
