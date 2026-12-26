# Исправление проблем, найденных при сверке документации с кодом: сводный план

Документ задаёт порядок выполнения четырёх планов в этом каталоге и собирает решения, которые нужны от
владельца до старта. Пошаговые задачи (TDD, файлы, команды) — в самих планах; этот файл их не повторяет.

Источник проблем: сверка документации с кодом 2026-11-06/07 (коммиты `9b5aeef0`, `664ed96f`). Состояние кода
на момент написания планов — `664ed96f` (`main`).

## Планы и что они закрывают

| План | Задач | Проблемы |
|---|---|---|
| [`2026-11-07-correctness-fixes.md`](2026-11-07-correctness-fixes.md) | 8 | `RateLimiterService.tryAcquire` нигде не вызывается; cron в `ReplicationScheduler` (`@weekly` раз в час, `0 0 * * *` не в полночь); Javadoc `TokenBucketThrottler.requestTokens` обещает заимствование полосы; мёртвый `frontend/common/types/generated` |
| [`2026-11-07-helm-config-and-postgres.md`](2026-11-07-helm-config-and-postgres.md) | 9 | чарты sql/spark/hdfs рендерят `config.yaml`, который Spring не читает; `HDFS_SECRET_KEY` вместо `JWT_SECRET_KEY` (hdfs из чарта не стартует); драйвер PostgreSQL `optional`; жёсткий `driver-class-name: org.h2.Driver`; `@Lob String` → `oid` на PostgreSQL; `session-store.type: memory` при нескольких репликах; публичные дефолты `jwtSecret` |
| [`2026-11-07-prometheus-metrics.md`](2026-11-07-prometheus-metrics.md) | 9 | у YARN/HDFS/SQL/Spark нет Prometheus-реестра, `/metrics` → 404; `prometheus.yml` с неверными путями и портами; Replicator `/metrics` отдаёт Prometheus 401; 17 расхождений имён и выражений в алертах и дашбордах |
| [`2026-11-07-sql-spark-real-engines.md`](2026-11-07-sql-spark-real-engines.md) | 9 | `TrinoSqlEngine`/`HiveSqlEngine` делегируют в `MockSqlEngine`; `LivyClient` не вызывает Livy; `AiService` без LLM; попутно: UI SQL читает `event.error` вместо `message`, отменённый запрос остаётся «выполняется», Spark отдаёт отменённое выполнение как `FINISHED` |

## Удаление Helm-чартов (2026-11-07)

Каталог `helm/` удален из репозитория вместе с целями `make helm-lint` / `helm-package` и разделами
Kubernetes в руководствах YARN, HDFS, SQL и Spark Explorer. Манифесты Kubernetes для Replicator
(`docs/replicator-admin-guide.md`, раздел 4) не затронуты. Что это меняет в планах:

| План | Задачи | Статус |
|---|---|---|
| `helm-config-and-postgres` | 2–6 (чарты sql, spark, hdfs, yarn, umbrella-чарт и CI) | не выполнять |
| `helm-config-and-postgres` | 8 | выполнить только часть про сервис: отказ от опубликованных значений `JWT_SECRET_KEY` (`PUBLISHED_SECRET_KEYS`); часть про `jwtSecret` в чартах не выполнять |
| `helm-config-and-postgres` | 1, 7, 9 (драйвер PostgreSQL, `@Lob`, проверка двух экземпляров на PostgreSQL) | выполнять как написано |
| `prometheus-metrics` | 7 (аннотации, `ServiceMonitor`, NetworkPolicy в чартах) | не выполнять; в задаче 9 пропустить `make helm-lint` |
| `prometheus-metrics` | 6 | пропустить предупреждение про Ingress чартов |

Решения из таблицы ниже про секцию `config` в values, `replicas > 1` и Helm в CI больше не применяются.
Известные проблемы про `ldapBindPassword` в values, Ingress чартов и архивы `.tgz` закрыты удалением чартов.

## Порядок выполнения

Планы выполняются последовательно, в одном `main`. Параллельно их вести нельзя: они меняют одни и те же
файлы (таблица ниже), а код-фрагменты в каждом плане написаны от состояния `664ed96f`.

1. `correctness-fixes`. Самый маленький и без внешних зависимостей. Первым, потому что меняет
   `CommonSecurityAutoConfiguration` (фильтр rate limiter) и `ReplicatorProperties`, которые потом трогают
   остальные планы.
2. `helm-config-and-postgres`. Сейчас сервис hdfs из чарта не стартует, а чарты sql/spark не передают
   конфигурацию — это блокирует любой деплой через Helm. Метрикам нужен новый формат чартов (секция
   `application`, NetworkPolicy).
3. `prometheus-metrics`. Опирается на формат чартов из шага 2 (аннотации, `metrics.allowFrom` в NetworkPolicy)
   и на `application.yml`, уже изменённые в шаге 2.
4. `sql-spark-real-engines` (решение Р1 принято: реальные движки). Перестраивает `QueryManagerService` и
   `SparkSessionManager`, в которые шаг 3 добавляет метрики (`SqlQueryMetrics`, `SparkMetrics`): при
   выполнении сохранить эти вызовы. Этапы внутри плана: SQL (задачи 1–3), затем Spark (4–8), затем LLM (9).
   После задачи 3 можно остановиться: SQL будет рабочим без Spark.

Перед каждой задачей исполнитель перечитывает файлы из её блока `Files`: если предыдущий план их уже
изменил, фрагменты из плана применяются к текущему содержимому, а не к `664ed96f`.

### Файлы, которые меняют несколько планов

| Файл | Планы |
|---|---|
| `backend/common-security-starter/.../autoconfigure/CommonSecurityAutoConfiguration.java` | correctness, metrics, engines |
| `backend/common-security-starter/pom.xml` | helm, metrics |
| `backend/{hdfs,yarn}/src/main/resources/application.yml` | helm, metrics |
| `backend/replicator/orchestrator/.../config/ReplicatorProperties.java`, `application.yml` | correctness, metrics |
| `backend/sql/.../service/QueryManagerService.java`, `backend/sql/pom.xml`, `SqlIntegrationTest.java` | metrics, engines |
| `backend/spark/.../service/SparkSessionManager.java`, `SparkSessionRepository.java`, `backend/spark/pom.xml` | metrics, engines |
| `docs/CONFIGURATION.md` | helm, metrics, engines |
| `docs/ARCHITECTURE.md` | helm, engines |
| `docs/spark-admin-guide.md` | metrics, engines |

## Принятые решения

Решения приняты владельцем 2026-11-07; все совпадают с рекомендуемыми вариантами, по которым написаны задачи,
поэтому планы переписывать не нужно. Строки с отметкой «явно» выбраны владельцем, остальные приняты по
рекомендации и могут быть пересмотрены до старта соответствующего плана. Полные формулировки с
последствиями — в разделах «Решения» каждого плана.

| План | Решение | Принято |
|---|---|---|
| engines | Р1: делать реальные движки или официально позиционировать SQL/Spark как демо | явно: реальные SQL и Spark, задачи 1–8 |
| engines | задача 9: LLM для `AiService` | явно: да, после Spark |
| engines | Р3: драйвер Hive | явно: shaded-драйвер Kyuubi 1.12.0; `hive-jdbc` 4.x тянет неперемещённые Hadoop/httpclient и конфликтует со Spring Boot 3.3.4 |
| engines | Р5: SPNEGO к Livy на демо-стенде | пока без SPNEGO, только `proxyUser` (нужна правка `demo/infra/kdc`) |
| engines | Р7: logout закрывает все Spark-сессии пользователя | явно: да, с флагом `spark.close-sessions-on-logout` |
| helm | старая секция `config` в values | ошибка рендеринга, вместо неё секция `application` |
| helm | `replicas > 1` без внешней БД или с RWO PVC | явно: ошибка рендеринга вместо тихого `replicas: 1` из `e36867b7` |
| helm | где подключать драйвер PostgreSQL | в стартере (`optional` → `runtime`), а не в четырёх pom сервисов |
| helm | Helm в CI | v3.16.4, `HELM_REQUIRED=true`; без Helm тест чартов пропускается |
| metrics | Р1: где включать реестр | в каждом сервисе, как в оркестраторе; стартер меняет только доступ |
| metrics | Р2: доступ к `/actuator/prometheus` | явно: публичный, как в оркестраторе; ADMIN не годится — сервисных токенов нет, JWT живёт 480 мин |
| metrics | Р3: имена HTTP-метрик | стандартные Micrometer `http_server_requests_seconds_*`, дашборды переписать под них |
| metrics | Р4: панели и алерты без источника данных | удалить (circuit breaker, retry, `yarn_queues_active_gauge`) |
| metrics | Р6: scrape Replicator `/metrics` | отдельный токен `hadoop.replicator.metrics-scrape-token`, `basic_auth` в Prometheus |
| correctness | лимиты rate limiter | явно: вход: 10 подряд / 30 в минуту на IP; API: 600 в минуту / 100 подряд на пользователя; включён по умолчанию |
| correctness | первый запуск задачи по расписанию | явно: в ближайшее срабатывание (сейчас `next_run_at = now`) |
| correctness | невалидные существующие cron-расписания | отключаются со статусом `STOPPED`; 6-польные выражения отклоняются |
| correctness | заимствование полосы в `TokenBucketThrottler` | исправить Javadoc, borrowing не реализовывать |

## Известные проблемы, которые планы не закрывают

- Публичные дефолты `ldapBindPassword` в values чартов (записано в известных проблемах helm-плана).
- Корзины rate limiter локальны для реплики: при N репликах фактический лимит до N раз выше настроенного.
- `TopologyRegistry.getDcLimit` без явной настройки возвращает 100 МБ/с, поэтому на ненастроенном канале
  HDFS ограничен 60 МБ/с на экземпляр оркестратора. План correctness только документирует это.
- Ingress чартов (`path: /`) публикует `/actuator/prometheus` наружу: видны id кластеров, шаблоны URI и
  объём трафика. Отдельный management-порт в планы не входит.
- Архивы `.tgz` umbrella-чарта лежат в git; CI не замечает, что они устарели.

## Метки [проверить] внутри планов

16 меток (correctness — 4, engines — 12). У каждой есть команда проверки, и исполнитель снимает метку в той
задаче, где она стоит. Основные: семантика `sessionUser` в `trino-jdbc` 484, `current_user()` в HiveServer2
при `doAs=false`, формат вывода `kind: sql` в Livy 0.8, наличие `junit-jupiter-params` в оркестраторе,
обработка `X-Forwarded-For` Tomcat под Kubernetes.
