# Real SQL and Spark Engines (Trino, Hive, Livy, LLM) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** SQL Explorer выполняет запросы в Trino и HiveServer2 от имени вошедшего пользователя, Spark Explorer создает и закрывает сессии Apache Livy с `proxyUser`, а ИИ-ассистент SQL опционально обращается к OpenAI-совместимой LLM; при `mock-storage: true` поведение остается прежним (встроенные эмуляторы).

**Architecture:** контракт `SqlEngine` не меняется. Общий JDBC-каркас (`JdbcSqlEngine` + `JdbcQueryRunner`) читает метаданные через `DatabaseMetaData`, стримит строки пакетами в существующий SSE, а отмену и таймаут выполняет сторожевой поток через `Statement.cancel()`. Trino подключается драйвером `io.trino:trino-jdbc` (Kerberos по keytab, конечный пользователь в `sessionUser`), Hive — shaded-драйвером Kyuubi (`hive.server2.proxy.user`, Kerberos по keytab); Hadoop на classpath SQL и Spark не попадает. В Spark появляется интерфейс `SparkEngine` с двумя реализациями (`MockSparkEngine`, `LivySparkEngine`), реестр движков выбирает реализацию по `mock-storage`; Livy вызывается через Spring `RestClient` с опциональным SPNEGO на JDK GSS-API. Стартер публикует `UserLoggedOutEvent`, по нему Spark закрывает сессии пользователя.

**Tech Stack:** Java 21, Spring Boot 3.3.4 (Web, RestClient, Data JPA, Scheduling), `io.trino:trino-jdbc` 484, `org.apache.kyuubi:kyuubi-hive-jdbc-shaded` 1.12.0, JDK GSS-API/JAAS (`Krb5LoginModule`), JUnit 5, MockMvc, H2, Testcontainers 2.0.5 (Trino 484, `apache/hive:4.0.0`), WireMock 3.13.2, Apache Kerby `kerb-simplekdc` 2.1.2, Docker Compose (демо-стенды).

## Global Constraints

- Только JDK 21. Перед первой задачей выполнить `make check-jdk21`. Прямой `mvn` запускать с `JAVA_HOME=$JDK21`, где `JDK21=$HOME/Library/Java/JavaVirtualMachines/liberica-21.0.12.1` (на этой машине `mvn` по умолчанию берет JDK 26). На другой машине путь печатает `make check-jdk21`.
- Все команды выполняются из корня репозитория `/Users/mvmalykh/IdeaProjects/hadoop-explorer`. Тесты модуля запускаются через корневой реактор с `-am`, чтобы подхватить измененный `common-security-starter` без `mvn install`: `JAVA_HOME=$JDK21 mvn -q test -pl backend/<sql|spark> -am -Dtest=<Class> -Dsurefire.failIfNoSpecifiedTests=false`. Полный прогон модуля: `make test-sql`, `make test-spark`, `make test-security-starter` (эти цели берут стартер из локального репозитория, поэтому после правок стартера сначала `JAVA_HOME=$JDK21 mvn -q install -DskipTests -f backend/common-security-starter/pom.xml`).
- Зона работы: `backend/sql`, `backend/spark`, `frontend/apps/{sql,spark}`, `backend/common-security-starter`, `demo/{sql,spark}` и документы `docs/sql-*.md`, `docs/spark-*.md`, `docs/ARCHITECTURE.md`, `docs/CONFIGURATION.md`. Каталоги других сервисов (`backend/yarn`, `backend/hdfs`, `backend/replicator`, `demo/infra`, `demo/platform`) не читать и не менять. Каталоги `data/`, `node_modules/`, `target/`, `dist/` не читать.
- Java-код исследовать через `./scripts/java-index-query.sh class|method|call|tests <Name>`; файлы длиннее 100 строк читать фрагментами.
- Контракт `SqlEngine` (`backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/SqlEngine.java`) не меняется. REST-эндпоинты и поля DTO SQL и Spark не меняются. Типы SSE-событий остаются `status`, `columns`, `rows`, `finished`, `error`; единственное изменение контракта — терминальное событие (задача 1, задача 5).
- Переключатель mock/real — существующий флаг кластера `mock-storage` (`SqlProperties.ClusterConfig.mockStorage`, `SparkProperties.SparkClusterConfig.mockStorage`). Новых переключателей режима не вводить. Упакованные `application.yml` обоих сервисов оставляют `mock-storage: true`.
- Hadoop (`hadoop-common`, `hadoop-auth`, UGI) в `backend/sql` и `backend/spark` не добавлять: Kerberos выполняют драйверы (Trino, Kyuubi) и JDK GSS-API (Livy).
- Тесты с Docker называются `*ContainerTest` и помечены `@Testcontainers(disabledWithoutDocker = true)`: без Docker они пропускаются, а не падают. Surefire запускает только `*Test`, поэтому суффикс `IT` не использовать.
- Работа прямо в `main`, без feature-веток и worktree.
- Коммит в конце задачи — только по явной команде пользователя; в сообщении нет трейлеров `Co-Authored-By` и пометок Claude/Claude Code. Сообщения коммитов и комментарии в коде — на английском.
- Документация только на русском, без пар `*.ru.md`; стиль — `/Users/mvmalykh/.claude/tech-docs-style.md`. Документацию правят в той же задаче, где меняется поведение. Утверждения, которые проверяются только на стенде, помечены `[проверить на стенде]` до фактической проверки.
- При `git push` (по команде пользователя) выполняется `make java-index` (AGENTS.md; автоматизировано в `.git/hooks/pre-push`).

---

## Решения, нужные от владельца

Задачи написаны по рекомендуемому варианту каждого решения. Если владелец выберет другой вариант, меняются указанные задачи.

### Р1. Делать ли реальные движки вообще

Сейчас `TrinoSqlEngine` и `HiveSqlEngine` делегируют все вызовы в `MockSqlEngine`, а `LivyClient.createSession` генерирует случайный `livyId` и `application_...` (`backend/spark/.../service/engine/LivyClient.java:25-30`). Документация это честно описывает.

| Вариант | Объем | Последствия |
|---|---|---|
| А (рекомендуется) | Задачи 1–8, задача 9 по желанию | SQL и Spark Explorer становятся рабочими инструментами. Появляются внешние зависимости (два JDBC-драйвера, Testcontainers, WireMock, Kerby), обязательства по совместимости с версиями Trino/Hive/Livy у заказчиков и сценарии отказов (Livy недоступен, истек keytab). Точка остановки после задачи 3: SQL полностью реальный, Spark еще эмулятор — это самостоятельно поставляемое состояние |
| Б | 1 задача (не описана в плане) | Официально позиционировать SQL и Spark Explorer как демо: переименовать `TrinoSqlEngine`/`HiveSqlEngine`/`LivyClient` (они создают ложное впечатление по имени), убрать из UI и `/api/v1/clusters` поля `host`, `port`, `livy_url`, добавить баннер «демо-режим». Без новых зависимостей, но продукт из пяти сервисов поставляется с двумя нерабочими |
| В | Задачи 1–3 (+9) | Реальный только SQL, Spark позиционируется как демо по варианту Б. Подходит, если Spark через Livy заказчикам не нужен (Livy в статусе incubator, последний релиз 0.8.0) |

### Р2. Порядок этапов

| Вариант | Порядок | Обоснование |
|---|---|---|
| А (рекомендуется) | 1 → 2 → 3 (SQL) → 4 → 5 → 6 → 7 → 8 (Spark) → 9 (LLM) | Trino и Hive используют общий каркас задачи 1; демо-стенд SQL уже содержит Kerberized Trino и HiveServer2 с proxyuser для `svc_sql_explorer` (`demo/sql/hive/core-site.xml:41-49`, `demo/sql/trino/etc/rules.json`), поэтому этап проверяется на стенде без правок инфраструктуры |
| Б | 9 → 1 → … | LLM — самая дешевая задача (одна задача, без Docker); дает видимый результат первой. Задача 9 ни от чего не зависит |
| В | 4 → 5 → 6 → 7 → 8 → 1 → 2 → 3 → 9 | Если Spark важнее SQL. Задачи 4–8 не зависят от 1–3 |

Зависимости между задачами: 2 и 3 требуют 1; 3 использует `ServiceUser` из 2; 5 не зависит от 4; 6 требует 5; 7 требует 6; 8 требует 4, 6 и 7; 9 независима.

### Р3. Допустимые зависимости и версии

Проверено по Maven Central (метаданные на 2026-11-07) и содержимому JAR.

| Назначение | Вариант | Совместимость с Java 21 и Hadoop 3.3.6 | Риски shading |
|---|---|---|---|
| Trino JDBC | `io.trino:trino-jdbc:484` (рекомендуется; последняя версия) | Байткод Java 11 (`project.build.targetJdk=11` в POM 484), runtime-зависимостей нет (только `provided` OpenTelemetry). Kerberos встроен (`io/trino/jdbc/$internal/client/auth/kerberos/*`), Hadoop не нужен | Все сторонние классы перемещены в `io.trino.jdbc.$internal` (проверено на 451: 6089 записей); конфликтов со Spring Boot нет. Ключи `user`, `sessionUser`, `SSL`, `SSLVerification`, `SSLTrustStorePath`, `Kerberos*` проверены в `PropertyName` драйвера 451 |
| Hive JDBC | А (рекомендуется): `org.apache.kyuubi:kyuubi-hive-jdbc-shaded:1.12.0` | Kerberos по keytab без Hadoop (`kyuubiClientPrincipal`, `kyuubiClientKeytab`, `Krb5LoginModule` внутри драйвера); знает `hive.server2.proxy.user`; совместим с протоколом HiveServer2 (форк hive-jdbc) | JAR 21 МБ, все перемещено в `org.apache.kyuubi`, кроме неперемещенных классов `org.slf4j` 1.7 (`LoggerFactoryBinder`). Если они окажутся на classpath раньше `slf4j-api` 2.0 из Spring Boot, логирование всего сервиса уйдет в NOP. Решение в задаче 3: явная зависимость `slf4j-api` перед драйвером + тест-страж `LoggingBindingTest` + проверка порядка в `BOOT-INF/classpath.idx` |
| | Б: `org.apache.hive:hive-jdbc:4.2.1:standalone` | Внутри неперемещенный Hadoop (~14,6 тыс. классов `org/apache/hadoop`) с UGI: на JDK 24+ ломается имперсонация (JEP 486, см. AGENTS.md); на Java 21 работает | JAR 48 МБ без relocation: `httpclient` 4, `commons-codec`, `commons-lang3`, `commons-logging`, Curator/ZooKeeper, JAXB (`jakarta.xml.bind`), `slf4j-api` 1.7 — пересекаются с версиями, которыми управляет Spring Boot 3.3.4. Тонкий `hive-jdbc` 4.0.1 и 4.2.1 опубликован с dependency-reduced POM без runtime-зависимостей и без standalone-классификатора не работает |
| | В: `hive-jdbc:3.1.3` + `hadoop-common:3.3.6` вручную | Совместим с Hadoop 3.3.6 по версии, но тянет `hive-service`, `hive-exec`-зависимости, Jetty 9, log4j 2 binding | Объем исключений непредсказуем, известные CVE в транзитивных зависимостях Hive 3 |
| Тесты | `org.testcontainers:testcontainers-trino`, `testcontainers-junit-jupiter` 2.0.5 через свойство `testcontainers.version` (Spring Boot 3.3.4 управляет 1.19.8) | Docker Engine 29 (на этой машине 29.9.2) поднял минимальную версию API; Testcontainers старше 1.21.4/2.0.2 с ним не работает. В 2.x артефакты переименованы (`testcontainers-trino`), класс — `org.testcontainers.trino.TrinoContainer` | — |
| | `org.wiremock:wiremock-standalone:3.13.2` (test) | Java 11+; Jetty и Jackson внутри перемещены | Последняя стабильная 3.x; ветка 4.0 — beta |
| | `org.apache.kerby:kerb-simplekdc:2.1.2` (test, только Spark) | Встроенный KDC для теста SPNEGO; JDK Kerberos | Тестовая область, в fat JAR не попадает |

Hadoop 3.3.6 используют только YARN, HDFS и агент репликатора; у каждого сервиса свой fat JAR, а выбранный стек не кладет Hadoop в SQL и Spark, поэтому конфликтов версий Hadoop нет.

### Р4. Контейнерные тесты в CI

| Вариант | Последствия |
|---|---|
| А (рекомендуется) | `*ContainerTest` выполняются в `mvn -B test` на `ubuntu-latest` (Docker там есть). +2 образа на прогон (`trinodb/trino:484`, `apache/hive:4.0.0`) и 1–4 минуты на старт HiveServer2 [проверить: время на раннере] |
| Б | Пометить `@Tag("docker")` и исключить в CI через `<excludedGroups>` | Быстрее CI, но реальные движки проверяются только локально |

### Р5. SPNEGO к Livy на демо-стенде

Для SPNEGO нужны принципалы `HTTP/spark-livy@COMPANY.LOCAL`, `HTTP/spark-livy-2@COMPANY.LOCAL` и keytab сервиса Spark Explorer; их создает `demo/infra/kdc/entrypoint.sh`, который вне зоны работы.

| Вариант | Последствия |
|---|---|
| А (рекомендуется) | В этом плане Livy на стенде остается без аутентификации (`livy.server.auth.type` не задан), включается только `livy.impersonation.enabled = true` и `proxyUser`. SPNEGO-клиент проверяется автотестом с Kerby (задача 7). Отдельная задача после согласования — принципалы в KDC и `livy.server.auth.type = kerberos` на стенде |
| Б | Расширить зону на `demo/infra/kdc` и включить SPNEGO на стенде в задаче 8 | Полная проверка end-to-end, но правка общей инфраструктуры всех демо-стендов |

### Р6. Каталог Spark в реальном режиме

| Вариант | Последствия |
|---|---|
| А (рекомендуется) | `SHOW DATABASES`, `SHOW TABLES IN`, `DESCRIBE` выполняются как SQL-statement в активной (`idle`/`busy`) сессии пользователя на этом кластере. Права пользователя применяются (proxyUser). Без сессии API отвечает 409 «запустите сессию» |
| Б | Оставить каталог на `MockSparkEngine` | Дерево каталога показывает вымышленные таблицы рядом с реальными результатами запросов |
| В | Читать Hive Metastore напрямую по Thrift | Нужны Hive/Hadoop-зависимости и Kerberos к HMS — противоречит Р3 |

### Р7. Закрытие Spark-сессий при выходе

Выход в одной вкладке закроет Livy-сессии пользователя во всех вкладках и браузерах: сервис не различает браузерные сессии одного пользователя. Рекомендуется включить по умолчанию (`spark.close-sessions-on-logout: true`) с возможностью отключить; задача 8.

### Р8. Статус ИИ-ассистента

Интерфейс (`frontend/apps/sql/src/components/AIAssistantModal.svelte:252-331`) трактует `available` как «LLM отвечает» и при `false` показывает «Автономный Mock-режим … встроенным эвристическим анализатором». Сейчас `AiService.getStatus` всегда возвращает `available: true` и модель `qwen2.5-coder-32b`, хотя ответы строят правила. Рекомендуется: при `provider: mock-builtin` и при недоступной LLM `available: false`, модель `builtin-rules`; меняется ожидание в `SqlIntegrationTest.testAiOperations` (задача 9).

### Риски и неизвестные

- `sessionUser` в trino-jdbc 484 и правило `impersonation` Trino: ключ проверен в драйвере 451; семантика (`current_user` = конечный пользователь) проверяется `TrinoSqlEngineContainerTest` на 484.
- Kerberos к Trino на стенде: TLS-сертификат `demo/sql/trino/etc/keystore.jks` самоподписанный; используется `SSLVerification=CA` и этот же JKS как truststore [проверить на стенде].
- Kyuubi-драйвер против HiveServer2 4.0.0: передача `hive.server2.proxy.user` и `current_user()` проверяются `HiveSqlEngineContainerTest`; для этого в контейнере задается `hive.security.authenticator.manager=org.apache.hadoop.hive.ql.security.SessionStateUserAuthenticator` [проверить: если `current_user()` вернет `hive`, убрать `-Dhive.server2.enable.doAs=false`].
- Каждый запрос Hive открывает новое соединение (SASL + OpenSession, порядка сотен миллисекунд); пул соединений на пользователя — вне плана.
- Livy 0.8.0: формат `output.data["application/json"]` для `kind: sql` (`schema.fields[].name/type`, `data` — массив строк) взят из поведения Livy; проверяется на стенде [проверить на стенде]. Запуск statement в сессии `starting` Livy отвергает, поэтому движок сначала ждет `idle`/`busy`.
- Livy с `livy.impersonation.enabled = true` и `local[*]` на стенде: `spark-submit --proxy-user` под principal `hive` [проверить на стенде].
- `Subject.callAs` + GSS-API на Java 21 работают через `doAs`; на JDK 24+ JDK GSS берет Subject через `Subject.current()` — код совместим, но запуск вне Java 21 не поддерживается (AGENTS.md).
- Spring Boot связывает списки (`spark.clusters[0]...`) целиком из одного источника свойств: в тестах с `@DynamicPropertySource` кластер описывается полностью, иначе YAML-список заменится частичным.

---

## Карта файлов

```
backend/sql/
├── pom.xml                                                     # trino-jdbc, kyuubi, slf4j-api, testcontainers, wiremock
└── src/main/java/org/apache/hadoop/explorer/sql/
    ├── config/SqlProperties.java                               # + ClusterConfig.jdbc, ClusterConfig.kerberos, AiConfig.timeoutSeconds
    ├── controller/SqlEngineExceptionHandler.java               # SqlEngineException -> 502
    ├── service/QueryEventHub.java                              # SSE fan-out с повтором прошлых событий
    ├── service/QueryManagerService.java                        # терминальные события, QueryEventHub
    ├── service/AiService.java                                  # LLM + фолбэк на правила
    ├── service/ai/{OpenAiCompatibleClient,LlmUnavailableException,SqlAssistantPrompts}.java
    └── service/engine/
        ├── {SqlEngineException,QueryTimeoutException}.java
        ├── MockSqlEngine.java                                  # без собственных CANCELLED-событий
        ├── TrinoSqlEngine.java, HiveSqlEngine.java             # реальные движки
        ├── jdbc/{JdbcQueryRunner,JdbcSqlEngine,JdbcValueMapper,ServiceUser}.java
        ├── trino/TrinoConnectionFactory.java
        └── hive/HiveConnectionFactory.java
backend/spark/
├── pom.xml                                                     # wiremock, kerb-simplekdc (test)
└── src/main/java/org/apache/hadoop/explorer/spark/
    ├── config/SparkProperties.java                             # + LivyConfig, sparkConf, deniedSparkConfPrefixes, closeSessionsOnLogout
    ├── controller/{SparkEngineExceptionHandler,CatalogController}.java
    ├── repository/SparkSessionRepository.java                  # + поиск активной сессии пользователя
    ├── service/{SparkSessionManager,SparkCatalogService}.java
    └── service/engine/
        ├── SparkEngine.java, SparkEngineRegistry.java, MockSparkEngine.java
        ├── LivyClient.java                                     # удаляется (задача 5)
        └── livy/{LivyClient,LivySparkEngine,LivySessionPayloadBuilder,LivyOutputParser,
                  LivyException,InvalidSessionRequestException,LivyAuthHeaderProvider,SpnegoAuthHeaderProvider}.java
backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/
    ├── auth/UserLoggedOutEvent.java
    ├── api/AuthController.java
    └── autoconfigure/CommonSecurityAutoConfiguration.java
demo/sql/{docker-compose.yaml,application-demo.yml,README.md}
demo/spark/{application-demo.yml,livy/entrypoint.sh,README.md}
```

Фронтенд (`frontend/apps/{sql,spark}`) не меняется: терминальные события приводятся к тому, что UI уже обрабатывает (`App.svelte:461-497` в SQL, `App.svelte:932-955` в Spark), а состояние `starting` Spark UI уже опрашивает каждые 1,5 с (`frontend/apps/spark/src/App.svelte:465`).

---
### Task 1: SQL — JDBC-каркас, отмена и таймауты, контракт терминальных SSE-событий

Сейчас: `QueryManagerService.registerQueryStream` (`QueryManagerService.java:252-261`) подписывает SSE после того, как `POST /execute` вернул `query_id`, и события до подписки теряются — с реальным движком быстрый запрос завершится раньше подписки и UI не получит `finished`. Ошибка рассылается как `{"type":"error","message":...}`, а UI читает `event.error` (`frontend/apps/sql/src/App.svelte:477-479`). Отмена в `MockSqlEngine` рассылает `{"type":"status","status":"CANCELLED"}`: UI закрывает поток по этому статусу (`frontend/apps/sql/src/api/client.ts:85`), но `isRunning` остается `true`.

После задачи: события запроса буферизуются в `QueryEventHub` и повторяются подписчику; терминальные события — только `finished` (`FINISHED`/`CANCELLED`) и `error` (`FAILED`, с ключами `message` и `error`). Есть общий JDBC-каркас, проверенный на H2.

**Files:**
- Create: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/SqlEngineException.java`
- Create: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/QueryTimeoutException.java`
- Create: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/jdbc/JdbcValueMapper.java`
- Create: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/jdbc/JdbcQueryRunner.java`
- Create: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/jdbc/JdbcSqlEngine.java`
- Create: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/QueryEventHub.java`
- Modify: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/config/SqlProperties.java:57-157` (ClusterConfig), конец файла (новые классы)
- Modify: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/QueryManagerService.java` (полная замена)
- Modify: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/MockSqlEngine.java:134,169`
- Test: `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/engine/jdbc/JdbcValueMapperTest.java`
- Test: `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/engine/jdbc/JdbcQueryRunnerTest.java`
- Test: `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/engine/jdbc/JdbcSqlEngineTest.java`
- Test: `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/QueryEventHubTest.java`
- Modify: `docs/ARCHITECTURE.md` (раздел 5.3)

**Interfaces:**
- Consumes: `SqlEngine`, `SqlEngine.ExecutionResult(List<ColumnMetadata> columns, List<List<Object>> rows, long totalRows, double executionTimeMs, String status, String message)`, `ColumnMetadata(String name, String type)`.
- Produces:
  - `class SqlEngineException extends RuntimeException` — `SqlEngineException(String message)`, `SqlEngineException(String message, Throwable cause)`.
  - `class QueryTimeoutException extends SqlEngineException` — `QueryTimeoutException(String message)`.
  - `final class JdbcValueMapper` — `static List<ColumnMetadata> columns(ResultSetMetaData)`, `static Object toJson(Object)`.
  - `final class JdbcQueryRunner` — вложенные `interface ConnectionProvider { Connection open(String username) throws SQLException; }`, `interface StatementCustomizer { StatementCustomizer NONE; void customize(Statement, Consumer<Map<String,Object>>) throws SQLException; }`; конструктор `JdbcQueryRunner(String clusterName, ConnectionProvider, Duration queryTimeout, int batchSize, StatementCustomizer)`; `SqlEngine.ExecutionResult run(String queryId, String sql, String username, int maxRows, Consumer<Map<String,Object>> events, AtomicBoolean cancelled)`.
  - `abstract class JdbcSqlEngine implements SqlEngine` — конструктор `JdbcSqlEngine(SqlProperties.ClusterConfig, JdbcQueryRunner.StatementCustomizer)`; `protected abstract Connection openConnection(String username) throws SQLException`; `protected String metadataCatalog(String catalog)`; поле `protected final SqlProperties.ClusterConfig cluster`.
  - `SqlProperties.ClusterConfig#getJdbc(): JdbcConfig`, `#getKerberos(): KerberosConfig`; `SqlProperties.JdbcConfig` (`ssl`, `sslVerification`, `sslTruststorePath`, `sslTruststorePassword`, `serviceUser`, `queryTimeoutSeconds`, `fetchSize`, `connectTimeoutSeconds`); `SqlProperties.KerberosConfig` (`enabled`, `principal`, `keytab`, `krb5Conf`, `serviceName`, `serverPrincipal`).
  - `class QueryEventHub` — `interface Sink { boolean send(Map<String,Object> event); }`; `void open(String)`, `void publish(String, Map<String,Object>)`, `void close(String)`, `boolean subscribe(String, Sink)`, `void unsubscribe(String, Sink)`, `void evictClosedBefore(Instant)`.

- [ ] **Step 1: Write the failing tests for value mapping and the runner**

`backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/engine/jdbc/JdbcValueMapperTest.java`:

```java
package org.apache.hadoop.explorer.sql.service.engine.jdbc;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JdbcValueMapperTest {

    @Test
    void keepsJsonNativeValues() throws Exception {
        assertNull(JdbcValueMapper.toJson(null));
        assertEquals(42L, JdbcValueMapper.toJson(42L));
        assertEquals("text", JdbcValueMapper.toJson("text"));
        assertEquals(true, JdbcValueMapper.toJson(true));
    }

    @Test
    void decimalsAreRenderedWithoutPrecisionLoss() throws Exception {
        assertEquals("12345678901234567890.123", JdbcValueMapper.toJson(new BigDecimal("12345678901234567890.123")));
    }

    @Test
    void temporalValuesBecomeStrings() throws Exception {
        Timestamp ts = Timestamp.valueOf(LocalDateTime.of(2026, 11, 7, 10, 15, 30));
        assertEquals("2026-11-07 10:15:30.0", JdbcValueMapper.toJson(ts));
        assertEquals("2026-11-07T10:15:30", JdbcValueMapper.toJson(LocalDateTime.of(2026, 11, 7, 10, 15, 30)));
    }

    @Test
    void binaryIsShownAsTruncatedHex() throws Exception {
        byte[] bytes = new byte[100];
        String rendered = (String) JdbcValueMapper.toJson(bytes);
        assertTrue(rendered.startsWith("0x" + "00".repeat(64)));
        assertTrue(rendered.endsWith("(100 байт)"));
    }

    @Test
    void arraysAndMapsAreConvertedRecursively() throws Exception {
        assertEquals(List.of("a", "1.5"), JdbcValueMapper.toJson(new Object[]{"a", new BigDecimal("1.5")}));
        Map<Object, Object> map = new LinkedHashMap<>();
        map.put(1, new BigDecimal("2.50"));
        assertEquals(Map.of("1", "2.50"), JdbcValueMapper.toJson(map));
    }
}
```

`backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/engine/jdbc/JdbcQueryRunnerTest.java`:

```java
package org.apache.hadoop.explorer.sql.service.engine.jdbc;

import org.apache.hadoop.explorer.sql.dto.ColumnMetadata;
import org.apache.hadoop.explorer.sql.service.engine.QueryTimeoutException;
import org.apache.hadoop.explorer.sql.service.engine.SqlEngine;
import org.apache.hadoop.explorer.sql.service.engine.SqlEngineException;
import org.junit.jupiter.api.Test;

import java.sql.DriverManager;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JdbcQueryRunnerTest {

    private static final String URL = "jdbc:h2:mem:runner;DB_CLOSE_DELAY=-1";
    // 10^10 joined rows with a predicate H2 cannot fold: runs for minutes unless cancelled
    private static final String SLOW_QUERY =
            "SELECT COUNT(*) FROM SYSTEM_RANGE(1, 100000) a, SYSTEM_RANGE(1, 100000) b WHERE a.X + b.X < 0";

    private final List<Map<String, Object>> events = new CopyOnWriteArrayList<>();

    private JdbcQueryRunner runner(Duration timeout) {
        return new JdbcQueryRunner("h2-test", username -> DriverManager.getConnection(URL, "sa", ""),
                timeout, 1000, JdbcQueryRunner.StatementCustomizer.NONE);
    }

    @Test
    void streamsRowsInBatchesAndFinishes() {
        SqlEngine.ExecutionResult result = runner(Duration.ofMinutes(1))
                .run("q1", "SELECT X FROM SYSTEM_RANGE(1, 2500)", "analyst", 10_000, events::add, new AtomicBoolean());

        assertEquals("FINISHED", result.status());
        assertEquals(2500, result.totalRows());
        assertEquals(List.of(new ColumnMetadata("X", "bigint")), result.columns());
        assertEquals(1L, result.rows().get(0).get(0));
        List<Map<String, Object>> rowEvents = events.stream().filter(e -> "rows".equals(e.get("type"))).toList();
        assertEquals(3, rowEvents.size());
        assertEquals(2500, rowEvents.get(2).get("total_rows"));
        Map<String, Object> last = events.get(events.size() - 1);
        assertEquals("finished", last.get("type"));
        assertEquals("FINISHED", last.get("status"));
    }

    @Test
    void truncatesAtMaxRows() {
        SqlEngine.ExecutionResult result = runner(Duration.ofMinutes(1))
                .run("q2", "SELECT X FROM SYSTEM_RANGE(1, 2500)", "analyst", 1200, events::add, new AtomicBoolean());

        assertEquals(1200, result.totalRows());
        assertTrue(result.message().contains("усечен до 1200"), result.message());
    }

    @Test
    void statementWithoutResultSetFinishesWithZeroRows() {
        SqlEngine.ExecutionResult result = runner(Duration.ofMinutes(1))
                .run("q3", "CREATE TABLE IF NOT EXISTS runner_ddl (id BIGINT)", "analyst", 10, events::add, new AtomicBoolean());

        assertEquals("FINISHED", result.status());
        assertEquals(0, result.totalRows());
    }

    @Test
    void cancelStopsLongRunningQuery() throws Exception {
        AtomicBoolean cancel = new AtomicBoolean();
        CompletableFuture<SqlEngine.ExecutionResult> future = CompletableFuture.supplyAsync(() ->
                runner(Duration.ofMinutes(5)).run("q4", SLOW_QUERY, "analyst", 10, events::add, cancel));
        Thread.sleep(500);
        cancel.set(true);

        SqlEngine.ExecutionResult result = future.get(10, TimeUnit.SECONDS);
        assertEquals("CANCELLED", result.status());
    }

    @Test
    void timeoutFailsQuery() {
        QueryTimeoutException e = assertThrows(QueryTimeoutException.class, () ->
                runner(Duration.ofMillis(300)).run("q5", SLOW_QUERY, "analyst", 10, events::add, new AtomicBoolean()));
        assertTrue(e.getMessage().contains("h2-test"), e.getMessage());
    }

    @Test
    void sqlErrorBecomesSqlEngineException() {
        SqlEngineException e = assertThrows(SqlEngineException.class, () ->
                runner(Duration.ofMinutes(1)).run("q6", "SELECT * FROM missing_table", "analyst", 10, events::add, new AtomicBoolean()));
        assertTrue(e.getMessage().startsWith("h2-test: "), e.getMessage());
    }
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest='JdbcValueMapperTest,JdbcQueryRunnerTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL — `COMPILATION ERROR`, `cannot find symbol: class JdbcValueMapper` / `JdbcQueryRunner` / `QueryTimeoutException`.

- [ ] **Step 3: Implement exceptions, value mapper and runner**

`backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/SqlEngineException.java`:

```java
package org.apache.hadoop.explorer.sql.service.engine;

/** Failure reported by a real query engine (connection, authentication, SQL error). */
public class SqlEngineException extends RuntimeException {

    public SqlEngineException(String message) {
        super(message);
    }

    public SqlEngineException(String message, Throwable cause) {
        super(message, cause);
    }
}
```

`backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/QueryTimeoutException.java`:

```java
package org.apache.hadoop.explorer.sql.service.engine;

/** The query ran longer than sql.clusters[].jdbc.query-timeout-seconds and was cancelled. */
public class QueryTimeoutException extends SqlEngineException {

    public QueryTimeoutException(String message) {
        super(message);
    }
}
```

`backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/jdbc/JdbcValueMapper.java`:

```java
package org.apache.hadoop.explorer.sql.service.engine.jdbc;

import org.apache.hadoop.explorer.sql.dto.ColumnMetadata;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Array;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Struct;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Converts JDBC values into types Jackson serializes without precision loss and the result grid can render.
 */
public final class JdbcValueMapper {

    static final int MAX_BINARY_PREVIEW_BYTES = 64;

    private JdbcValueMapper() {
    }

    public static List<ColumnMetadata> columns(ResultSetMetaData metaData) throws SQLException {
        int count = metaData.getColumnCount();
        List<ColumnMetadata> columns = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            columns.add(new ColumnMetadata(metaData.getColumnLabel(i),
                    metaData.getColumnTypeName(i).toLowerCase(Locale.ROOT)));
        }
        return columns;
    }

    public static Object toJson(Object value) throws SQLException {
        if (value == null || value instanceof String || value instanceof Boolean
                || value instanceof Integer || value instanceof Long || value instanceof Short
                || value instanceof Byte || value instanceof Double || value instanceof Float) {
            return value;
        }
        if (value instanceof BigDecimal decimal) {
            return decimal.toPlainString();
        }
        if (value instanceof BigInteger integer) {
            return integer.toString();
        }
        if (value instanceof java.util.Date || value instanceof TemporalAccessor) {
            return value.toString();
        }
        if (value instanceof byte[] bytes) {
            return binaryPreview(bytes);
        }
        if (value instanceof Array array) {
            return toJson(array.getArray());
        }
        if (value instanceof Struct struct) {
            return toJson(struct.getAttributes());
        }
        if (value instanceof Object[] items) {
            List<Object> out = new ArrayList<>(items.length);
            for (Object item : items) {
                out.add(toJson(item));
            }
            return out;
        }
        if (value instanceof Collection<?> items) {
            List<Object> out = new ArrayList<>(items.size());
            for (Object item : items) {
                out.add(toJson(item));
            }
            return out;
        }
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> out = new LinkedHashMap<>();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                out.put(String.valueOf(entry.getKey()), toJson(entry.getValue()));
            }
            return out;
        }
        return value.toString();
    }

    private static String binaryPreview(byte[] bytes) {
        int shown = Math.min(bytes.length, MAX_BINARY_PREVIEW_BYTES);
        String hex = HexFormat.of().formatHex(bytes, 0, shown);
        return "0x" + hex + (bytes.length > shown ? "… (" + bytes.length + " байт)" : "");
    }
}
```

`backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/jdbc/JdbcQueryRunner.java`:

```java
package org.apache.hadoop.explorer.sql.service.engine.jdbc;

import org.apache.hadoop.explorer.sql.dto.ColumnMetadata;
import org.apache.hadoop.explorer.sql.service.engine.QueryTimeoutException;
import org.apache.hadoop.explorer.sql.service.engine.SqlEngine;
import org.apache.hadoop.explorer.sql.service.engine.SqlEngineException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Runs one SQL statement over JDBC and streams the result in the SSE contract of QueryManagerService:
 * status -> columns -> rows (batches) -> finished. Cancellation and the query timeout are enforced by a
 * watchdog calling Statement.cancel(), because a blocked execute()/next() never looks at the cancel flag.
 * CANCELLED is returned as a result (QueryManagerService publishes the terminal event), a timeout and
 * SQL errors are thrown as SqlEngineException (QueryManagerService marks the query FAILED).
 */
public final class JdbcQueryRunner {

    @FunctionalInterface
    public interface ConnectionProvider {
        Connection open(String username) throws SQLException;
    }

    @FunctionalInterface
    public interface StatementCustomizer {
        StatementCustomizer NONE = (statement, events) -> {
        };

        void customize(Statement statement, Consumer<Map<String, Object>> events) throws SQLException;
    }

    private enum StopReason { CANCELLED, TIMEOUT }

    private static final Logger log = LoggerFactory.getLogger(JdbcQueryRunner.class);
    private static final long WATCHDOG_PERIOD_MS = 200;
    private static final ScheduledExecutorService WATCHDOG = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "sql-query-watchdog");
        thread.setDaemon(true);
        return thread;
    });

    private final String clusterName;
    private final ConnectionProvider connectionProvider;
    private final Duration queryTimeout;
    private final int batchSize;
    private final StatementCustomizer customizer;

    public JdbcQueryRunner(String clusterName, ConnectionProvider connectionProvider, Duration queryTimeout,
                           int batchSize, StatementCustomizer customizer) {
        this.clusterName = clusterName;
        this.connectionProvider = connectionProvider;
        this.queryTimeout = queryTimeout;
        this.batchSize = Math.max(batchSize, 1);
        this.customizer = customizer;
    }

    public SqlEngine.ExecutionResult run(String queryId, String sql, String username, int maxRows,
                                         Consumer<Map<String, Object>> events, AtomicBoolean cancelled) {
        long startNanos = System.nanoTime();
        events.accept(Map.of("type", "status", "status", "QUEUED",
                "message", "Подключение к " + clusterName + " от имени " + username + "..."));
        if (cancelled.get()) {
            return cancelledResult(List.of(), List.of(), startNanos);
        }
        AtomicReference<StopReason> stop = new AtomicReference<>();
        List<ColumnMetadata> columns = List.of();
        List<List<Object>> rows = new ArrayList<>();
        try (Connection connection = connectionProvider.open(username);
             Statement statement = connection.createStatement()) {
            if (maxRows > 0 && maxRows < Integer.MAX_VALUE) {
                statement.setMaxRows(maxRows + 1); // the extra row tells us the result was truncated
            }
            statement.setFetchSize(batchSize);
            customizer.customize(statement, events);
            ScheduledFuture<?> watchdog = startWatchdog(statement, cancelled, startNanos, stop);
            try {
                events.accept(Map.of("type", "status", "status", "RUNNING",
                        "message", "Исполнение под учетной записью " + username + "..."));
                if (!statement.execute(sql)) {
                    return finished(events, columns, rows, false, startNanos, maxRows);
                }
                try (ResultSet resultSet = statement.getResultSet()) {
                    columns = JdbcValueMapper.columns(resultSet.getMetaData());
                    events.accept(Map.of("type", "columns", "columns", columns));
                    boolean truncated = readRows(resultSet, columns.size(), maxRows, rows, events, stop);
                    if (stop.get() != null) {
                        return stopped(stop.get(), columns, rows, startNanos);
                    }
                    return finished(events, columns, rows, truncated, startNanos, maxRows);
                }
            } finally {
                watchdog.cancel(false);
            }
        } catch (SQLException e) {
            if (stop.get() != null) {
                return stopped(stop.get(), columns, rows, startNanos);
            }
            log.warn("Query {} failed on {}: {}", queryId, clusterName, e.getMessage());
            throw new SqlEngineException(clusterName + ": " + e.getMessage(), e);
        }
    }

    private boolean readRows(ResultSet resultSet, int columnCount, int maxRows, List<List<Object>> rows,
                             Consumer<Map<String, Object>> events, AtomicReference<StopReason> stop) throws SQLException {
        List<List<Object>> batch = new ArrayList<>(batchSize);
        boolean truncated = false;
        while (stop.get() == null && resultSet.next()) {
            if (maxRows > 0 && rows.size() >= maxRows) {
                truncated = true;
                break;
            }
            List<Object> row = new ArrayList<>(columnCount);
            for (int i = 1; i <= columnCount; i++) {
                row.add(JdbcValueMapper.toJson(resultSet.getObject(i)));
            }
            List<Object> frozen = Collections.unmodifiableList(row);
            rows.add(frozen);
            batch.add(frozen);
            if (batch.size() >= batchSize) {
                emitRows(events, batch, rows.size());
                batch = new ArrayList<>(batchSize);
            }
        }
        if (!batch.isEmpty()) {
            emitRows(events, batch, rows.size());
        }
        return truncated;
    }

    private static void emitRows(Consumer<Map<String, Object>> events, List<List<Object>> batch, int total) {
        events.accept(Map.of("type", "rows", "rows", batch, "total_rows", total));
    }

    private ScheduledFuture<?> startWatchdog(Statement statement, AtomicBoolean cancelled, long startNanos,
                                             AtomicReference<StopReason> stop) {
        long deadline = startNanos + queryTimeout.toNanos();
        return WATCHDOG.scheduleWithFixedDelay(() -> {
            StopReason reason = cancelled.get() ? StopReason.CANCELLED
                    : System.nanoTime() - deadline >= 0 ? StopReason.TIMEOUT : null;
            if (reason != null && stop.compareAndSet(null, reason)) {
                // Statement.cancel() may do network I/O (Trino: DELETE on the coordinator); keep the watchdog free
                Thread.ofVirtual().name("sql-query-cancel").start(() -> cancelQuietly(statement));
            }
        }, WATCHDOG_PERIOD_MS, WATCHDOG_PERIOD_MS, TimeUnit.MILLISECONDS);
    }

    private void cancelQuietly(Statement statement) {
        try {
            statement.cancel();
        } catch (SQLException e) {
            log.debug("Statement.cancel() on {} failed: {}", clusterName, e.getMessage());
        }
    }

    private SqlEngine.ExecutionResult stopped(StopReason reason, List<ColumnMetadata> columns,
                                              List<List<Object>> rows, long startNanos) {
        if (reason == StopReason.TIMEOUT) {
            throw new QueryTimeoutException("Превышен лимит времени выполнения запроса на " + clusterName
                    + ": " + queryTimeout.toSeconds() + " с (jdbc.query-timeout-seconds)");
        }
        return cancelledResult(columns, rows, startNanos);
    }

    private SqlEngine.ExecutionResult finished(Consumer<Map<String, Object>> events, List<ColumnMetadata> columns,
                                               List<List<Object>> rows, boolean truncated, long startNanos, int maxRows) {
        double durationMs = elapsedMs(startNanos);
        String message = truncated
                ? "Запрос выполнен на кластере " + clusterName + ". Результат усечен до " + maxRows
                  + " строк (sql.max-rows-per-query)."
                : "Запрос выполнен на кластере " + clusterName + ". Получено " + rows.size() + " строк.";
        events.accept(Map.of("type", "finished", "status", "FINISHED", "total_rows", rows.size(),
                "execution_time_ms", durationMs, "message", message));
        return new SqlEngine.ExecutionResult(columns, rows, rows.size(), durationMs, "FINISHED", message);
    }

    private static SqlEngine.ExecutionResult cancelledResult(List<ColumnMetadata> columns, List<List<Object>> rows,
                                                             long startNanos) {
        return new SqlEngine.ExecutionResult(columns, rows, rows.size(), elapsedMs(startNanos), "CANCELLED",
                "Запрос отменен пользователем");
    }

    private static double elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000.0;
    }
}
```

- [ ] **Step 4: Run the tests to verify they pass**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest='JdbcValueMapperTest,JdbcQueryRunnerTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Tests run: 11, Failures: 0, Errors: 0`. Если `cancelStopsLongRunningQuery` или `timeoutFailsQuery` завершаются через `TimeoutException`/«запрос выполнился», значит H2 свернул `SLOW_QUERY`: увеличьте верхнюю границу `SYSTEM_RANGE` второй таблицы до `1000000`.

- [ ] **Step 5: Add JDBC and Kerberos settings to `SqlProperties`**

В `SqlProperties.ClusterConfig` после поля `private List<String> allowedUsers = new ArrayList<>();` (строка 68) добавить:

```java
        private JdbcConfig jdbc = new JdbcConfig();
        private KerberosConfig kerberos = new KerberosConfig();
```

После метода `setAllowedUsers` (строки 154-156) внутри `ClusterConfig` добавить:

```java

        public JdbcConfig getJdbc() {
            return jdbc;
        }

        public void setJdbc(JdbcConfig jdbc) {
            this.jdbc = jdbc;
        }

        public KerberosConfig getKerberos() {
            return kerberos;
        }

        public void setKerberos(KerberosConfig kerberos) {
            this.kerberos = kerberos;
        }
```

Перед `public static class AiConfig {` (строка 180) добавить:

```java
    /** Connection settings of a real engine (mock-storage: false). */
    public static class JdbcConfig {
        private boolean ssl = false;
        private String sslVerification = "FULL"; // Trino: FULL | CA | NONE
        private String sslTruststorePath;
        private String sslTruststorePassword;
        private String serviceUser;               // default: Kerberos principal short name, else "hadoop-explorer"
        private int queryTimeoutSeconds = 1800;
        private int fetchSize = 1000;
        private int connectTimeoutSeconds = 30;   // HiveServer2 connectTimeout

        public boolean isSsl() { return ssl; }
        public void setSsl(boolean ssl) { this.ssl = ssl; }
        public String getSslVerification() { return sslVerification; }
        public void setSslVerification(String sslVerification) { this.sslVerification = sslVerification; }
        public String getSslTruststorePath() { return sslTruststorePath; }
        public void setSslTruststorePath(String sslTruststorePath) { this.sslTruststorePath = sslTruststorePath; }
        public String getSslTruststorePassword() { return sslTruststorePassword; }
        public void setSslTruststorePassword(String sslTruststorePassword) { this.sslTruststorePassword = sslTruststorePassword; }
        public String getServiceUser() { return serviceUser; }
        public void setServiceUser(String serviceUser) { this.serviceUser = serviceUser; }
        public int getQueryTimeoutSeconds() { return queryTimeoutSeconds; }
        public void setQueryTimeoutSeconds(int queryTimeoutSeconds) { this.queryTimeoutSeconds = queryTimeoutSeconds; }
        public int getFetchSize() { return fetchSize; }
        public void setFetchSize(int fetchSize) { this.fetchSize = fetchSize; }
        public int getConnectTimeoutSeconds() { return connectTimeoutSeconds; }
        public void setConnectTimeoutSeconds(int connectTimeoutSeconds) { this.connectTimeoutSeconds = connectTimeoutSeconds; }
    }

    /** Keytab login of the service to the engine; end users are impersonated on top of it. */
    public static class KerberosConfig {
        private boolean enabled = false;
        private String principal;
        private String keytab;
        private String krb5Conf = "/etc/krb5.conf";
        private String serviceName = "trino";     // Trino: KerberosRemoteServiceName
        private String serverPrincipal;           // HiveServer2: principal=..., _HOST is replaced with host

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public String getPrincipal() { return principal; }
        public void setPrincipal(String principal) { this.principal = principal; }
        public String getKeytab() { return keytab; }
        public void setKeytab(String keytab) { this.keytab = keytab; }
        public String getKrb5Conf() { return krb5Conf; }
        public void setKrb5Conf(String krb5Conf) { this.krb5Conf = krb5Conf; }
        public String getServiceName() { return serviceName; }
        public void setServiceName(String serviceName) { this.serviceName = serviceName; }
        public String getServerPrincipal() { return serverPrincipal; }
        public void setServerPrincipal(String serverPrincipal) { this.serverPrincipal = serverPrincipal; }
    }

```

- [ ] **Step 6: Write the failing test for `JdbcSqlEngine` metadata on H2**

`backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/engine/jdbc/JdbcSqlEngineTest.java`:

```java
package org.apache.hadoop.explorer.sql.service.engine.jdbc;

import org.apache.hadoop.explorer.sql.config.SqlProperties;
import org.apache.hadoop.explorer.sql.dto.ColumnMetadata;
import org.apache.hadoop.explorer.sql.service.engine.SqlEngine;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JdbcSqlEngineTest {

    private static final String URL = "jdbc:h2:mem:engine;DB_CLOSE_DELAY=-1";

    static final class H2SqlEngine extends JdbcSqlEngine {
        H2SqlEngine(SqlProperties.ClusterConfig cluster) {
            super(cluster, JdbcQueryRunner.StatementCustomizer.NONE);
        }

        @Override
        protected Connection openConnection(String username) throws SQLException {
            return DriverManager.getConnection(URL, "sa", "");
        }
    }

    private static H2SqlEngine engine;

    @BeforeAll
    static void createSchema() throws SQLException {
        try (Connection c = DriverManager.getConnection(URL, "sa", ""); Statement s = c.createStatement()) {
            s.execute("CREATE SCHEMA IF NOT EXISTS SALES");
            s.execute("CREATE TABLE IF NOT EXISTS SALES.ORDERS (ID BIGINT, AMOUNT DECIMAL(10,2))");
            s.execute("CREATE TABLE IF NOT EXISTS SALES.ORDER_ITEMS (ID BIGINT)");
            // Matches the unescaped LIKE pattern ORDER_ITEMS ("_" = any char) but is a different table
            s.execute("CREATE TABLE IF NOT EXISTS SALES.ORDERSITEMS (ID BIGINT, NOTE VARCHAR(10))");
        }
        SqlProperties.ClusterConfig cluster = new SqlProperties.ClusterConfig();
        cluster.setId("h2");
        cluster.setName("H2 test");
        engine = new H2SqlEngine(cluster);
    }

    @Test
    void readsCatalogSchemaTableAndColumns() {
        assertTrue(engine.getCatalogs("analyst").contains("ENGINE"));
        assertTrue(engine.getSchemas("analyst", "ENGINE").contains("SALES"));
        assertEquals(java.util.List.of("ORDERS", "ORDERSITEMS", "ORDER_ITEMS"), engine.getTables("analyst", "ENGINE", "SALES"));
        assertEquals(new ColumnMetadata("ID", "bigint"), engine.getColumns("analyst", "ENGINE", "SALES", "ORDERS").get(0));
    }

    @Test
    void underscoreInTableNameIsNotAWildcard() {
        // Without escaping the pattern would also describe ORDERSITEMS (3 columns instead of 1)
        assertEquals(1, engine.getColumns("analyst", "ENGINE", "SALES", "ORDER_ITEMS").size());
    }

    @Test
    void executeDelegatesToRunner() {
        SqlEngine.ExecutionResult result = engine.execute("q1", "SELECT COUNT(*) FROM SALES.ORDERS", "analyst",
                100, e -> { }, new AtomicBoolean());
        assertEquals("FINISHED", result.status());
        assertEquals(1, result.totalRows());
    }
}
```

- [ ] **Step 7: Run it to verify it fails**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=JdbcSqlEngineTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL — `cannot find symbol: class JdbcSqlEngine`.

- [ ] **Step 8: Implement `JdbcSqlEngine`**

`backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/jdbc/JdbcSqlEngine.java`:

```java
package org.apache.hadoop.explorer.sql.service.engine.jdbc;

import org.apache.hadoop.explorer.sql.config.SqlProperties;
import org.apache.hadoop.explorer.sql.dto.ColumnMetadata;
import org.apache.hadoop.explorer.sql.service.engine.SqlEngine;
import org.apache.hadoop.explorer.sql.service.engine.SqlEngineException;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Engine over a JDBC driver: metadata through DatabaseMetaData, queries through JdbcQueryRunner.
 * One connection per call: impersonation is a connection property, so connections are per user.
 */
public abstract class JdbcSqlEngine implements SqlEngine {

    @FunctionalInterface
    private interface MetadataQuery {
        ResultSet run(DatabaseMetaData metaData) throws SQLException;
    }

    protected final SqlProperties.ClusterConfig cluster;
    private final JdbcQueryRunner runner;

    protected JdbcSqlEngine(SqlProperties.ClusterConfig cluster, JdbcQueryRunner.StatementCustomizer customizer) {
        this.cluster = cluster;
        this.runner = new JdbcQueryRunner(cluster.getName(), this::openConnection,
                Duration.ofSeconds(cluster.getJdbc().getQueryTimeoutSeconds()),
                cluster.getJdbc().getFetchSize(), customizer);
    }

    protected abstract Connection openConnection(String username) throws SQLException;

    /** Catalog argument for DatabaseMetaData calls; HiveServer2 has no catalogs and expects null. */
    protected String metadataCatalog(String catalog) {
        return catalog;
    }

    @Override
    public List<String> getCatalogs(String username) {
        return readNames(username, DatabaseMetaData::getCatalogs, "TABLE_CAT");
    }

    @Override
    public List<String> getSchemas(String username, String catalog) {
        return readNames(username, md -> md.getSchemas(metadataCatalog(catalog), null), "TABLE_SCHEM");
    }

    @Override
    public List<String> getTables(String username, String catalog, String schema) {
        return readNames(username,
                md -> md.getTables(metadataCatalog(catalog), escape(md, schema), "%", null), "TABLE_NAME");
    }

    @Override
    public List<ColumnMetadata> getColumns(String username, String catalog, String schema, String table) {
        try (Connection connection = openConnection(username)) {
            DatabaseMetaData md = connection.getMetaData();
            try (ResultSet rs = md.getColumns(metadataCatalog(catalog), escape(md, schema), escape(md, table), "%")) {
                List<ColumnMetadata> columns = new ArrayList<>();
                while (rs.next()) {
                    columns.add(new ColumnMetadata(rs.getString("COLUMN_NAME"),
                            rs.getString("TYPE_NAME").toLowerCase(Locale.ROOT)));
                }
                return columns;
            }
        } catch (SQLException e) {
            throw new SqlEngineException(cluster.getName() + ": " + e.getMessage(), e);
        }
    }

    @Override
    public ExecutionResult execute(String queryId, String query, String username, int maxRows,
                                   Consumer<Map<String, Object>> eventConsumer, AtomicBoolean cancelled) {
        return runner.run(queryId, query, username, maxRows, eventConsumer, cancelled);
    }

    private List<String> readNames(String username, MetadataQuery query, String column) {
        try (Connection connection = openConnection(username);
             ResultSet rs = query.run(connection.getMetaData())) {
            List<String> names = new ArrayList<>();
            while (rs.next()) {
                names.add(rs.getString(column));
            }
            return names;
        } catch (SQLException e) {
            throw new SqlEngineException(cluster.getName() + ": " + e.getMessage(), e);
        }
    }

    /** Escapes LIKE wildcards: "_" in schema/table names must match literally. */
    private static String escape(DatabaseMetaData md, String value) throws SQLException {
        if (value == null) {
            return null;
        }
        String escape = md.getSearchStringEscape();
        if (escape == null || escape.isEmpty()) {
            return value;
        }
        return value.replace(escape, escape + escape).replace("_", escape + "_").replace("%", escape + "%");
    }
}
```

- [ ] **Step 9: Run it to verify it passes**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=JdbcSqlEngineTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Tests run: 3, Failures: 0`.

- [ ] **Step 10: Write the failing test for `QueryEventHub`**

`backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/QueryEventHubTest.java`:

```java
package org.apache.hadoop.explorer.sql.service;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QueryEventHubTest {

    private final QueryEventHub hub = new QueryEventHub();

    @Test
    void lateSubscriberReceivesEventsPublishedBeforeSubscription() {
        hub.open("q1");
        hub.publish("q1", Map.of("type", "status", "status", "RUNNING"));
        hub.publish("q1", Map.of("type", "rows", "total_rows", 1));
        List<Map<String, Object>> received = new ArrayList<>();

        assertTrue(hub.subscribe("q1", received::add));
        hub.publish("q1", Map.of("type", "finished", "status", "FINISHED"));
        hub.close("q1");

        assertEquals(List.of("status", "rows", "finished"), received.stream().map(e -> e.get("type")).toList());
    }

    @Test
    void subscriberAfterCloseGetsReplayAndLaterEventsAreIgnored() {
        hub.open("q2");
        hub.publish("q2", Map.of("type", "finished", "status", "FINISHED"));
        hub.close("q2");
        hub.publish("q2", Map.of("type", "status", "status", "RUNNING"));
        List<Map<String, Object>> received = new ArrayList<>();

        assertTrue(hub.subscribe("q2", received::add));

        assertEquals(1, received.size());
        assertEquals("finished", received.get(0).get("type"));
    }

    @Test
    void failingSinkIsDropped() {
        hub.open("q3");
        AtomicInteger calls = new AtomicInteger();
        hub.subscribe("q3", e -> {
            calls.incrementAndGet();
            return false;
        });
        hub.publish("q3", Map.of("type", "status"));
        hub.publish("q3", Map.of("type", "status"));

        assertEquals(1, calls.get());
    }

    @Test
    void unknownQueryIsReported() {
        assertFalse(hub.subscribe("missing", e -> true));
    }

    @Test
    void evictRemovesClosedChannels() {
        hub.open("q4");
        hub.close("q4");
        hub.evictClosedBefore(Instant.now().plusSeconds(1));

        assertFalse(hub.subscribe("q4", e -> true));
    }
}
```

- [ ] **Step 11: Run it to verify it fails**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=QueryEventHubTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL — `cannot find symbol: class QueryEventHub`.

- [ ] **Step 12: Implement `QueryEventHub`**

`backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/QueryEventHub.java`:

```java
package org.apache.hadoop.explorer.sql.service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Per-query SSE fan-out with replay. The UI subscribes to /queries/{id}/stream only after
 * POST /queries/execute returned, so every subscriber first receives all events published so far.
 * Rows events reference the same lists as the cached result, the log adds only references.
 */
public class QueryEventHub {

    @FunctionalInterface
    public interface Sink {
        /** Returns false when the subscriber is gone and must be dropped. */
        boolean send(Map<String, Object> event);
    }

    private static final class Channel {
        private final ReentrantLock lock = new ReentrantLock();
        private final List<Map<String, Object>> log = new ArrayList<>();
        private final List<Sink> sinks = new ArrayList<>();
        private boolean closed;
        private volatile Instant closedAt;
    }

    private final Map<String, Channel> channels = new ConcurrentHashMap<>();

    public void open(String queryId) {
        channels.putIfAbsent(queryId, new Channel());
    }

    public void publish(String queryId, Map<String, Object> event) {
        Channel channel = channels.computeIfAbsent(queryId, id -> new Channel());
        channel.lock.lock();
        try {
            if (channel.closed) {
                return;
            }
            channel.log.add(event);
            channel.sinks.removeIf(sink -> !sink.send(event));
        } finally {
            channel.lock.unlock();
        }
    }

    /** Stops accepting events; the terminal event must be published before. */
    public void close(String queryId) {
        Channel channel = channels.computeIfAbsent(queryId, id -> new Channel());
        channel.lock.lock();
        try {
            channel.closed = true;
            channel.closedAt = Instant.now();
            channel.sinks.clear();
        } finally {
            channel.lock.unlock();
        }
    }

    /** Replays the log into the sink; returns false if the query is unknown (evicted or before a restart). */
    public boolean subscribe(String queryId, Sink sink) {
        Channel channel = channels.get(queryId);
        if (channel == null) {
            return false;
        }
        channel.lock.lock();
        try {
            for (Map<String, Object> event : channel.log) {
                if (!sink.send(event)) {
                    return true;
                }
            }
            if (!channel.closed) {
                channel.sinks.add(sink);
            }
            return true;
        } finally {
            channel.lock.unlock();
        }
    }

    public void unsubscribe(String queryId, Sink sink) {
        Channel channel = channels.get(queryId);
        if (channel == null) {
            return;
        }
        channel.lock.lock();
        try {
            channel.sinks.remove(sink);
        } finally {
            channel.lock.unlock();
        }
    }

    public void evictClosedBefore(Instant threshold) {
        channels.entrySet().removeIf(entry -> {
            Instant closedAt = entry.getValue().closedAt;
            return closedAt != null && closedAt.isBefore(threshold);
        });
    }
}
```

- [ ] **Step 13: Run it to verify it passes**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=QueryEventHubTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Tests run: 5, Failures: 0`.

- [ ] **Step 14: Switch `QueryManagerService` to `QueryEventHub` and terminal events**

Заменить содержимое `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/QueryManagerService.java` целиком:

```java
package org.apache.hadoop.explorer.sql.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.explorer.sql.config.SqlProperties;
import org.apache.hadoop.explorer.sql.dto.CachedResultResponse;
import org.apache.hadoop.explorer.sql.dto.ColumnMetadata;
import org.apache.hadoop.explorer.sql.dto.QueryHistoryItem;
import org.apache.hadoop.explorer.sql.model.QueryHistory;
import org.apache.hadoop.explorer.sql.repository.QueryHistoryRepository;
import org.apache.hadoop.explorer.sql.service.engine.SqlEngine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class QueryManagerService {

    private static final Logger log = LoggerFactory.getLogger(QueryManagerService.class);

    private final QueryHistoryRepository historyRepository;
    private final ClusterService clusterService;
    private final SqlProperties sqlProperties;
    private final ObjectMapper objectMapper;

    private final ExecutorService executor = Executors.newCachedThreadPool();

    // queryId -> cancel signal
    private final Map<String, AtomicBoolean> activeQueries = new ConcurrentHashMap<>();

    // queryId -> query progress events with replay for late subscribers
    private final QueryEventHub eventHub = new QueryEventHub();

    // username -> global notification streams
    private final Map<String, List<SseEmitter>> userEmitters = new ConcurrentHashMap<>();

    // queryId -> rows and columns kept in memory for paging
    private final Map<String, CachedResultData> resultCache = new ConcurrentHashMap<>();

    public record CachedResultData(
            List<ColumnMetadata> columns,
            List<List<Object>> rows,
            long totalRows,
            Instant createdAt
    ) {}

    public QueryManagerService(
            QueryHistoryRepository historyRepository,
            ClusterService clusterService,
            SqlProperties sqlProperties,
            ObjectMapper objectMapper
    ) {
        this.historyRepository = historyRepository;
        this.clusterService = clusterService;
        this.sqlProperties = sqlProperties;
        this.objectMapper = objectMapper;
    }

    public String submitQuery(SqlProperties.ClusterConfig cluster, String username, String queryText) {
        String queryId = UUID.randomUUID().toString();
        AtomicBoolean cancelSignal = new AtomicBoolean(false);
        activeQueries.put(queryId, cancelSignal);
        eventHub.open(queryId);

        QueryHistory history = new QueryHistory();
        history.setId(queryId);
        history.setUsername(username);
        history.setClusterId(cluster.getId());
        history.setClusterName(cluster.getName());
        history.setEngineType(cluster.getType());
        history.setQueryText(queryText);
        history.setStatus("QUEUED");
        history.setInQueue(true);
        history.setCreatedAt(Instant.now());
        historyRepository.save(history);

        executor.submit(() -> runQueryTask(queryId, cluster, username, queryText, cancelSignal));
        return queryId;
    }

    private void runQueryTask(
            String queryId,
            SqlProperties.ClusterConfig cluster,
            String username,
            String queryText,
            AtomicBoolean cancelSignal
    ) {
        try {
            updateStatus(queryId, "RUNNING", Instant.now(), null, 0.0, 0, 0.0);
            SqlEngine engine = clusterService.getEngine(cluster);

            SqlEngine.ExecutionResult result = engine.execute(
                    queryId,
                    queryText,
                    username,
                    sqlProperties.getMaxRowsPerQuery(),
                    event -> eventHub.publish(queryId, event),
                    cancelSignal
            );

            activeQueries.remove(queryId);

            if ("CANCELLED".equals(result.status())) {
                updateStatus(queryId, "CANCELLED", null, Instant.now(), result.executionTimeMs(), result.totalRows(), 0.0);
                // The UI resets the running tab only on "finished"/"error", never on a status event
                eventHub.publish(queryId, Map.of(
                        "type", "finished",
                        "status", "CANCELLED",
                        "total_rows", result.totalRows(),
                        "execution_time_ms", result.executionTimeMs(),
                        "message", "Запрос отменен пользователем"
                ));
                eventHub.close(queryId);
                notifyUser(username, Map.of("type", "QUERY_CANCELLED", "query_id", queryId));
                return;
            }

            resultCache.put(queryId, new CachedResultData(
                    result.columns(),
                    result.rows(),
                    result.totalRows(),
                    Instant.now()
            ));

            String columnsJson = objectMapper.writeValueAsString(result.columns());
            Optional<QueryHistory> opt = historyRepository.findById(queryId);
            if (opt.isPresent()) {
                QueryHistory qh = opt.get();
                qh.setStatus("FINISHED");
                qh.setRowsCount(result.totalRows());
                qh.setExecutionTimeMs(result.executionTimeMs());
                qh.setProgressPercent(100.0);
                qh.setFinishedAt(Instant.now());
                qh.setHasCachedResult(true);
                qh.setInQueue(false);
                qh.setColumnsJson(columnsJson);
                historyRepository.save(qh);
            }
            eventHub.close(queryId);

            notifyUser(username, Map.of(
                    "type", "QUERY_FINISHED",
                    "query_id", queryId,
                    "rows_count", result.totalRows(),
                    "duration_ms", result.executionTimeMs()
            ));
        } catch (Exception e) {
            String message = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
            log.error("Ошибка при выполнении запроса {}: {}", queryId, message, e);
            activeQueries.remove(queryId);
            Optional<QueryHistory> opt = historyRepository.findById(queryId);
            if (opt.isPresent()) {
                QueryHistory qh = opt.get();
                qh.setStatus("FAILED");
                qh.setErrorMessage(message);
                qh.setFinishedAt(Instant.now());
                qh.setInQueue(false);
                historyRepository.save(qh);
            }
            // "error" is read by the UI (App.svelte), "message" is kept for older clients
            eventHub.publish(queryId, Map.of("type", "error", "status", "FAILED", "message", message, "error", message));
            eventHub.close(queryId);
            notifyUser(username, Map.of("type", "QUERY_FAILED", "query_id", queryId, "error", message));
        }
    }

    private void updateStatus(String queryId, String status, Instant startedAt, Instant finishedAt, double durationMs, long rows, double progress) {
        historyRepository.findById(queryId).ifPresent(qh -> {
            qh.setStatus(status);
            if (startedAt != null) qh.setStartedAt(startedAt);
            if (finishedAt != null) qh.setFinishedAt(finishedAt);
            if (durationMs > 0) qh.setExecutionTimeMs(durationMs);
            if (rows > 0) qh.setRowsCount(rows);
            if (progress > 0) qh.setProgressPercent(progress);
            historyRepository.save(qh);
        });
    }

    public boolean cancelQuery(String queryId, String username, boolean isAdmin) {
        Optional<QueryHistory> opt = historyRepository.findById(queryId);
        if (opt.isEmpty()) return false;
        QueryHistory qh = opt.get();
        if (!isAdmin && !qh.getUsername().equals(username)) {
            return false;
        }

        AtomicBoolean cancel = activeQueries.get(queryId);
        if (cancel != null) {
            cancel.set(true);
        }
        qh.setStatus("CANCELLED");
        qh.setInQueue(false);
        qh.setFinishedAt(Instant.now());
        historyRepository.save(qh);
        return true;
    }

    public Optional<CachedResultResponse> getCachedResult(String queryId, int offset, int limit) {
        CachedResultData data = resultCache.get(queryId);
        if (data == null) {
            Optional<QueryHistory> opt = historyRepository.findById(queryId);
            if (opt.isEmpty() || !opt.get().isHasCachedResult()) {
                return Optional.empty();
            }
            List<ColumnMetadata> cols = parseColumns(opt.get().getColumnsJson());
            return Optional.of(new CachedResultResponse(queryId, cols, List.of(), (int) opt.get().getRowsCount(), offset, limit));
        }

        int total = data.rows().size();
        int fromIndex = Math.min(offset, total);
        int toIndex = Math.min(fromIndex + limit, total);
        List<List<Object>> subRows = data.rows().subList(fromIndex, toIndex);

        return Optional.of(new CachedResultResponse(queryId, data.columns(), subRows, total, offset, limit));
    }

    private List<ColumnMetadata> parseColumns(String json) {
        if (json == null || json.isBlank()) return List.of();
        try {
            return objectMapper.readValue(json, new TypeReference<List<ColumnMetadata>>() {});
        } catch (Exception e) {
            return List.of();
        }
    }

    public List<QueryHistoryItem> getUserHistory(String username, int offset, int limit) {
        int page = offset / Math.max(limit, 1);
        List<QueryHistory> entities = historyRepository.findByUsernameOrderByCreatedAtDesc(username, PageRequest.of(page, limit));
        return entities.stream().map(this::toItem).toList();
    }

    public List<QueryHistoryItem> getUserQueue(String username) {
        List<QueryHistory> entities = historyRepository.findByUsernameAndInQueueTrueOrderByCreatedAtDesc(username, PageRequest.of(0, 100));
        return entities.stream().map(this::toItem).toList();
    }

    private QueryHistoryItem toItem(QueryHistory e) {
        return new QueryHistoryItem(
                e.getId(),
                e.getClusterId(),
                e.getClusterName(),
                e.getEngineType(),
                e.getQueryText(),
                e.getStatus(),
                e.getRowsCount(),
                e.getExecutionTimeMs(),
                e.isHasCachedResult(),
                e.isInQueue(),
                e.getErrorMessage(),
                e.getCreatedAt(),
                e.getFinishedAt()
        );
    }

    public SseEmitter registerQueryStream(String queryId) {
        SseEmitter emitter = new SseEmitter(180_000L);
        QueryEventHub.Sink sink = event -> trySend(emitter, event);

        emitter.onCompletion(() -> eventHub.unsubscribe(queryId, sink));
        emitter.onTimeout(() -> eventHub.unsubscribe(queryId, sink));
        emitter.onError(e -> eventHub.unsubscribe(queryId, sink));

        if (!eventHub.subscribe(queryId, sink)) {
            // Evicted by TTL or started before a restart: only the terminal state is known
            historyRepository.findById(queryId)
                    .flatMap(this::terminalEventFromHistory)
                    .ifPresent(sink::send);
        }
        return emitter;
    }

    private Optional<Map<String, Object>> terminalEventFromHistory(QueryHistory h) {
        if (h.getStatus() == null) {
            return Optional.empty();
        }
        return switch (h.getStatus()) {
            case "FINISHED" -> Optional.of(Map.of(
                    "type", "finished",
                    "status", "FINISHED",
                    "total_rows", h.getRowsCount(),
                    "execution_time_ms", h.getExecutionTimeMs(),
                    "message", "Запрос уже завершен, результат доступен в истории"));
            case "CANCELLED" -> Optional.of(Map.of("type", "finished", "status", "CANCELLED", "message", "Запрос отменен"));
            case "FAILED" -> {
                String message = h.getErrorMessage() != null ? h.getErrorMessage() : "Запрос завершился ошибкой";
                yield Optional.of(Map.of("type", "error", "status", "FAILED", "message", message, "error", message));
            }
            default -> Optional.empty();
        };
    }

    private boolean trySend(SseEmitter emitter, Map<String, Object> event) {
        try {
            emitter.send(SseEmitter.event().data(objectMapper.writeValueAsString(event)));
            return true;
        } catch (IOException | IllegalStateException e) {
            emitter.complete();
            return false;
        }
    }

    public SseEmitter registerUserStream(String username) {
        SseEmitter emitter = new SseEmitter(300_000L);
        userEmitters.computeIfAbsent(username, k -> new CopyOnWriteArrayList<>()).add(emitter);

        emitter.onCompletion(() -> removeUserEmitter(username, emitter));
        emitter.onTimeout(() -> removeUserEmitter(username, emitter));
        emitter.onError(e -> removeUserEmitter(username, emitter));

        try {
            emitter.send(SseEmitter.event().data(Map.of("type", "CONNECTED")));
        } catch (IOException ignored) {}

        return emitter;
    }

    private void removeUserEmitter(String username, SseEmitter emitter) {
        List<SseEmitter> list = userEmitters.get(username);
        if (list != null) {
            list.remove(emitter);
            if (list.isEmpty()) userEmitters.remove(username);
        }
    }

    private void notifyUser(String username, Map<String, Object> event) {
        List<SseEmitter> list = userEmitters.get(username);
        if (list == null || list.isEmpty()) return;

        for (SseEmitter emitter : list) {
            try {
                emitter.send(SseEmitter.event().data(objectMapper.writeValueAsString(event)));
            } catch (IOException e) {
                emitter.complete();
            }
        }
    }

    @Scheduled(fixedRate = 3600000)
    public void cleanupExpiredResults() {
        Instant threshold = Instant.now().minusSeconds(sqlProperties.getResultsTtlHours() * 3600L);
        resultCache.entrySet().removeIf(entry -> entry.getValue().createdAt().isBefore(threshold));
        eventHub.evictClosedBefore(threshold);
    }
}
```

- [ ] **Step 15: Drop `CANCELLED` status events from `MockSqlEngine`**

В `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/MockSqlEngine.java` удалить две строки:

```java
            eventConsumer.accept(Map.of("type", "status", "status", "CANCELLED", "message", "Запрос отменен пользователем"));
```

(строка 134) и

```java
                eventConsumer.accept(Map.of("type", "status", "status", "CANCELLED", "message", "Запрос отменен во время выборки данных"));
```

(строка 169). Возвраты `ExecutionResult(..., "CANCELLED", ...)` оставить: терминальное событие теперь публикует `QueryManagerService`.

- [ ] **Step 16: Run the whole SQL module**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS — `SqlIntegrationTest` (6 тестов) и новые тесты (19), `Failures: 0, Errors: 0`.

- [ ] **Step 17: Document the event contract in `docs/ARCHITECTURE.md`**

В разделе «5.3 SQL Explorer» после пункта, начинающегося с «- Выполнение асинхронное: `POST /api/v1/queries/execute`», вставить пункт:

```markdown
- Поток событий запроса (`GET /api/v1/queries/{queryId}/stream`, SSE): `status` → `columns` → `rows` (пакеты по `jdbc.fetch-size` строк, поле `total_rows` — накопленное число) → терминальное событие. Терминальные события: `finished` со `status: FINISHED` или `CANCELLED` и `error` со `status: FAILED` и текстом в полях `error` и `message`. `QueryEventHub` хранит события запроса до истечения `sql.results-ttl-hours` и повторяет их каждому новому подписчику: интерфейс подписывается после ответа на `POST /execute`, и без повтора быстрый запрос завершался бы раньше подписки. После перезапуска сервиса подписчик получает только терминальное событие из `query_history`, без строк.
```

- [ ] **Step 18: Commit (только по команде пользователя)**

```bash
git add backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/SqlEngineException.java \
        backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/QueryTimeoutException.java \
        backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/jdbc \
        backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/QueryEventHub.java \
        backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/QueryManagerService.java \
        backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/MockSqlEngine.java \
        backend/sql/src/main/java/org/apache/hadoop/explorer/sql/config/SqlProperties.java \
        backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service \
        docs/ARCHITECTURE.md
git commit -m "feat(sql): add JDBC engine core with cancel/timeout watchdog and replayable query events"
```

---

### Task 2: SQL — Trino через JDBC (Kerberos, `sessionUser`, прогресс), Testcontainers, демо-стенд

**Files:**
- Modify: `backend/sql/pom.xml` (properties, dependencies)
- Create: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/jdbc/ServiceUser.java`
- Create: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/trino/TrinoConnectionFactory.java`
- Modify: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/TrinoSqlEngine.java` (полная замена)
- Create: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/controller/SqlEngineExceptionHandler.java`
- Test: `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/engine/trino/TrinoConnectionFactoryTest.java`
- Test: `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/engine/trino/TrinoSqlEngineContainerTest.java`
- Test: `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/controller/SqlEngineExceptionHandlerTest.java`
- Modify: `demo/sql/docker-compose.yaml:17,58-61`, `demo/sql/application-demo.yml` (кластер `trino-kerberized`), `demo/sql/README.md`
- Modify: `docs/CONFIGURATION.md` (раздел 5), `docs/sql-admin-guide.md` (шаг 4, раздел 5.2), `docs/sql-user-guide.md` (разделы 1 и 3), `docs/ARCHITECTURE.md` (5.3, таблица тестов), `backend/sql/README.md:23`

**Interfaces:**
- Consumes: `JdbcSqlEngine`, `JdbcQueryRunner.StatementCustomizer`, `SqlEngineException`, `SqlProperties.JdbcConfig`, `SqlProperties.KerberosConfig` (задача 1).
- Produces:
  - `final class ServiceUser` — `public static final String DEFAULT = "hadoop-explorer"`; `static String resolve(SqlProperties.ClusterConfig)`; `static String shortName(String principal)`.
  - `final class TrinoConnectionFactory` — `TrinoConnectionFactory(SqlProperties.ClusterConfig)`; `String jdbcUrl()`; `Properties connectionProperties(String username)`; `Connection open(String username) throws SQLException`.
  - `class TrinoSqlEngine extends JdbcSqlEngine` — `TrinoSqlEngine(SqlProperties.ClusterConfig)`.
  - `class SqlEngineExceptionHandler` (`@RestControllerAdvice`) — `ResponseEntity<Map<String,Object>> handle(SqlEngineException)`: HTTP 502, тело `{"detail": <message>, "status": 502}`.

- [ ] **Step 1: Add the Trino driver and Testcontainers to `backend/sql/pom.xml`**

В `<properties>` после `<project.reporting.outputEncoding>UTF-8</project.reporting.outputEncoding>` добавить:

```xml
        <trino-jdbc.version>484</trino-jdbc.version>
        <!-- Spring Boot 3.3.4 manages 1.19.8, which cannot talk to Docker Engine 29+ -->
        <testcontainers.version>2.0.5</testcontainers.version>
```

В `<dependencies>` перед блоком `<!-- Testing -->` добавить:

```xml
        <!-- Trino JDBC: fully shaded (io.trino.jdbc.$internal), Kerberos built in, no Hadoop -->
        <dependency>
            <groupId>io.trino</groupId>
            <artifactId>trino-jdbc</artifactId>
            <version>${trino-jdbc.version}</version>
        </dependency>
```

После `spring-security-test` добавить:

```xml
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>testcontainers-trino</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>testcontainers-junit-jupiter</artifactId>
            <scope>test</scope>
        </dependency>
```

Run: `JAVA_HOME=$JDK21 mvn -q dependency:tree -f backend/sql/pom.xml -Dincludes=io.trino,org.testcontainers -o || JAVA_HOME=$JDK21 mvn -q dependency:tree -f backend/sql/pom.xml -Dincludes=io.trino,org.testcontainers`
Expected: в выводе `io.trino:trino-jdbc:jar:484:compile` и `org.testcontainers:testcontainers-trino:jar:2.0.5:test`; у `trino-jdbc` нет дочерних узлов.

- [ ] **Step 2: Write the failing unit test for connection properties**

`backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/engine/trino/TrinoConnectionFactoryTest.java`:

```java
package org.apache.hadoop.explorer.sql.service.engine.trino;

import org.apache.hadoop.explorer.sql.config.SqlProperties;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class TrinoConnectionFactoryTest {

    private static SqlProperties.ClusterConfig cluster() {
        SqlProperties.ClusterConfig c = new SqlProperties.ClusterConfig();
        c.setId("trino");
        c.setName("Trino");
        c.setHost("trino-coordinator");
        c.setPort(8443);
        c.setCatalog("tpch");
        c.setSchema("sf1");
        return c;
    }

    @Test
    void urlContainsCatalogAndSchema() {
        assertEquals("jdbc:trino://trino-coordinator:8443/tpch/sf1", new TrinoConnectionFactory(cluster()).jdbcUrl());
    }

    @Test
    void urlWithoutCatalogHasNoPath() {
        SqlProperties.ClusterConfig c = cluster();
        c.setCatalog("");
        assertEquals("jdbc:trino://trino-coordinator:8443", new TrinoConnectionFactory(c).jdbcUrl());
    }

    @Test
    void impersonationSendsEndUserAsSessionUser() {
        Properties p = new TrinoConnectionFactory(cluster()).connectionProperties("analyst");
        assertEquals("hadoop-explorer", p.getProperty("user"));
        assertEquals("analyst", p.getProperty("sessionUser"));
        assertNull(p.getProperty("SSL"));
        assertNull(p.getProperty("KerberosPrincipal"));
    }

    @Test
    void disabledImpersonationRunsAsServiceUser() {
        SqlProperties.ClusterConfig c = cluster();
        c.getImpersonation().setEnabled(false);
        assertNull(new TrinoConnectionFactory(c).connectionProperties("analyst").getProperty("sessionUser"));
    }

    @Test
    void kerberosAndTlsPropertiesAreMapped() {
        SqlProperties.ClusterConfig c = cluster();
        c.getJdbc().setSsl(true);
        c.getJdbc().setSslVerification("CA");
        c.getJdbc().setSslTruststorePath("/etc/sql-explorer/trino-truststore.jks");
        c.getJdbc().setSslTruststorePassword("changeit");
        c.getKerberos().setEnabled(true);
        c.getKerberos().setPrincipal("svc_sql_explorer@COMPANY.LOCAL");
        c.getKerberos().setKeytab("/etc/security/keytabs/sql-explorer.keytab");
        c.getKerberos().setKrb5Conf("/etc/security/keytabs/krb5.conf");

        Properties p = new TrinoConnectionFactory(c).connectionProperties("analyst");

        assertEquals("svc_sql_explorer", p.getProperty("user"));
        assertEquals("analyst", p.getProperty("sessionUser"));
        assertEquals("true", p.getProperty("SSL"));
        assertEquals("CA", p.getProperty("SSLVerification"));
        assertEquals("/etc/sql-explorer/trino-truststore.jks", p.getProperty("SSLTrustStorePath"));
        assertEquals("changeit", p.getProperty("SSLTrustStorePassword"));
        assertEquals("trino", p.getProperty("KerberosRemoteServiceName"));
        assertEquals("svc_sql_explorer@COMPANY.LOCAL", p.getProperty("KerberosPrincipal"));
        assertEquals("/etc/security/keytabs/sql-explorer.keytab", p.getProperty("KerberosKeytabPath"));
        assertEquals("/etc/security/keytabs/krb5.conf", p.getProperty("KerberosConfigPath"));
        assertEquals("false", p.getProperty("KerberosUseCanonicalHostname"));
    }

    @Test
    void explicitServiceUserWins() {
        SqlProperties.ClusterConfig c = cluster();
        c.getKerberos().setEnabled(true);
        c.getKerberos().setPrincipal("svc_sql_explorer/host.company.local@COMPANY.LOCAL");
        assertEquals("svc_sql_explorer", new TrinoConnectionFactory(c).connectionProperties("analyst").getProperty("user"));

        c.getJdbc().setServiceUser("svc_bi");
        assertEquals("svc_bi", new TrinoConnectionFactory(c).connectionProperties("analyst").getProperty("user"));
    }
}
```

- [ ] **Step 3: Run it to verify it fails**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=TrinoConnectionFactoryTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL — `cannot find symbol: class TrinoConnectionFactory`.

- [ ] **Step 4: Implement `ServiceUser` and `TrinoConnectionFactory`**

`backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/jdbc/ServiceUser.java`:

```java
package org.apache.hadoop.explorer.sql.service.engine.jdbc;

import org.apache.hadoop.explorer.sql.config.SqlProperties;

/** The account the service itself authenticates as; end users are impersonated on top of it. */
public final class ServiceUser {

    public static final String DEFAULT = "hadoop-explorer";

    private ServiceUser() {
    }

    /** jdbc.service-user, else the short name of kerberos.principal, else DEFAULT. */
    public static String resolve(SqlProperties.ClusterConfig cluster) {
        String configured = cluster.getJdbc().getServiceUser();
        if (configured != null && !configured.isBlank()) {
            return configured;
        }
        SqlProperties.KerberosConfig kerberos = cluster.getKerberos();
        if (kerberos.isEnabled() && kerberos.getPrincipal() != null && !kerberos.getPrincipal().isBlank()) {
            return shortName(kerberos.getPrincipal());
        }
        return DEFAULT;
    }

    /** svc/host@REALM -> svc. Trino maps the principal the same way with user-mapping.pattern=(.*)@.* plus host stripping. */
    static String shortName(String principal) {
        int cut = principal.length();
        int slash = principal.indexOf('/');
        int at = principal.indexOf('@');
        if (slash >= 0) cut = Math.min(cut, slash);
        if (at >= 0) cut = Math.min(cut, at);
        return principal.substring(0, cut);
    }
}
```

`backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/trino/TrinoConnectionFactory.java`:

```java
package org.apache.hadoop.explorer.sql.service.engine.trino;

import io.trino.jdbc.TrinoDriver;
import org.apache.hadoop.explorer.sql.config.SqlProperties;
import org.apache.hadoop.explorer.sql.service.engine.jdbc.ServiceUser;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.SQLException;
import java.util.Properties;

/**
 * Builds Trino JDBC connections. The service authenticates as ServiceUser (Kerberos keytab when enabled),
 * the end user goes to sessionUser (X-Trino-User); Trino checks the impersonation rule
 * service user -> end user in its access control.
 */
public final class TrinoConnectionFactory {

    private final SqlProperties.ClusterConfig cluster;
    // Direct driver instance: DriverManager would also see the H2 driver and pick by URL prefix
    private final Driver driver = new TrinoDriver();

    public TrinoConnectionFactory(SqlProperties.ClusterConfig cluster) {
        this.cluster = cluster;
    }

    public String jdbcUrl() {
        StringBuilder url = new StringBuilder("jdbc:trino://").append(cluster.getHost()).append(':').append(cluster.getPort());
        if (notBlank(cluster.getCatalog())) {
            url.append('/').append(cluster.getCatalog());
            if (notBlank(cluster.getSchema())) {
                url.append('/').append(cluster.getSchema());
            }
        }
        return url.toString();
    }

    public Properties connectionProperties(String username) {
        SqlProperties.JdbcConfig jdbc = cluster.getJdbc();
        SqlProperties.KerberosConfig kerberos = cluster.getKerberos();
        Properties p = new Properties();
        p.setProperty("user", ServiceUser.resolve(cluster));
        if (cluster.getImpersonation().isEnabled()) {
            p.setProperty("sessionUser", username);
        }
        p.setProperty("source", "hadoop-explorer-sql");
        if (jdbc.isSsl()) {
            p.setProperty("SSL", "true");
            p.setProperty("SSLVerification", jdbc.getSslVerification());
            if (notBlank(jdbc.getSslTruststorePath())) {
                p.setProperty("SSLTrustStorePath", jdbc.getSslTruststorePath());
                if (jdbc.getSslTruststorePassword() != null) {
                    p.setProperty("SSLTrustStorePassword", jdbc.getSslTruststorePassword());
                }
            }
        }
        if (kerberos.isEnabled()) {
            p.setProperty("KerberosRemoteServiceName", kerberos.getServiceName());
            p.setProperty("KerberosPrincipal", kerberos.getPrincipal());
            p.setProperty("KerberosKeytabPath", kerberos.getKeytab());
            p.setProperty("KerberosConfigPath", kerberos.getKrb5Conf());
            // SPN is built from the configured host (trino/<host>@REALM), not from reverse DNS
            p.setProperty("KerberosUseCanonicalHostname", "false");
        }
        return p;
    }

    public Connection open(String username) throws SQLException {
        Connection connection = driver.connect(jdbcUrl(), connectionProperties(username));
        if (connection == null) {
            throw new SQLException("Trino JDBC driver rejected URL " + jdbcUrl());
        }
        return connection;
    }

    private static boolean notBlank(String value) {
        return value != null && !value.isBlank();
    }
}
```

- [ ] **Step 5: Run it to verify it passes**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=TrinoConnectionFactoryTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Tests run: 6, Failures: 0`.

- [ ] **Step 6: Write the failing container test against a real Trino**

`backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/engine/trino/TrinoSqlEngineContainerTest.java`:

```java
package org.apache.hadoop.explorer.sql.service.engine.trino;

import org.apache.hadoop.explorer.sql.config.SqlProperties;
import org.apache.hadoop.explorer.sql.dto.ColumnMetadata;
import org.apache.hadoop.explorer.sql.service.engine.SqlEngine;
import org.apache.hadoop.explorer.sql.service.engine.SqlEngineException;
import org.apache.hadoop.explorer.sql.service.engine.TrinoSqlEngine;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.trino.TrinoContainer;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers(disabledWithoutDocker = true)
class TrinoSqlEngineContainerTest {

    @Container
    static final TrinoContainer TRINO = new TrinoContainer("trinodb/trino:484");

    private static TrinoSqlEngine engine;

    @BeforeAll
    static void createEngine() {
        SqlProperties.ClusterConfig cluster = new SqlProperties.ClusterConfig();
        cluster.setId("trino-it");
        cluster.setName("Trino IT");
        cluster.setType("trino");
        cluster.setHost(TRINO.getHost());
        cluster.setPort(TRINO.getMappedPort(8080));
        cluster.setCatalog("tpch");
        cluster.setSchema("tiny");
        engine = new TrinoSqlEngine(cluster);
    }

    @Test
    void readsCatalogMetadata() {
        assertTrue(engine.getCatalogs("analyst").contains("tpch"));
        assertTrue(engine.getSchemas("analyst", "tpch").contains("tiny"));
        assertTrue(engine.getTables("analyst", "tpch", "tiny").contains("nation"));
        assertTrue(engine.getColumns("analyst", "tpch", "tiny", "nation").contains(new ColumnMetadata("nationkey", "bigint")));
    }

    @Test
    void runsQueryAsImpersonatedUser() {
        List<Map<String, Object>> events = new CopyOnWriteArrayList<>();
        SqlEngine.ExecutionResult result = engine.execute("q-user", "SELECT current_user", "analyst", 100, events::add, new AtomicBoolean());

        assertEquals("FINISHED", result.status());
        assertEquals(List.of(List.of("analyst")), result.rows());
        // Trino's own FINISHED state must never leak as a status event: the UI would close the stream early
        assertTrue(events.stream().filter(e -> "status".equals(e.get("type")))
                .noneMatch(e -> "FINISHED".equals(e.get("status"))));
    }

    @Test
    void streamsRowsAndTruncates() {
        SqlEngine.ExecutionResult result = engine.execute("q-rows", "SELECT nationkey, name FROM nation ORDER BY nationkey",
                "analyst", 10, e -> { }, new AtomicBoolean());

        assertEquals(10, result.totalRows());
        assertEquals(List.of("nationkey", "name"), result.columns().stream().map(ColumnMetadata::name).toList());
        assertEquals("bigint", result.columns().get(0).type());
        assertTrue(result.message().contains("усечен"), result.message());
    }

    @Test
    void cancelAbortsQueryOnCoordinator() throws Exception {
        AtomicBoolean cancel = new AtomicBoolean();
        CompletableFuture<SqlEngine.ExecutionResult> future = CompletableFuture.supplyAsync(() ->
                engine.execute("q-cancel", "SELECT count(*) FROM tpch.sf1000.lineitem", "analyst", 10, e -> { }, cancel));
        Thread.sleep(1500);
        cancel.set(true);

        assertEquals("CANCELLED", future.get(30, TimeUnit.SECONDS).status());
    }

    @Test
    void sqlErrorIsReportedWithClusterName() {
        SqlEngineException e = assertThrows(SqlEngineException.class, () ->
                engine.execute("q-err", "SELECT * FROM no_such_table", "analyst", 10, ev -> { }, new AtomicBoolean()));
        assertTrue(e.getMessage().startsWith("Trino IT: "), e.getMessage());
    }
}
```

- [ ] **Step 7: Run it to verify it fails**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=TrinoSqlEngineContainerTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL — `readsCatalogMetadata`: `tpch` не найден (текущий `TrinoSqlEngine` отдает мок-каталоги `tpch`/`analytics`, но в мок-схемах нет `tiny`), `runsQueryAsImpersonatedUser`: строки мок-генератора вместо `[[analyst]]`. Если Docker не запущен, тесты помечены как skipped — запустите Docker Desktop и повторите.

- [ ] **Step 8: Replace `TrinoSqlEngine` with the JDBC engine**

Заменить содержимое `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/TrinoSqlEngine.java` целиком:

```java
package org.apache.hadoop.explorer.sql.service.engine;

import io.trino.jdbc.TrinoStatement;
import org.apache.hadoop.explorer.sql.config.SqlProperties;
import org.apache.hadoop.explorer.sql.service.engine.jdbc.JdbcSqlEngine;
import org.apache.hadoop.explorer.sql.service.engine.trino.TrinoConnectionFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/** Trino over trino-jdbc; used when the cluster has type: trino and mock-storage: false. */
public class TrinoSqlEngine extends JdbcSqlEngine {

    private static final long PROGRESS_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final TrinoConnectionFactory connections;

    public TrinoSqlEngine(SqlProperties.ClusterConfig cluster) {
        super(cluster, TrinoSqlEngine::attachProgressMonitor);
        this.connections = new TrinoConnectionFactory(cluster);
    }

    @Override
    protected Connection openConnection(String username) throws SQLException {
        return connections.open(username);
    }

    private static void attachProgressMonitor(Statement statement, Consumer<Map<String, Object>> events) throws SQLException {
        if (!statement.isWrapperFor(TrinoStatement.class)) {
            return;
        }
        AtomicLong lastEmitNanos = new AtomicLong();
        statement.unwrap(TrinoStatement.class).setProgressMonitor(stats -> {
            long now = System.nanoTime();
            long last = lastEmitNanos.get();
            if (last != 0 && now - last < PROGRESS_INTERVAL_NANOS || !lastEmitNanos.compareAndSet(last, now)) {
                return;
            }
            // Always RUNNING: Trino's own FINISHED/FAILED would make the UI close the stream before rows arrive
            events.accept(Map.of(
                    "type", "status",
                    "status", "RUNNING",
                    "progress", stats.getProgressPercentage().orElse(0.0),
                    "message", "Trino " + stats.getQueryId() + ": " + stats.getState()
                            + ", splits " + stats.getCompletedSplits() + "/" + stats.getTotalSplits()));
        });
    }
}
```

- [ ] **Step 9: Run the container test to verify it passes**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=TrinoSqlEngineContainerTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Tests run: 5, Failures: 0, Skipped: 0` (первый запуск скачивает образ `trinodb/trino:484`). Если `runsQueryAsImpersonatedUser` вернул `[[hadoop-explorer]]`, драйвер 484 не передал `sessionUser` в `X-Trino-User`: проверьте ключ в `io/trino/jdbc/$internal/client/uri/PropertyName.class` драйвера (`unzip -p ~/.m2/repository/io/trino/trino-jdbc/484/trino-jdbc-484.jar 'io/trino/jdbc/$internal/client/uri/PropertyName.class' | strings | grep -n sessionUser`).

- [ ] **Step 10: Map engine failures to HTTP 502 — failing test**

`backend/sql/src/test/java/org/apache/hadoop/explorer/sql/controller/SqlEngineExceptionHandlerTest.java`:

```java
package org.apache.hadoop.explorer.sql.controller;

import org.apache.hadoop.explorer.sql.service.engine.SqlEngineException;
import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SqlEngineExceptionHandlerTest {

    @Test
    void engineFailureIsBadGatewayWithDetail() {
        ResponseEntity<Map<String, Object>> response = new SqlEngineExceptionHandler()
                .handle(new SqlEngineException("Trino Production: Connection refused"));

        assertEquals(502, response.getStatusCode().value());
        assertEquals("Trino Production: Connection refused", response.getBody().get("detail"));
        assertEquals(502, response.getBody().get("status"));
    }
}
```

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=SqlEngineExceptionHandlerTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL — `cannot find symbol: class SqlEngineExceptionHandler`.

- [ ] **Step 11: Implement the handler**

`backend/sql/src/main/java/org/apache/hadoop/explorer/sql/controller/SqlEngineExceptionHandler.java`:

```java
package org.apache.hadoop.explorer.sql.controller;

import org.apache.hadoop.explorer.sql.service.engine.SqlEngineException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.Map;

/** Catalog calls (/api/v1/catalog/**) reach the engine synchronously; its failure is an upstream error. */
@RestControllerAdvice
public class SqlEngineExceptionHandler {

    @ExceptionHandler(SqlEngineException.class)
    public ResponseEntity<Map<String, Object>> handle(SqlEngineException e) {
        return ResponseEntity.status(HttpStatus.BAD_GATEWAY)
                .body(Map.of("detail", e.getMessage(), "status", HttpStatus.BAD_GATEWAY.value()));
    }
}
```

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, весь модуль: `Failures: 0, Errors: 0` (`SqlIntegrationTest` работает на `mock-storage: true` и не затронут).

- [ ] **Step 12: Point the demo Trino cluster at the real coordinator**

`demo/sql/docker-compose.yaml`, сервис `sql-trino-coordinator`: заменить `image: trinodb/trino:latest` на `image: trinodb/trino:484` (версия совпадает с драйвером). В сервисе `sql-explorer` в `volumes` после строки `- demo-shared-keytabs:/etc/security/keytabs:ro` добавить:

```yaml
      # TLS certificate of the coordinator, used as truststore by trino-jdbc (SSLVerification=CA)
      - ./trino/etc/keystore.jks:/etc/sql-explorer/trino-truststore.jks:ro
```

`demo/sql/application-demo.yml`, кластер `trino-kerberized`: после блока `impersonation:` (перед `allowed-groups:`) добавить:

```yaml
      jdbc:
        ssl: true
        # Self-signed demo certificate: chain is checked against the keystore, host name is not
        ssl-verification: "CA"
        ssl-truststore-path: "/etc/sql-explorer/trino-truststore.jks"
        ssl-truststore-password: "password"   # http-server.https.keystore.key in trino/etc/config.properties
      kerberos:
        enabled: true
        principal: "svc_sql_explorer@COMPANY.LOCAL"
        keytab: "/etc/security/keytabs/sql-explorer.keytab"
        krb5-conf: "/etc/security/keytabs/krb5.conf"
        service-name: "trino"
```

- [ ] **Step 13: Verify on the demo stand**

Run:

```bash
cd demo/sql && ./start-demo.sh && cd ../..
JAR=$(mktemp)
curl -s -c "$JAR" -H 'Content-Type: application/json' -H 'X-Requested-With: XMLHttpRequest' \
  -d '{"username":"analyst_user","password":"password123"}' http://localhost:8003/api/v1/auth/login >/dev/null
QID=$(curl -s -b "$JAR" -H 'Content-Type: application/json' -H 'X-Requested-With: XMLHttpRequest' \
  -d '{"cluster_id":"trino-kerberized","query":"SELECT current_user"}' http://localhost:8003/api/v1/queries/execute | jq -r .query_id)
sleep 5
curl -s -b "$JAR" "http://localhost:8003/api/v1/queries/$QID/result" | jq -c .rows
```

Expected: `[["analyst_user"]]`. Если в `docker logs sql-explorer` есть `Access Denied: ... cannot impersonate user`, проверьте правило `impersonation` в `demo/sql/trino/etc/rules.json`; если `PKIX path building failed` — сертификат из `keystore.jks` не принят как доверенный, временно задайте `ssl-verification: "NONE"` и зафиксируйте это в `demo/sql/README.md`.

- [ ] **Step 14: Update documentation**

1. `docs/CONFIGURATION.md`, раздел 5. Абзац, начинающийся с «**Внимание.** `TrinoSqlEngine` и `HiveSqlEngine` в текущем коде не подключаются к кластерам», заменить на:

```markdown
**Внимание.** При `mock-storage: false` кластер с `type: trino` обслуживает `TrinoSqlEngine`: каталоги, схемы и запросы идут в Trino через `io.trino:trino-jdbc` 484. `HiveSqlEngine` пока делегирует все вызовы `MockSqlEngine` при любом значении `mock-storage`. При `mock-storage: true` кластер обслуживает `MockSqlEngine` с демо-каталогами `tpch` и `analytics`.
```

2. Там же, абзац «Доступ к кластеру (`ClusterService`): … в `SqlProperties` нет.» заменить на:

```markdown
Доступ к кластеру (`ClusterService`): если `allowed-users` и `allowed-groups` пусты, кластер виден всем аутентифицированным пользователям; иначе — пользователям из `allowed-users` и членам групп из `allowed-groups`. Режима только для чтения (`allow_dml_ddl`) нет: изменяющие команды ограничиваются правами пользователя на кластере.

Подключение к Trino (`mock-storage: false`). URL — `jdbc:trino://<host>:<port>/<catalog>/<schema>`. Сервис входит в Trino как служебный пользователь (свойство `user`), вошедший пользователь передается в свойстве `sessionUser` (заголовок `X-Trino-User`). Trino проверяет правило имперсонации «служебный пользователь → пользователь платформы» в своем контроле доступа (`access-control.properties`, правило `impersonation` в файле правил); без него запрос завершается ошибкой `Access Denied` [проверить на стенде: точный текст ошибки].

| Параметр | По умолчанию | Что делает | Когда менять |
|---|---|---|---|
| `mock-storage` | `false` | `true` — кластер обслуживает `MockSqlEngine`, подключения к кластеру нет | Стенды без Trino |
| `impersonation.enabled` | `true` | Передает вошедшего пользователя в `sessionUser` | `false` — все запросы выполняются от служебного пользователя |
| `impersonation.method` | `header` | Только отображается в UI и `/api/v1/clusters`; механизм имперсонации определяется `type` | — |
| `jdbc.ssl` | `false` | TLS к координатору (`SSL=true`) | Координатор слушает HTTPS; обязателен при `kerberos.enabled: true` |
| `jdbc.ssl-verification` | `FULL` | `FULL` — проверка цепочки и имени хоста, `CA` — только цепочки, `NONE` — без проверки | `CA`, если сертификат выпущен не на имя из `host` |
| `jdbc.ssl-truststore-path`, `jdbc.ssl-truststore-password` | — | Хранилище доверенных сертификатов (JKS или PKCS12) | Самоподписанный или корпоративный CA |
| `jdbc.service-user` | короткое имя `kerberos.principal`, иначе `hadoop-explorer` | Служебный пользователь (`user`) | Имя служебной учетки в Trino отличается от principal |
| `jdbc.query-timeout-seconds` | `1800` | По истечении сервис вызывает `Statement.cancel()`, запрос получает статус `FAILED` с текстом «Превышен лимит времени выполнения запроса» | Длинные отчеты |
| `jdbc.fetch-size` | `1000` | Размер пакета строк из драйвера и SSE-события `rows` | — |
| `kerberos.enabled` | `false` | Вход служебного пользователя по keytab | Trino с `http-server.authentication.type=KERBEROS` |
| `kerberos.principal`, `kerberos.keytab` | — | Principal и keytab сервиса | — |
| `kerberos.krb5-conf` | `/etc/krb5.conf` | `KerberosConfigPath` драйвера | Нестандартный путь к `krb5.conf` |
| `kerberos.service-name` | `trino` | `KerberosRemoteServiceName`: SPN координатора `<service-name>/<host>@<REALM>` | Координатор зарегистрирован под другим SPN |

Отмена (`POST /api/v1/queries/{queryId}/cancel`) вызывает `Statement.cancel()`; драйвер Trino отменяет запрос на координаторе. Предел строк `sql.max-rows-per-query` передается в `Statement.setMaxRows`; при превышении результат усекается, сообщение запроса содержит «Результат усечен до N строк».
```

3. `docs/sql-admin-guide.md`: пункт «- `TrinoSqlEngine` и `HiveSqlEngine` возвращают каталоги, схемы и результаты запросов из `MockSqlEngine`: запросы в Trino и HiveServer2 не отправляются, `host` и `port` для подключения не используются.» заменить на:

```markdown
- `TrinoSqlEngine` подключается к Trino через JDBC, если у кластера `mock-storage: false`; параметры подключения (`jdbc.*`, `kerberos.*`) описаны в [CONFIGURATION.md, раздел 5.1](CONFIGURATION.md#51-аналитические-кластеры). `HiveSqlEngine` пока возвращает каталоги, схемы и результаты из `MockSqlEngine`: запросы в HiveServer2 не отправляются.
```

В таблицу раздела «5.2 Типовые ошибки» (после строки `|---|---|---|`) добавить строки:

```markdown
| `502` от `/api/v1/catalog/...`, `detail`: `<кластер>: ... Connection refused` | Trino недоступен по `host:port` | Проверьте с узла сервиса: `curl -sk https://<host>:<port>/v1/info` |
| `Authentication using Kerberos requires SSL to be enabled` [проверить: текст в драйвере 484] | `kerberos.enabled: true` без `jdbc.ssl: true` | Включите `jdbc.ssl` и укажите порт HTTPS координатора |
| `Access Denied: ... impersonate ...` | В правилах Trino нет имперсонации служебного пользователя | Добавьте правило `impersonation` для `jdbc.service-user` или отключите `impersonation.enabled` |
| Статус `FAILED`, «Превышен лимит времени выполнения запроса» | Запрос дольше `jdbc.query-timeout-seconds` | Увеличьте лимит для кластера или оптимизируйте запрос |
```

4. `docs/sql-user-guide.md`: в диаграмме раздела 1 строку `    Gateway -->|"TrinoSqlEngine / HiveSqlEngine"| Mock["MockSqlEngine\nдемо-каталоги и результаты"]` заменить на две строки:

```
    Gateway -->|"TrinoSqlEngine, JDBC + sessionUser"| Trino["Trino"]
    Gateway -->|"HiveSqlEngine"| Mock["MockSqlEngine\nдемо-каталоги и результаты"]
```

Абзац «В текущей версии `TrinoSqlEngine` и `HiveSqlEngine` делегируют все вызовы в `MockSqlEngine`: …» заменить на «Запросы к кластерам Trino выполняются в Trino от вашего имени. `HiveSqlEngine` пока делегирует все вызовы в `MockSqlEngine`: запросы в HiveServer2 не отправляются, каталоги и результаты берутся из встроенного демо-набора. Кластеры, которые администратор пометил `mock-storage: true`, всегда показывают демо-набор.»

Абзац «Заголовок `X-Trino-User` и параметр `hive.server2.proxy.user` сервис не передает: …» заменить на «Запросы к Trino выполняются от вашего имени: сервис передает имя пользователя в заголовке `X-Trino-User`, поэтому к ним применяются политики доступа Trino (Ranger, file-based access control) для вашей учетной записи. Параметр `hive.server2.proxy.user` для Hive пока не передается.»

5. `docs/ARCHITECTURE.md`, раздел 5.3: пункт «- Движки: `ClusterService.getEngine` выбирает …» заменить на:

```markdown
- Движки: `ClusterService.getEngine` выбирает `MockSqlEngine` при `mock-storage: true` или неизвестном `type`, иначе `TrinoSqlEngine` (`type: trino`) или `HiveSqlEngine` (`type: hive`). `TrinoSqlEngine` наследует `JdbcSqlEngine`: метаданные читаются через `DatabaseMetaData` (`_` и `%` в именах экранируются), запросы выполняет `JdbcQueryRunner` (новое соединение на вызов, `Statement.setMaxRows(sql.max-rows-per-query + 1)`, сторожевой поток раз в 200 мс вызывает `Statement.cancel()` по сигналу отмены или по `jdbc.query-timeout-seconds`). Драйвер `io.trino:trino-jdbc` полностью перемещен в `io.trino.jdbc.$internal`, Kerberos выполняет сам драйвер по keytab; служебный пользователь — `user`, вошедший — `sessionUser`. Прогресс Trino (`TrinoStatement.setProgressMonitor`) отправляется не чаще раза в секунду как `status: RUNNING`. `HiveSqlEngine` пока делегирует все вызовы `MockSqlEngine`. Ошибка движка в синхронных вызовах каталога превращается в HTTP 502 (`SqlEngineExceptionHandler`).
```

В таблице раздела 11 строку `| SQL Explorer | ...` заменить, подставив число из `grep -rc "@Test" backend/sql/src/test | awk -F: '{s+=$2} END {print s}'`:

```markdown
| SQL Explorer | <N> тестов (Java 21) | MockMvc API (каталог, запросы, воркспейс, ИИ-ассистент), `JdbcQueryRunner` на H2 (пакеты строк, усечение, отмена, таймаут), `QueryEventHub` (повтор событий), `TrinoConnectionFactory`, Trino 484 в Testcontainers (метаданные, `sessionUser`, отмена на координаторе) |
```

6. `backend/sql/README.md`, строку «- Движки исполнения: REST-клиент Trino, движок Hive и `MockSqlEngine` с тестовыми каталогами `tpch` и `analytics`.» заменить на «- Движки исполнения: `TrinoSqlEngine` (JDBC, `io.trino:trino-jdbc`), `HiveSqlEngine` (пока делегирует `MockSqlEngine`) и `MockSqlEngine` с тестовыми каталогами `tpch` и `analytics` для кластеров с `mock-storage: true`. Тесты `*ContainerTest` требуют Docker и без него пропускаются.»

7. `demo/sql/README.md`: после абзаца «После запуска веб-интерфейс доступен по адресу http://localhost:8003.» добавить:

```markdown
Кластер `trino-kerberized` выполняет запросы в контейнере `trino-coordinator` (Trino 484): SQL Explorer входит по keytab `svc_sql_explorer` (`/etc/security/keytabs/sql-explorer.keytab`) через HTTPS-порт `8443` и передает вошедшего пользователя в `sessionUser`. Проверка: под `analyst_user` выполните `SELECT current_user` — результат `analyst_user`. Hive-кластеры стенда пока обслуживает `MockSqlEngine`.
```

- [ ] **Step 15: Commit (только по команде пользователя)**

```bash
git add backend/sql/pom.xml \
        backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/jdbc/ServiceUser.java \
        backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/trino \
        backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/TrinoSqlEngine.java \
        backend/sql/src/main/java/org/apache/hadoop/explorer/sql/controller/SqlEngineExceptionHandler.java \
        backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/engine/trino \
        backend/sql/src/test/java/org/apache/hadoop/explorer/sql/controller \
        backend/sql/README.md demo/sql docs/CONFIGURATION.md docs/sql-admin-guide.md docs/sql-user-guide.md docs/ARCHITECTURE.md
git commit -m "feat(sql): run Trino queries over trino-jdbc with Kerberos and sessionUser impersonation"
```

---

### Task 3: SQL — Hive через HiveServer2 (Kyuubi shaded JDBC, `hive.server2.proxy.user`), Testcontainers, демо-стенд

**Files:**
- Modify: `backend/sql/pom.xml` (properties, dependencies)
- Create: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/hive/HiveConnectionFactory.java`
- Modify: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/HiveSqlEngine.java` (полная замена)
- Test: `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/LoggingBindingTest.java`
- Test: `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/engine/hive/HiveConnectionFactoryTest.java`
- Test: `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/engine/hive/HiveSqlEngineContainerTest.java`
- Modify: `demo/sql/application-demo.yml` (кластеры `hive-kerberized-de`, `hive-demo-analytics`, `hive-archive-analytics`), `demo/sql/README.md`
- Modify: `docs/CONFIGURATION.md` (раздел 5), `docs/sql-admin-guide.md`, `docs/sql-user-guide.md`, `docs/ARCHITECTURE.md`, `backend/sql/README.md`

**Interfaces:**
- Consumes: `JdbcSqlEngine`, `ServiceUser.resolve(ClusterConfig)`, `SqlEngineException`, `SqlProperties.KerberosConfig#getServerPrincipal()`, `SqlProperties.JdbcConfig#getConnectTimeoutSeconds()`.
- Produces:
  - `final class HiveConnectionFactory` — `HiveConnectionFactory(SqlProperties.ClusterConfig)`; `String jdbcUrl(String username)`; `Properties connectionProperties()`; `Connection open(String username) throws SQLException`.
  - `class HiveSqlEngine extends JdbcSqlEngine` — `HiveSqlEngine(SqlProperties.ClusterConfig)`; `getCatalogs` всегда `["default"]`.

- [ ] **Step 1: Write the logging guard test**

`backend/sql/src/test/java/org/apache/hadoop/explorer/sql/LoggingBindingTest.java`:

```java
package org.apache.hadoop.explorer.sql;

import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * kyuubi-hive-jdbc-shaded bundles unrelocated SLF4J 1.7 API classes. If they win on the classpath over
 * slf4j-api 2.x from Spring Boot, logback is not bound and the whole service logs into NOP.
 */
class LoggingBindingTest {

    @Test
    void slf4jApiComesFromSlf4jJarAndIsBoundToLogback() {
        String location = LoggerFactory.class.getProtectionDomain().getCodeSource().getLocation().toString();
        assertTrue(location.contains("slf4j-api"), "org.slf4j.LoggerFactory loaded from " + location);
        assertEquals("ch.qos.logback.classic.LoggerContext", LoggerFactory.getILoggerFactory().getClass().getName());
    }
}
```

- [ ] **Step 2: Add the Kyuubi driver and run the guard test**

В `backend/sql/pom.xml`, `<properties>`, добавить `<kyuubi-jdbc.version>1.12.0</kyuubi-jdbc.version>`. В `<dependencies>` после `trino-jdbc` добавить:

```xml
        <!-- HiveServer2 JDBC: Kyuubi fork of hive-jdbc, shaded, Kerberos keytab login without Hadoop -->
        <dependency>
            <groupId>org.apache.kyuubi</groupId>
            <artifactId>kyuubi-hive-jdbc-shaded</artifactId>
            <version>${kyuubi-jdbc.version}</version>
        </dependency>
```

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=LoggingBindingTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS или FAIL с сообщением `org.slf4j.LoggerFactory loaded from .../kyuubi-hive-jdbc-shaded-1.12.0.jar` — зависит от порядка classpath, который строит Maven. Следующий шаг делает порядок явным в обоих случаях.

- [ ] **Step 3: Pin `slf4j-api` ahead of the driver**

В `backend/sql/pom.xml` непосредственно перед зависимостью `kyuubi-hive-jdbc-shaded` добавить (версию задает BOM Spring Boot):

```xml
        <!-- Must precede kyuubi-hive-jdbc-shaded: the driver jar carries SLF4J 1.7 API classes (LoggingBindingTest) -->
        <dependency>
            <groupId>org.slf4j</groupId>
            <artifactId>slf4j-api</artifactId>
        </dependency>
```

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=LoggingBindingTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Tests run: 1, Failures: 0`.

- [ ] **Step 4: Write the failing test for the Hive URL**

`backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/engine/hive/HiveConnectionFactoryTest.java`:

```java
package org.apache.hadoop.explorer.sql.service.engine.hive;

import org.apache.hadoop.explorer.sql.config.SqlProperties;
import org.apache.hadoop.explorer.sql.service.engine.SqlEngineException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class HiveConnectionFactoryTest {

    private static SqlProperties.ClusterConfig cluster() {
        SqlProperties.ClusterConfig c = new SqlProperties.ClusterConfig();
        c.setId("hive");
        c.setName("Hive");
        c.setType("hive");
        c.setHost("hive-server");
        c.setPort(10000);
        c.setSchema("demo_db");
        return c;
    }

    @Test
    void plainUrlWithProxyUser() {
        assertEquals("jdbc:hive2://hive-server:10000/demo_db;connectTimeout=30000;hive.server2.proxy.user=analyst",
                new HiveConnectionFactory(cluster()).jdbcUrl("analyst"));
    }

    @Test
    void kerberosUrlReplacesHostInServerPrincipal() {
        SqlProperties.ClusterConfig c = cluster();
        c.getKerberos().setEnabled(true);
        c.getKerberos().setPrincipal("svc_sql_explorer@COMPANY.LOCAL");
        c.getKerberos().setKeytab("/etc/security/keytabs/sql-explorer.keytab");
        c.getKerberos().setServerPrincipal("hive/_HOST@COMPANY.LOCAL");

        assertEquals("jdbc:hive2://hive-server:10000/demo_db"
                        + ";principal=hive/hive-server@COMPANY.LOCAL"
                        + ";kyuubiClientPrincipal=svc_sql_explorer@COMPANY.LOCAL"
                        + ";kyuubiClientKeytab=/etc/security/keytabs/sql-explorer.keytab"
                        + ";connectTimeout=30000;hive.server2.proxy.user=analyst",
                new HiveConnectionFactory(c).jdbcUrl("analyst"));
    }

    @Test
    void kerberosWithoutServerPrincipalIsAConfigurationError() {
        SqlProperties.ClusterConfig c = cluster();
        c.getKerberos().setEnabled(true);
        c.getKerberos().setPrincipal("svc_sql_explorer@COMPANY.LOCAL");
        c.getKerberos().setKeytab("/k.keytab");

        assertThrows(SqlEngineException.class, () -> new HiveConnectionFactory(c).jdbcUrl("analyst"));
    }

    @Test
    void disabledImpersonationOmitsProxyUser() {
        SqlProperties.ClusterConfig c = cluster();
        c.getImpersonation().setEnabled(false);
        assertEquals("jdbc:hive2://hive-server:10000/demo_db;connectTimeout=30000", new HiveConnectionFactory(c).jdbcUrl("analyst"));
    }

    @Test
    void usernameCannotInjectUrlParameters() {
        // ';' would start a new session variable, e.g. a different proxy user
        assertThrows(SqlEngineException.class,
                () -> new HiveConnectionFactory(cluster()).jdbcUrl("analyst;hive.server2.proxy.user=hive"));
    }

    @Test
    void serviceUserIsSentAsJdbcUser() {
        assertEquals("hadoop-explorer", new HiveConnectionFactory(cluster()).connectionProperties().getProperty("user"));
    }
}
```

- [ ] **Step 5: Run it to verify it fails**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=HiveConnectionFactoryTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL — `cannot find symbol: class HiveConnectionFactory`.

- [ ] **Step 6: Implement `HiveConnectionFactory`**

`backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/hive/HiveConnectionFactory.java`:

```java
package org.apache.hadoop.explorer.sql.service.engine.hive;

import org.apache.hadoop.explorer.sql.config.SqlProperties;
import org.apache.hadoop.explorer.sql.service.engine.SqlEngineException;
import org.apache.hadoop.explorer.sql.service.engine.jdbc.ServiceUser;
import org.apache.kyuubi.jdbc.KyuubiHiveDriver;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.SQLException;
import java.util.Properties;
import java.util.regex.Pattern;

/**
 * Builds HiveServer2 connections with the Kyuubi JDBC driver. The service logs in with its keytab
 * (kyuubiClientPrincipal/kyuubiClientKeytab), the end user goes to hive.server2.proxy.user; HiveServer2
 * allows it when hadoop.proxyuser.<service>.hosts/groups permit the service account.
 */
public final class HiveConnectionFactory {

    // The user name is pasted into the URL: ';' or '=' would add session variables
    private static final Pattern SAFE_USER = Pattern.compile("[A-Za-z0-9._@-]+");

    private final SqlProperties.ClusterConfig cluster;
    private final Driver driver = new KyuubiHiveDriver();

    public HiveConnectionFactory(SqlProperties.ClusterConfig cluster) {
        this.cluster = cluster;
    }

    public String jdbcUrl(String username) {
        boolean impersonate = cluster.getImpersonation().isEnabled();
        if (impersonate && (username == null || !SAFE_USER.matcher(username).matches())) {
            throw new SqlEngineException(cluster.getName() + ": имя пользователя '" + username
                    + "' недопустимо для hive.server2.proxy.user");
        }
        String database = cluster.getSchema() == null || cluster.getSchema().isBlank() ? "default" : cluster.getSchema();
        StringBuilder url = new StringBuilder("jdbc:hive2://")
                .append(cluster.getHost()).append(':').append(cluster.getPort()).append('/').append(database);
        SqlProperties.KerberosConfig kerberos = cluster.getKerberos();
        if (kerberos.isEnabled()) {
            url.append(";principal=").append(serverPrincipal());
            url.append(";kyuubiClientPrincipal=").append(kerberos.getPrincipal());
            url.append(";kyuubiClientKeytab=").append(kerberos.getKeytab());
        }
        url.append(";connectTimeout=").append(cluster.getJdbc().getConnectTimeoutSeconds() * 1000L);
        if (impersonate) {
            url.append(";hive.server2.proxy.user=").append(username);
        }
        return url.toString();
    }

    public Properties connectionProperties() {
        Properties p = new Properties();
        p.setProperty("user", ServiceUser.resolve(cluster));
        return p;
    }

    public Connection open(String username) throws SQLException {
        Connection connection = driver.connect(jdbcUrl(username), connectionProperties());
        if (connection == null) {
            throw new SQLException("Kyuubi Hive JDBC driver rejected URL for " + cluster.getName());
        }
        return connection;
    }

    private String serverPrincipal() {
        String principal = cluster.getKerberos().getServerPrincipal();
        if (principal == null || principal.isBlank()) {
            throw new SqlEngineException(cluster.getName()
                    + ": при kerberos.enabled=true нужен kerberos.server-principal (например hive/_HOST@REALM)");
        }
        return principal.replace("_HOST", cluster.getHost());
    }
}
```

- [ ] **Step 7: Run it to verify it passes**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=HiveConnectionFactoryTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Tests run: 6, Failures: 0`.

- [ ] **Step 8: Write the failing container test against HiveServer2 4.0.0**

`backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/engine/hive/HiveSqlEngineContainerTest.java`:

```java
package org.apache.hadoop.explorer.sql.service.engine.hive;

import org.apache.hadoop.explorer.sql.config.SqlProperties;
import org.apache.hadoop.explorer.sql.dto.ColumnMetadata;
import org.apache.hadoop.explorer.sql.service.engine.HiveSqlEngine;
import org.apache.hadoop.explorer.sql.service.engine.SqlEngine;
import org.apache.hadoop.explorer.sql.service.engine.SqlEngineException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers(disabledWithoutDocker = true)
class HiveSqlEngineContainerTest {

    // HiveServer2 with an embedded Derby metastore and NONE authentication: hive.server2.proxy.user is
    // substituted without a proxyuser check. SessionStateUserAuthenticator makes current_user() return
    // the session (proxy) user even with doAs disabled.
    @Container
    static final GenericContainer<?> HIVE = new GenericContainer<>(DockerImageName.parse("apache/hive:4.0.0"))
            .withEnv("SERVICE_NAME", "hiveserver2")
            .withEnv("SERVICE_OPTS", "-Dhive.server2.enable.doAs=false"
                    + " -Dhive.security.authenticator.manager=org.apache.hadoop.hive.ql.security.SessionStateUserAuthenticator")
            .withExposedPorts(10000)
            .waitingFor(Wait.forListeningPort().withStartupTimeout(Duration.ofMinutes(4)));

    private static HiveSqlEngine engine;

    @BeforeAll
    static void createEngine() throws InterruptedException {
        SqlProperties.ClusterConfig cluster = new SqlProperties.ClusterConfig();
        cluster.setId("hive-it");
        cluster.setName("Hive IT");
        cluster.setType("hive");
        cluster.setHost(HIVE.getHost());
        cluster.setPort(HIVE.getMappedPort(10000));
        cluster.setCatalog("default");
        cluster.setSchema("default");
        engine = new HiveSqlEngine(cluster);
        awaitHiveServer2();
    }

    // The port opens before HiveServer2 accepts sessions
    private static void awaitHiveServer2() throws InterruptedException {
        SqlEngineException last = null;
        for (int attempt = 0; attempt < 60; attempt++) {
            try {
                engine.getSchemas("analyst", "default");
                return;
            } catch (SqlEngineException e) {
                last = e;
                Thread.sleep(2000);
            }
        }
        throw last;
    }

    @Test
    void catalogsListHasSingleDefaultEntry() {
        assertEquals(List.of("default"), engine.getCatalogs("analyst"));
        assertTrue(engine.getSchemas("analyst", "default").contains("default"));
    }

    @Test
    void runsQueryAsProxyUser() {
        SqlEngine.ExecutionResult result = engine.execute("h-user", "SELECT current_user()", "analyst", 10, e -> { }, new AtomicBoolean());

        assertEquals("FINISHED", result.status());
        assertEquals(List.of(List.of("analyst")), result.rows());
    }

    @Test
    void readsTablesAndColumnsOfCreatedTable() {
        engine.execute("h-ddl", "CREATE TABLE IF NOT EXISTS it_orders (id BIGINT, amount DECIMAL(10,2))",
                "analyst", 10, e -> { }, new AtomicBoolean());

        assertTrue(engine.getTables("analyst", "default", "default").contains("it_orders"));
        assertEquals(List.of("id", "amount"),
                engine.getColumns("analyst", "default", "default", "it_orders").stream().map(ColumnMetadata::name).toList());
    }
}
```

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=HiveSqlEngineContainerTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL — `catalogsListHasSingleDefaultEntry` проходит (заглушка тоже отдает `default`), `runsQueryAsProxyUser` падает: строки мок-генератора вместо `[[analyst]]`.

- [ ] **Step 9: Replace `HiveSqlEngine` with the JDBC engine**

Заменить содержимое `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/HiveSqlEngine.java` целиком:

```java
package org.apache.hadoop.explorer.sql.service.engine;

import org.apache.hadoop.explorer.sql.config.SqlProperties;
import org.apache.hadoop.explorer.sql.service.engine.hive.HiveConnectionFactory;
import org.apache.hadoop.explorer.sql.service.engine.jdbc.JdbcQueryRunner;
import org.apache.hadoop.explorer.sql.service.engine.jdbc.JdbcSqlEngine;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;

/** HiveServer2 over the Kyuubi JDBC driver; used when the cluster has type: hive and mock-storage: false. */
public class HiveSqlEngine extends JdbcSqlEngine {

    private final HiveConnectionFactory connections;

    public HiveSqlEngine(SqlProperties.ClusterConfig cluster) {
        super(cluster, JdbcQueryRunner.StatementCustomizer.NONE);
        this.connections = new HiveConnectionFactory(cluster);
    }

    @Override
    protected Connection openConnection(String username) throws SQLException {
        return connections.open(username);
    }

    /** HiveServer2 has no catalogs; the UI tree needs one root entry. */
    @Override
    public List<String> getCatalogs(String username) {
        return List.of("default");
    }

    @Override
    protected String metadataCatalog(String catalog) {
        return null;
    }
}
```

- [ ] **Step 10: Run the container test and the module**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=HiveSqlEngineContainerTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Tests run: 3, Failures: 0, Skipped: 0`. Если `runsQueryAsProxyUser` вернул `[[hive]]`, уберите `-Dhive.server2.enable.doAs=false` из `SERVICE_OPTS` (с `doAs=true` сессия выполняется под UGI прокси-пользователя) и повторите.

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Failures: 0, Errors: 0`.

- [ ] **Step 11: Check classpath order in the fat jar**

Run:

```bash
JAVA_HOME=$JDK21 mvn -q -DskipTests package -pl backend/sql -am
unzip -p backend/sql/target/sql-explorer-java-1.0.0.jar BOOT-INF/classpath.idx | grep -n -e 'slf4j-api' -e 'kyuubi-hive-jdbc'
```

Expected: строка `slf4j-api-2.0.*.jar` имеет меньший номер, чем `kyuubi-hive-jdbc-shaded-1.12.0.jar`. Если наоборот — Spring Boot сохранил другой порядок: перенесите зависимость `slf4j-api` в начало `<dependencies>` и повторите.

- [ ] **Step 12: Configure the demo Hive clusters**

`demo/sql/application-demo.yml`: в каждый из кластеров `hive-kerberized-de`, `hive-demo-analytics`, `hive-archive-analytics` после блока `impersonation:` добавить:

```yaml
      kerberos:
        enabled: true
        principal: "svc_sql_explorer@COMPANY.LOCAL"
        keytab: "/etc/security/keytabs/sql-explorer.keytab"
        # _HOST -> host: hive/hive-server@..., hive/hive-server-2@... (principals of demo/infra/kdc)
        server-principal: "hive/_HOST@COMPANY.LOCAL"
```

Krb5 для драйвера Kyuubi берется из JVM-параметра `-Djava.security.krb5.conf`, он уже задан в `demo/sql/docker-compose.yaml` (`JAVA_TOOL_OPTIONS`). `hadoop.proxyuser.svc_sql_explorer.*` уже разрешены в `demo/sql/hive/core-site.xml:41-49` и `core-site-cluster2.xml`.

- [ ] **Step 13: Verify on the demo stand**

Run (после `./start-demo.sh` и входа из шага 13 задачи 2, `JAR` с cookie):

```bash
QID=$(curl -s -b "$JAR" -H 'Content-Type: application/json' -H 'X-Requested-With: XMLHttpRequest' \
  -d '{"cluster_id":"hive-demo-analytics","query":"SELECT current_user()"}' http://localhost:8003/api/v1/queries/execute | jq -r .query_id)
sleep 15
curl -s -b "$JAR" "http://localhost:8003/api/v1/queries/$QID/result" | jq -c .rows
```

Expected: `[["analyst_user"]]` [проверить на стенде: `current_user()` при `hive.server2.enable.doAs=false` в `demo/sql/hive/hive-site.xml:82-84` может вернуть `hive`; тогда проверку выполнять по `docker logs hive-server-1 | grep -i "proxy user"`]. Ошибка `Failed to validate proxy privilege of svc_sql_explorer for analyst_user` означает, что HiveServer2 не видит `hadoop.proxyuser.svc_sql_explorer.*`.

- [ ] **Step 14: Update documentation**

1. `docs/CONFIGURATION.md`, раздел 5: абзац «**Внимание.** При `mock-storage: false` кластер с `type: trino` обслуживает …» (из задачи 2) заменить на:

```markdown
**Внимание.** При `mock-storage: false` кластер обслуживает реальный движок: `type: trino` — `TrinoSqlEngine` (`io.trino:trino-jdbc` 484), `type: hive` — `HiveSqlEngine` (`org.apache.kyuubi:kyuubi-hive-jdbc-shaded` 1.12.0, протокол HiveServer2). При `mock-storage: true` или другом `type` кластер обслуживает `MockSqlEngine` с демо-каталогами `tpch` и `analytics`.
```

После таблицы параметров Trino добавить:

```markdown
Подключение к HiveServer2 (`type: hive`, `mock-storage: false`). URL — `jdbc:hive2://<host>:<port>/<schema>`; транспорт `binary`, TLS и режим `http` к HiveServer2 не поддерживаются. Вошедший пользователь передается в `hive.server2.proxy.user`; HiveServer2 разрешает это, если в `core-site.xml` кластера заданы `hadoop.proxyuser.<служебный пользователь>.hosts` и `.groups`. Каталогов в HiveServer2 нет: дерево показывает один корень `default`.

| Параметр | По умолчанию | Что делает | Когда менять |
|---|---|---|---|
| `kerberos.enabled`, `kerberos.principal`, `kerberos.keytab` | `false`, —, — | Вход служебного пользователя по keytab (`kyuubiClientPrincipal`, `kyuubiClientKeytab`) | HiveServer2 с `hive.server2.authentication=KERBEROS` |
| `kerberos.server-principal` | — | Principal HiveServer2 (`principal=`), `_HOST` заменяется на `host` | Обязателен при `kerberos.enabled: true` |
| `jdbc.connect-timeout-seconds` | `30` | Таймаут подключения (`connectTimeout`) | Медленная сеть до HiveServer2 |
| `jdbc.service-user` | короткое имя `kerberos.principal`, иначе `hadoop-explorer` | Пользователь подключения при аутентификации `NONE` | — |
| `jdbc.query-timeout-seconds`, `jdbc.fetch-size` | `1800`, `1000` | Как для Trino | — |
| `impersonation.enabled` | `true` | Передает `hive.server2.proxy.user` | `false` — все запросы от служебного пользователя |

Путь к `krb5.conf` драйвер Kyuubi берет из JVM-параметра `-Djava.security.krb5.conf`, а не из `kerberos.krb5-conf`. Имя пользователя подставляется в URL, поэтому имена с символами вне `[A-Za-z0-9._@-]` отклоняются ошибкой до подключения.
```

2. `docs/sql-admin-guide.md`: пункт из задачи 2 «- `TrinoSqlEngine` подключается к Trino через JDBC …» заменить на:

```markdown
- При `mock-storage: false` `TrinoSqlEngine` и `HiveSqlEngine` подключаются к кластерам через JDBC; параметры (`jdbc.*`, `kerberos.*`) описаны в [CONFIGURATION.md, раздел 5.1](CONFIGURATION.md#51-аналитические-кластеры). Hadoop-клиент сервису не нужен: Kerberos выполняют JDBC-драйверы по keytab.
```

В таблицу «5.2 Типовые ошибки» добавить:

```markdown
| `Failed to validate proxy privilege of <svc> for <user>` | HiveServer2 не разрешает служебному пользователю имперсонацию | Добавьте `hadoop.proxyuser.<svc>.hosts` и `hadoop.proxyuser.<svc>.groups` в `core-site.xml` HiveServer2 и перезапустите его |
| `имя пользователя '...' недопустимо для hive.server2.proxy.user` | В имени пользователя есть символы вне `[A-Za-z0-9._@-]` | Используйте учетную запись без таких символов или отключите `impersonation.enabled` для кластера |
| `GSS initiate failed` при подключении к Hive | Неверный `kerberos.server-principal` или нет билета у keytab | Сверьте principal HiveServer2 (`hive.server2.authentication.kerberos.principal`) и проверьте keytab: `klist -kt <keytab>` |
```

3. `docs/sql-user-guide.md`: строки диаграммы из задачи 2 заменить на

```
    Gateway -->|"TrinoSqlEngine, JDBC + sessionUser"| Trino["Trino"]
    Gateway -->|"HiveSqlEngine, JDBC + hive.server2.proxy.user"| Hive["HiveServer2"]
```

Абзац «Запросы к кластерам Trino выполняются в Trino от вашего имени. …» заменить на «Запросы выполняются в Trino и HiveServer2 от вашего имени. Кластеры, которые администратор пометил `mock-storage: true`, показывают встроенный демо-набор каталогов и результатов.» Абзац «Запросы к Trino выполняются от вашего имени: …» заменить на «Запросы выполняются от вашего имени: для Trino сервис передает имя пользователя в заголовке `X-Trino-User`, для Hive — в параметре сессии `hive.server2.proxy.user`. К запросам применяются политики доступа кластера (Ranger, file-based access control) для вашей учетной записи.»

4. `docs/ARCHITECTURE.md`, раздел 5.3: в пункте «- Движки: …» фразу «`HiveSqlEngine` пока делегирует все вызовы `MockSqlEngine`.» заменить на «`HiveSqlEngine` использует shaded-драйвер Kyuubi (`org.apache.kyuubi:kyuubi-hive-jdbc-shaded`, протокол HiveServer2): keytab-вход `kyuubiClientPrincipal`/`kyuubiClientKeytab`, вошедший пользователь — `hive.server2.proxy.user`, `getCatalogs` всегда `["default"]`. Драйвер содержит неперемещенные классы SLF4J 1.7, поэтому `slf4j-api` объявлен в `pom.xml` раньше драйвера, а `LoggingBindingTest` проверяет привязку к logback.» Строку таблицы тестов SQL дополнить: «, `HiveConnectionFactory`, HiveServer2 4.0.0 в Testcontainers (`hive.server2.proxy.user`, метаданные), `LoggingBindingTest`» и обновить число тестов.

5. `backend/sql/README.md`: строку движков заменить на «- Движки исполнения: `TrinoSqlEngine` (`io.trino:trino-jdbc`), `HiveSqlEngine` (`org.apache.kyuubi:kyuubi-hive-jdbc-shaded`) и `MockSqlEngine` с тестовыми каталогами `tpch` и `analytics` для кластеров с `mock-storage: true`. Тесты `*ContainerTest` требуют Docker и без него пропускаются.»

6. `demo/sql/README.md`: предложение «Hive-кластеры стенда пока обслуживает `MockSqlEngine`.» заменить на «Hive-кластеры выполняют запросы в `hive-server-1` и `hive-server-2` (Hive 4.0.0) через Kerberos с `hive.server2.proxy.user`.»

- [ ] **Step 15: Commit (только по команде пользователя)**

```bash
git add backend/sql/pom.xml \
        backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/hive \
        backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/engine/HiveSqlEngine.java \
        backend/sql/src/test/java/org/apache/hadoop/explorer/sql/LoggingBindingTest.java \
        backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/engine/hive \
        backend/sql/README.md demo/sql docs/CONFIGURATION.md docs/sql-admin-guide.md docs/sql-user-guide.md docs/ARCHITECTURE.md
git commit -m "feat(sql): run Hive queries over HiveServer2 with the Kyuubi JDBC driver and proxy user"
```

---

### Task 4: Стартер — событие `UserLoggedOutEvent` при выходе

**Files:**
- Create: `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/auth/UserLoggedOutEvent.java`
- Modify: `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/api/AuthController.java:21-27,48-55`
- Modify: `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/autoconfigure/CommonSecurityAutoConfiguration.java:123-127`
- Test: `backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/CommonSecurityIntegrationTest.java`

**Interfaces:**
- Consumes: `AuthService#getCurrentUser(HttpServletRequest): Optional<UserSession>`, `AuthService#logout(HttpServletRequest, HttpServletResponse)`.
- Produces: `public record UserLoggedOutEvent(String username)` — публикуется через `ApplicationEventPublisher` после успешного `POST /api/v1/auth/logout`, если пользователь был определен; конструктор `AuthController(AuthService, ApplicationEventPublisher)`.

`AuthController` создается только в `CommonSecurityAutoConfiguration.authController` (поиск `new AuthController` по `backend/` других мест не находит), поэтому смена конструктора не затрагивает YARN, HDFS и Replicator.

- [ ] **Step 1: Write the failing test**

В `CommonSecurityIntegrationTest` добавить аннотацию класса `@RecordApplicationEvents` (`org.springframework.test.context.event.RecordApplicationEvents`), поле и тест:

```java
    @Autowired
    private org.springframework.test.context.event.ApplicationEvents applicationEvents;

    @Test
    @DisplayName("Logout публикует UserLoggedOutEvent с именем вышедшего пользователя")
    void logoutPublishesUserLoggedOutEvent() throws Exception {
        LoginRequest loginRequest = new LoginRequest("admin", "any-password");
        MvcResult loginResult = mockMvc.perform(post("/api/v1/auth/login")
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(loginRequest)))
            .andExpect(status().isOk())
            .andReturn();
        Cookie authCookie = loginResult.getResponse().getCookie("access_token");

        mockMvc.perform(post("/api/v1/auth/logout")
                .cookie(authCookie)
                .header("X-Requested-With", "XMLHttpRequest"))
            .andExpect(status().isOk());

        assertEquals(java.util.List.of("admin"), applicationEvents
            .stream(org.apache.hadoop.explorer.common.auth.UserLoggedOutEvent.class)
            .map(org.apache.hadoop.explorer.common.auth.UserLoggedOutEvent::username)
            .toList());
    }
```

- [ ] **Step 2: Run it to verify it fails**

Run: `JAVA_HOME=$JDK21 mvn -q test -f backend/common-security-starter/pom.xml -Dtest=CommonSecurityIntegrationTest`
Expected: FAIL — `cannot find symbol: class UserLoggedOutEvent`.

- [ ] **Step 3: Implement the event and publish it**

`backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/auth/UserLoggedOutEvent.java`:

```java
package org.apache.hadoop.explorer.common.auth;

/**
 * Published after POST /api/v1/auth/logout for the user whose token was revoked.
 * Services release per-user resources on it (Spark Explorer closes Livy sessions).
 */
public record UserLoggedOutEvent(String username) {
}
```

`AuthController`: добавить импорты `org.apache.hadoop.explorer.common.auth.UserLoggedOutEvent` и `org.springframework.context.ApplicationEventPublisher`; поле и конструктор заменить на:

```java
    private final AuthService authService;
    private final ApplicationEventPublisher eventPublisher;

    public AuthController(AuthService authService, ApplicationEventPublisher eventPublisher) {
        this.authService = authService;
        this.eventPublisher = eventPublisher;
    }
```

Метод `logout` заменить на:

```java
    @PostMapping("/logout")
    public ResponseEntity<Map<String, Object>> logout(
        HttpServletRequest httpRequest,
        HttpServletResponse httpResponse
    ) {
        // Resolve the user before the token is revoked
        String username = authService.getCurrentUser(httpRequest).map(UserSession::username).orElse(null);
        authService.logout(httpRequest, httpResponse);
        if (username != null) {
            eventPublisher.publishEvent(new UserLoggedOutEvent(username));
        }
        return ResponseEntity.ok(Map.of("success", true, "message", "Сессия завершена"));
    }
```

`CommonSecurityAutoConfiguration`, бин `authController` заменить на:

```java
    @Bean
    @ConditionalOnMissingBean
    public AuthController authController(AuthService authService,
                                         org.springframework.context.ApplicationEventPublisher eventPublisher) {
        return new AuthController(authService, eventPublisher);
    }
```

- [ ] **Step 4: Run starter tests and install the starter**

Run: `make test-security-starter`
Expected: PASS, все тесты стартера, `Failures: 0`.

Run: `JAVA_HOME=$JDK21 mvn -q install -DskipTests -f backend/common-security-starter/pom.xml`
Expected: без ошибок; `make test-sql` и `make test-spark` теперь видят новый стартер.

- [ ] **Step 5: Commit (только по команде пользователя)**

```bash
git add backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/auth/UserLoggedOutEvent.java \
        backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/api/AuthController.java \
        backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/autoconfigure/CommonSecurityAutoConfiguration.java \
        backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/CommonSecurityIntegrationTest.java
git commit -m "feat(security): publish UserLoggedOutEvent after logout"
```

---

### Task 5: Spark — интерфейс `SparkEngine`, реестр движков, честные статусы `FAILED`/`CANCELLED`

Сейчас: `SparkSessionManager` вызывает `livyClient.getMockEngine().executeCode(...)` при любом `mock-storage` (`SparkSessionManager.java:174`), `getResult` для закэшированного результата всегда отвечает `status: "FINISHED"` (`SparkSessionManager.java:250-252`), даже если выполнение отменено, а при исключении в `runExecutionTask` (`SparkSessionManager.java:213-226`) SSE-подписчик ничего не получает и UI ждет опроса. Поведение для пользователя в этой задаче не меняется, кроме этих двух исправлений.

**Files:**
- Create: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/SparkEngine.java`
- Create: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/SparkEngineRegistry.java`
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/MockSparkEngine.java:12,56-80`
- Delete: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/LivyClient.java`
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/SparkSessionManager.java` (полная замена)
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/SparkCatalogService.java:5,15-20,29,41,53`
- Test: `backend/spark/src/test/java/org/apache/hadoop/explorer/spark/SparkExecutionFailureTest.java`

**Interfaces:**
- Consumes: `CreateSessionRequest`, `ColumnMetadata` (spark dto), `ClusterService#findCluster(String)`.
- Produces:
  - `interface SparkEngine` — `record SessionHandle(int livySessionId, String appId, String state)`; `record ExecutionResult(List<ColumnMetadata> columns, List<List<Object>> rows, long totalRows, String logs, double executionTimeMs, String status, String errorMessage)`; `SessionHandle createSession(String username, CreateSessionRequest request)`; `SessionHandle refreshSession(int livySessionId)`; `void deleteSession(int livySessionId)`; `ExecutionResult execute(int livySessionId, String executionId, String code, String language, String username, Consumer<Map<String,Object>> eventConsumer, AtomicBoolean cancelSignal)`; `default boolean remote()` (`true`; `MockSparkEngine` — `false`).
  - `@Component class SparkEngineRegistry` — `SparkEngine forCluster(SparkProperties.SparkClusterConfig)`; `MockSparkEngine mock()`.
  - `SparkSessionManager.CachedExecutionResult` получает первым полем `String status`.
  - Терминальное SSE-событие при исключении: `{"type":"finished","status":"FAILED","error":<msg>,"logs":"","execution_time_ms":0.0}`.

- [ ] **Step 1: Write the failing test**

`backend/spark/src/test/java/org/apache/hadoop/explorer/spark/SparkExecutionFailureTest.java`:

```java
package org.apache.hadoop.explorer.spark;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.explorer.spark.dto.CreateSessionRequest;
import org.apache.hadoop.explorer.spark.dto.ExecuteCodeRequest;
import org.apache.hadoop.explorer.spark.service.engine.SparkEngine;
import org.apache.hadoop.explorer.spark.service.engine.SparkEngineRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.http.MediaType;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
class SparkExecutionFailureTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @SpyBean
    private SparkEngineRegistry engines;

    /** Engine with a scripted outcome: either throws or returns the given result. */
    private record ScriptedEngine(SparkEngine.ExecutionResult result, RuntimeException failure) implements SparkEngine {
        @Override
        public SessionHandle createSession(String username, CreateSessionRequest request) {
            return new SessionHandle(1, null, "idle");
        }

        @Override
        public SessionHandle refreshSession(int livySessionId) {
            return new SessionHandle(livySessionId, null, "idle");
        }

        @Override
        public void deleteSession(int livySessionId) {
        }

        @Override
        public ExecutionResult execute(int livySessionId, String executionId, String code, String language, String username,
                                       Consumer<Map<String, Object>> eventConsumer, AtomicBoolean cancelSignal) {
            if (failure != null) {
                throw failure;
            }
            return result;
        }
    }

    @Test
    @WithMockUser(username = "data_engineer", roles = {"USER"})
    void engineFailureMarksExecutionFailed() throws Exception {
        doReturn(new ScriptedEngine(null, new IllegalStateException("Livy недоступен"))).when(engines).forCluster(any());

        String executionId = execute(createSession());

        JsonNode result = awaitTerminalResult(executionId);
        assertEquals("FAILED", result.path("status").asText());
        assertEquals("Livy недоступен", result.path("error_message").asText());
    }

    @Test
    @WithMockUser(username = "data_engineer", roles = {"USER"})
    void cancelledResultIsNotReportedAsFinished() throws Exception {
        SparkEngine.ExecutionResult cancelled = new SparkEngine.ExecutionResult(List.of(), List.of(), 0, "", 1.0, "CANCELLED", "Отменено");
        doReturn(new ScriptedEngine(cancelled, null)).when(engines).forCluster(any());

        String executionId = execute(createSession());

        assertEquals("CANCELLED", awaitTerminalResult(executionId).path("status").asText());
    }

    private String createSession() throws Exception {
        CreateSessionRequest request = new CreateSessionRequest("prod-analytics", "spark-3.5.1", "hive-prod",
                "root.analytics", "small", "pyspark", "py310", null, null, List.of(), List.of(), List.of(), Map.of());
        String body = mockMvc.perform(post("/api/v1/sessions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        return objectMapper.readTree(body).path("id").asText();
    }

    private String execute(String sessionId) throws Exception {
        String body = mockMvc.perform(post("/api/v1/statements/execute")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new ExecuteCodeRequest(sessionId, "spark.range(1)", "pyspark"))))
                .andExpect(status().isOk())
                .andReturn().getResponse().getContentAsString();
        return objectMapper.readTree(body).path("execution_id").asText();
    }

    private JsonNode awaitTerminalResult(String executionId) throws Exception {
        JsonNode result = null;
        for (int attempt = 0; attempt < 50; attempt++) {
            String body = mockMvc.perform(get("/api/v1/statements/" + executionId + "/result"))
                    .andReturn().getResponse().getContentAsString();
            result = objectMapper.readTree(body);
            String state = result.path("status").asText();
            if (!state.equals("QUEUED") && !state.equals("RUNNING")) {
                return result;
            }
            Thread.sleep(100);
        }
        return result;
    }
}
```

- [ ] **Step 2: Run it to verify it fails**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dtest=SparkExecutionFailureTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL — `COMPILATION ERROR`, `cannot find symbol: class SparkEngine` / `SparkEngineRegistry`.

- [ ] **Step 3: Create the engine interface and the registry**

`backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/SparkEngine.java`:

```java
package org.apache.hadoop.explorer.spark.service.engine;

import org.apache.hadoop.explorer.spark.dto.ColumnMetadata;
import org.apache.hadoop.explorer.spark.dto.CreateSessionRequest;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/** Spark execution backend of one cluster: Apache Livy or the in-process emulator. */
public interface SparkEngine {

    /** state uses the values of spark_sessions.status: starting, idle, busy, dead, killed. */
    record SessionHandle(int livySessionId, String appId, String state) {}

    record ExecutionResult(
            List<ColumnMetadata> columns,
            List<List<Object>> rows,
            long totalRows,
            String logs,
            double executionTimeMs,
            String status,
            String errorMessage
    ) {}

    SessionHandle createSession(String username, CreateSessionRequest request);

    SessionHandle refreshSession(int livySessionId);

    void deleteSession(int livySessionId);

    /**
     * Runs code and streams status/log events; the terminal "finished" event is sent by the engine.
     * Infrastructure failures are thrown; a failed user program is returned with status FAILED.
     */
    ExecutionResult execute(int livySessionId, String executionId, String code, String language, String username,
                            Consumer<Map<String, Object>> eventConsumer, AtomicBoolean cancelSignal);

    /** false for the emulator: its session state lives only in the spark_sessions row. */
    default boolean remote() {
        return true;
    }
}
```

`backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/SparkEngineRegistry.java`:

```java
package org.apache.hadoop.explorer.spark.service.engine;

import org.apache.hadoop.explorer.spark.config.SparkProperties;
import org.springframework.stereotype.Component;

/** Picks the engine of a cluster: the emulator for mock-storage: true (Livy follows in a later change). */
@Component
public class SparkEngineRegistry {

    private final MockSparkEngine mockEngine = new MockSparkEngine();

    public SparkEngine forCluster(SparkProperties.SparkClusterConfig cluster) {
        return mockEngine;
    }

    public MockSparkEngine mock() {
        return mockEngine;
    }
}
```

- [ ] **Step 4: Make `MockSparkEngine` implement `SparkEngine`**

В `MockSparkEngine.java`:
- объявление класса заменить на `public class MockSparkEngine implements SparkEngine {`;
- в импорты добавить `import org.apache.hadoop.explorer.spark.dto.CreateSessionRequest;`;
- удалить вложенный `public record ExecutionResult(...) {}` (строки 56-64): тип `ExecutionResult` теперь наследуется из `SparkEngine`;
- после статического блока добавить поле `private final Random random = new Random();` и методы:

```java
    @Override
    public SessionHandle createSession(String username, CreateSessionRequest request) {
        int livyId = random.nextInt(9000) + 1000;
        String appId = "application_1694000000_" + (random.nextInt(8999) + 1000);
        return new SessionHandle(livyId, appId, "idle");
    }

    @Override
    public SessionHandle refreshSession(int livySessionId) {
        return new SessionHandle(livySessionId, null, "idle");
    }

    @Override
    public void deleteSession(int livySessionId) {
        // nothing to release: the emulator keeps no per-session state
    }

    @Override
    public boolean remote() {
        return false;
    }
```

- сигнатуру `public ExecutionResult executeCode(String executionId, String code, String language, String username, Consumer<Map<String, Object>> eventConsumer, AtomicBoolean cancelSignal)` заменить на:

```java
    @Override
    public ExecutionResult execute(
            int livySessionId,
            String executionId,
            String code,
            String language,
            String username,
            Consumer<Map<String, Object>> eventConsumer,
            AtomicBoolean cancelSignal
    ) {
```

Тело метода не меняется.

- [ ] **Step 5: Delete the fake `LivyClient` and switch the catalog service**

```bash
git rm backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/LivyClient.java
```

В `SparkCatalogService.java`: импорт `org.apache.hadoop.explorer.spark.service.engine.LivyClient` заменить на `org.apache.hadoop.explorer.spark.service.engine.SparkEngineRegistry`; поле и конструктор заменить на:

```java
    private final SparkEngineRegistry engines;
    private final Map<String, Object> cache = new ConcurrentHashMap<>();

    public SparkCatalogService(SparkEngineRegistry engines) {
        this.engines = engines;
    }
```

Три вызова `livyClient.getMockEngine()` заменить на `engines.mock()`.

- [ ] **Step 6: Replace `SparkSessionManager`**

Заменить содержимое `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/SparkSessionManager.java` целиком:

```java
package org.apache.hadoop.explorer.spark.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.explorer.spark.config.SparkProperties;
import org.apache.hadoop.explorer.spark.dto.*;
import org.apache.hadoop.explorer.spark.model.SparkExecutionHistory;
import org.apache.hadoop.explorer.spark.model.SparkSessionRecord;
import org.apache.hadoop.explorer.spark.repository.SparkExecutionHistoryRepository;
import org.apache.hadoop.explorer.spark.repository.SparkSessionRepository;
import org.apache.hadoop.explorer.spark.service.engine.SparkEngine;
import org.apache.hadoop.explorer.spark.service.engine.SparkEngineRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class SparkSessionManager {

    private static final Logger log = LoggerFactory.getLogger(SparkSessionManager.class);
    private static final Set<String> TERMINAL_SESSION_STATES = Set.of("dead", "killed");

    private final SparkSessionRepository sessionRepository;
    private final SparkExecutionHistoryRepository historyRepository;
    private final SparkEngineRegistry engines;
    private final ClusterService clusterService;
    private final SparkProperties sparkProperties;
    private final ObjectMapper objectMapper;

    private final ExecutorService executor = Executors.newCachedThreadPool();

    // executionId -> cancelSignal
    private final Map<String, AtomicBoolean> activeExecutions = new ConcurrentHashMap<>();

    // executionId -> List<SseEmitter>
    private final Map<String, List<SseEmitter>> executionEmitters = new ConcurrentHashMap<>();

    // executionId -> CachedExecutionResult
    private final Map<String, CachedExecutionResult> resultCache = new ConcurrentHashMap<>();

    public record CachedExecutionResult(
            String status,
            List<ColumnMetadata> columns,
            List<List<Object>> rows,
            long totalRows,
            String logs,
            String errorMessage,
            double executionTimeMs,
            Instant createdAt
    ) {}

    public SparkSessionManager(
            SparkSessionRepository sessionRepository,
            SparkExecutionHistoryRepository historyRepository,
            SparkEngineRegistry engines,
            ClusterService clusterService,
            SparkProperties sparkProperties,
            ObjectMapper objectMapper
    ) {
        this.sessionRepository = sessionRepository;
        this.historyRepository = historyRepository;
        this.engines = engines;
        this.clusterService = clusterService;
        this.sparkProperties = sparkProperties;
        this.objectMapper = objectMapper;
    }

    public List<SessionResponse> getActiveSessions(String username) {
        return sessionRepository.findByUsernameAndStatusNotInOrderByCreatedAtDesc(username, List.of("dead", "killed"))
                .stream()
                .map(this::toResponse)
                .toList();
    }

    public SessionResponse createSession(SparkProperties.SparkClusterConfig cluster, String username, CreateSessionRequest req) {
        String sessionId = UUID.randomUUID().toString();
        String kind = req.kind() != null ? req.kind() : "pyspark";
        SparkEngine.SessionHandle handle = engines.forCluster(cluster).createSession(username, req);

        SparkSessionRecord record = new SparkSessionRecord();
        record.setId(sessionId);
        record.setUsername(username);
        record.setClusterId(cluster.getId());
        record.setSparkVersionId(req.sparkVersionId());
        record.setPythonEnvId(req.pythonEnvId());
        record.setCustomPythonArchive(req.customPythonArchive());
        record.setCustomPythonPath(req.customPythonPath());
        record.setMetastoreId(req.metastoreId());
        record.setYarnQueue(req.yarnQueue());
        record.setResourceProfile(req.resourceProfile());
        record.setKind(kind);
        record.setLivySessionId(handle.livySessionId());
        record.setYarnApplicationId(handle.appId());
        // A real Livy session starts as "starting"; the UI polls GET /api/v1/sessions until it is idle
        record.setStatus(handle.state());
        record.setCreatedAt(Instant.now());
        record.setLastActivityAt(Instant.now());

        try {
            if (req.packages() != null) record.setPackagesJson(objectMapper.writeValueAsString(req.packages()));
            if (req.jars() != null) record.setJarsJson(objectMapper.writeValueAsString(req.jars()));
            if (req.pyFiles() != null) record.setPyFilesJson(objectMapper.writeValueAsString(req.pyFiles()));
            if (req.sparkConf() != null) record.setSparkConfJson(objectMapper.writeValueAsString(req.sparkConf()));
        } catch (Exception ignored) {}

        SparkSessionRecord saved = sessionRepository.save(record);
        return toResponse(saved);
    }

    public Optional<SessionResponse> getSession(String sessionId, String username) {
        return sessionRepository.findByIdAndUsername(sessionId, username).map(this::toResponse);
    }

    public boolean stopSession(String sessionId, String username, boolean isAdmin) {
        Optional<SparkSessionRecord> opt = sessionRepository.findById(sessionId);
        if (opt.isEmpty()) return false;
        SparkSessionRecord rec = opt.get();
        if (!isAdmin && !rec.getUsername().equals(username)) return false;

        rec.setStatus("killed");
        rec.setStoppedAt(Instant.now());
        sessionRepository.save(rec);
        return true;
    }

    public String submitCode(String sessionId, String code, String language, String username) {
        SparkSessionRecord session = sessionRepository.findById(sessionId)
                .orElseThrow(() -> new IllegalArgumentException("Сессия не найдена: " + sessionId));

        if (!session.getUsername().equals(username)) {
            throw new SecurityException("Доступ к чужой сессии Spark запрещен");
        }
        if (TERMINAL_SESSION_STATES.contains(session.getStatus())) {
            throw new IllegalArgumentException("Сессия " + sessionId + " завершена (" + session.getStatus() + "), запустите новую");
        }
        SparkProperties.SparkClusterConfig cluster = clusterService.findCluster(session.getClusterId())
                .orElseThrow(() -> new IllegalArgumentException("Кластер сессии не найден: " + session.getClusterId()));

        String executionId = UUID.randomUUID().toString();
        AtomicBoolean cancelSignal = new AtomicBoolean(false);
        activeExecutions.put(executionId, cancelSignal);

        SparkExecutionHistory history = new SparkExecutionHistory();
        history.setId(executionId);
        history.setSessionId(sessionId);
        history.setUsername(username);
        history.setClusterId(session.getClusterId());
        history.setLanguage(language != null ? language : session.getKind());
        history.setCode(code);
        history.setStatus("QUEUED");
        history.setCreatedAt(Instant.now());
        historyRepository.save(history);

        session.setLastActivityAt(Instant.now());
        session.setStatus("busy");
        sessionRepository.save(session);

        int livySessionId = session.getLivySessionId() != null ? session.getLivySessionId() : 0;
        String effectiveLanguage = language != null ? language : session.getKind();
        executor.submit(() -> runExecutionTask(executionId, cluster, sessionId, livySessionId, code, effectiveLanguage, username, cancelSignal));
        return executionId;
    }

    private void runExecutionTask(
            String executionId,
            SparkProperties.SparkClusterConfig cluster,
            String sessionId,
            int livySessionId,
            String code,
            String language,
            String username,
            AtomicBoolean cancelSignal
    ) {
        try {
            historyRepository.findById(executionId).ifPresent(h -> {
                h.setStatus("RUNNING");
                h.setStartedAt(Instant.now());
                historyRepository.save(h);
            });

            SparkEngine.ExecutionResult result = engines.forCluster(cluster).execute(
                    livySessionId,
                    executionId,
                    code,
                    language,
                    username,
                    event -> broadcastExecutionEvent(executionId, event),
                    cancelSignal
            );

            activeExecutions.remove(executionId);

            resultCache.put(executionId, new CachedExecutionResult(
                    result.status(),
                    result.columns(),
                    result.rows(),
                    result.totalRows(),
                    result.logs(),
                    result.errorMessage(),
                    result.executionTimeMs(),
                    Instant.now()
            ));

            String columnsJson = objectMapper.writeValueAsString(result.columns());
            historyRepository.findById(executionId).ifPresent(h -> {
                h.setStatus(result.status());
                h.setRowsCount(result.totalRows());
                h.setExecutionTimeMs(result.executionTimeMs());
                h.setColumnsJson(columnsJson);
                h.setLogs(result.logs());
                h.setErrorMessage(result.errorMessage());
                h.setHasCachedResult(true);
                h.setFinishedAt(Instant.now());
                historyRepository.save(h);
            });

            sessionRepository.findById(sessionId).ifPresent(s -> {
                s.setStatus("idle");
                s.setLastActivityAt(Instant.now());
                sessionRepository.save(s);
            });
        } catch (Exception e) {
            String message = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
            log.error("Ошибка исполнения кода {}: {}", executionId, message, e);
            activeExecutions.remove(executionId);
            historyRepository.findById(executionId).ifPresent(h -> {
                h.setStatus("FAILED");
                h.setErrorMessage(message);
                h.setFinishedAt(Instant.now());
                historyRepository.save(h);
            });
            sessionRepository.findById(sessionId).ifPresent(s -> {
                s.setStatus("idle");
                sessionRepository.save(s);
            });
            // The UI finishes the run on a "finished" event and reads the text from "error"
            broadcastExecutionEvent(executionId, Map.of(
                    "type", "finished",
                    "status", "FAILED",
                    "error", message,
                    "logs", "",
                    "execution_time_ms", 0.0
            ));
        }
    }

    public boolean cancelExecution(String executionId, String username, boolean isAdmin) {
        Optional<SparkExecutionHistory> opt = historyRepository.findById(executionId);
        if (opt.isEmpty()) return false;
        SparkExecutionHistory h = opt.get();
        if (!isAdmin && !h.getUsername().equals(username)) return false;

        AtomicBoolean cancel = activeExecutions.get(executionId);
        if (cancel != null) cancel.set(true);

        h.setStatus("CANCELLED");
        h.setFinishedAt(Instant.now());
        historyRepository.save(h);
        return true;
    }

    public Optional<StatementResultResponse> getResult(String executionId, int offset, int limit) {
        CachedExecutionResult data = resultCache.get(executionId);
        if (data != null) {
            int total = data.rows().size();
            int fromIdx = Math.min(offset, total);
            int toIdx = Math.min(fromIdx + limit, total);
            return Optional.of(new StatementResultResponse(
                    executionId,
                    data.status(),
                    data.columns(),
                    data.rows().subList(fromIdx, toIdx),
                    total,
                    offset,
                    limit,
                    data.logs(),
                    data.errorMessage(),
                    data.executionTimeMs()
            ));
        }

        return historyRepository.findById(executionId).map(h -> {
            List<ColumnMetadata> cols = parseColumns(h.getColumnsJson());
            return new StatementResultResponse(
                    executionId,
                    h.getStatus(),
                    cols,
                    List.of(),
                    (int) h.getRowsCount(),
                    offset,
                    limit,
                    h.getLogs(),
                    h.getErrorMessage(),
                    h.getExecutionTimeMs()
            );
        });
    }

    private List<ColumnMetadata> parseColumns(String json) {
        if (json == null || json.isBlank()) return List.of();
        try {
            return objectMapper.readValue(json, new TypeReference<List<ColumnMetadata>>() {});
        } catch (Exception e) {
            return List.of();
        }
    }

    public List<HistoryItemResponse> getUserHistory(String username, int limit) {
        return historyRepository.findByUsernameOrderByCreatedAtDesc(username, PageRequest.of(0, limit))
                .stream()
                .map(h -> new HistoryItemResponse(
                        h.getId(),
                        h.getSessionId(),
                        h.getClusterId(),
                        h.getLanguage(),
                        h.getCode(),
                        h.getStatus(),
                        h.getRowsCount(),
                        h.getExecutionTimeMs(),
                        h.getErrorMessage(),
                        h.isHasCachedResult(),
                        h.getCreatedAt(),
                        h.getFinishedAt()
                )).toList();
    }

    public SseEmitter registerStream(String executionId) {
        SseEmitter emitter = new SseEmitter(180_000L);
        executionEmitters.computeIfAbsent(executionId, k -> new CopyOnWriteArrayList<>()).add(emitter);

        emitter.onCompletion(() -> removeEmitter(executionId, emitter));
        emitter.onTimeout(() -> removeEmitter(executionId, emitter));
        emitter.onError(e -> removeEmitter(executionId, emitter));

        // The task may already be over when the UI subscribes
        historyRepository.findById(executionId).ifPresent(h -> {
            if ("FINISHED".equals(h.getStatus()) || "FAILED".equals(h.getStatus()) || "CANCELLED".equals(h.getStatus())) {
                try {
                    emitter.send(SseEmitter.event().data(objectMapper.writeValueAsString(Map.of(
                            "type", "finished",
                            "status", h.getStatus(),
                            "total_rows", h.getRowsCount(),
                            "execution_time_ms", h.getExecutionTimeMs(),
                            "logs", h.getLogs() != null ? h.getLogs() : "",
                            "error", h.getErrorMessage() != null ? h.getErrorMessage() : ""
                    ))));
                } catch (IOException ignored) {}
            }
        });

        return emitter;
    }

    private void removeEmitter(String executionId, SseEmitter emitter) {
        List<SseEmitter> list = executionEmitters.get(executionId);
        if (list != null) {
            list.remove(emitter);
            if (list.isEmpty()) executionEmitters.remove(executionId);
        }
    }

    private void broadcastExecutionEvent(String executionId, Map<String, Object> event) {
        List<SseEmitter> list = executionEmitters.get(executionId);
        if (list == null || list.isEmpty()) return;

        for (SseEmitter emitter : list) {
            try {
                emitter.send(SseEmitter.event().data(objectMapper.writeValueAsString(event)));
            } catch (IOException e) {
                emitter.complete();
            }
        }
    }

    private SessionResponse toResponse(SparkSessionRecord r) {
        return new SessionResponse(
                r.getId(),
                r.getClusterId(),
                r.getSparkVersionId(),
                r.getPythonEnvId(),
                r.getCustomPythonArchive(),
                r.getCustomPythonPath(),
                r.getMetastoreId(),
                r.getYarnQueue(),
                r.getResourceProfile(),
                r.getKind(),
                r.getStatus(),
                r.getYarnApplicationId(),
                r.getCreatedAt() != null ? r.getCreatedAt().toString() : null,
                r.getLastActivityAt() != null ? r.getLastActivityAt().toString() : null
        );
    }

    @Scheduled(fixedRate = 60000)
    public void cleanupIdleSessions() {
        Instant threshold = Instant.now().minusSeconds(sparkProperties.getSessionTtlMinutes() * 60L);
        for (SparkSessionRecord s : sessionRepository.findAll()) {
            if ("idle".equalsIgnoreCase(s.getStatus()) && s.getLastActivityAt().isBefore(threshold)) {
                log.info("Завершение неактивной сессии Spark: {}", s.getId());
                s.setStatus("killed");
                s.setStoppedAt(Instant.now());
                sessionRepository.save(s);
            }
        }
    }
}
```

- [ ] **Step 7: Run the new test and the Spark module**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dtest=SparkExecutionFailureTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Tests run: 2, Failures: 0`.

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS — `SparkIntegrationTest` (6 тестов) и `SparkExecutionFailureTest` (2), `Failures: 0`.

- [ ] **Step 8: Commit (только по команде пользователя)**

```bash
git add backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service \
        backend/spark/src/test/java/org/apache/hadoop/explorer/spark/SparkExecutionFailureTest.java
git commit -m "refactor(spark): introduce SparkEngine and engine registry, report FAILED and CANCELLED results"
```

---

### Task 6: Spark — REST-клиент Livy и `LivySparkEngine` (сессии, statements, `proxyUser`, отмена, таймауты)

**Files:**
- Modify: `backend/spark/pom.xml` (test dependency)
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/config/SparkProperties.java`
- Create: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivyException.java`
- Create: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/livy/InvalidSessionRequestException.java`
- Create: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivyAuthHeaderProvider.java`
- Create: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivyClient.java`
- Create: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivySessionPayloadBuilder.java`
- Create: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivyOutputParser.java`
- Create: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivySparkEngine.java`
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/SparkEngineRegistry.java` (полная замена)
- Create: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/controller/SparkEngineExceptionHandler.java`
- Test: `backend/spark/src/test/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivySessionPayloadBuilderTest.java`
- Test: `backend/spark/src/test/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivyOutputParserTest.java`
- Test: `backend/spark/src/test/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivySparkEngineTest.java`
- Modify: `docs/spark-admin-guide.md:239`, `docs/CONFIGURATION.md` (раздел 6), `docs/ARCHITECTURE.md` (5.4)

**Interfaces:**
- Consumes: `SparkEngine`, `SparkEngine.SessionHandle`, `SparkEngine.ExecutionResult`, `SparkEngineRegistry` (задача 5); `CreateSessionRequest`; `SparkProperties.ResourceProfileConfig`.
- Produces:
  - `SparkProperties.LivyConfig` (`auth` = `none`, `proxyUser` = `true`, `connectTimeoutSeconds` = 10, `readTimeoutSeconds` = 60, `sessionStartTimeoutSeconds` = 300, `statementTimeoutSeconds` = 3600, `pollIntervalMs` = 500); `SparkClusterConfig#getLivy()`; `Map<String,String> getSparkConf()` у `SparkVersionConfig`, `PythonEnvConfig`, `MetastoreConfig`; `SparkProperties#getDeniedSparkConfPrefixes(): List<String>`.
  - `class LivyException extends RuntimeException` — `LivyException(int status, String message)`, `LivyException(int status, String message, Throwable cause)`, `int getStatus()`.
  - `class InvalidSessionRequestException extends RuntimeException` — `InvalidSessionRequestException(String message)`.
  - `interface LivyAuthHeaderProvider` — `Optional<String> authorizationHeader(URI target)`; константа `NONE`.
  - `class LivyClient` — `LivyClient(String baseUrl, LivyAuthHeaderProvider auth, Duration connectTimeout, Duration readTimeout)`; `record LivySession(int id, String appId, String state)`; `record LivyStatement(int id, String state, double progress, JsonNode output)`; методы `createSession(Map<String,Object>)`, `getSession(int)`, `deleteSession(int)`, `submitStatement(int, String code, String kind)`, `getStatement(int, int)`, `cancelStatement(int, int)`.
  - `final class LivySessionPayloadBuilder` — `LivySessionPayloadBuilder(SparkProperties)`; `Map<String,Object> build(SparkClusterConfig, String username, CreateSessionRequest)`.
  - `final class LivyOutputParser` — `record Parsed(List<ColumnMetadata> columns, List<List<Object>> rows, String text, String error)`; `static Parsed parse(JsonNode output)`.
  - `class LivySparkEngine implements SparkEngine` — `LivySparkEngine(SparkClusterConfig, LivyClient, LivySessionPayloadBuilder)`; `static String sessionState(String livyState)`; `static String statementKind(String language)`.
  - `SparkEngineRegistry` — новый конструктор `SparkEngineRegistry(SparkProperties)`; `LivyAuthHeaderProvider authFor(SparkClusterConfig)` (package-private).

- [ ] **Step 1: Add WireMock and the Livy settings**

`backend/spark/pom.xml`, после `spring-security-test`:

```xml
        <dependency>
            <groupId>org.wiremock</groupId>
            <artifactId>wiremock-standalone</artifactId>
            <version>3.13.2</version>
            <scope>test</scope>
        </dependency>
```

`SparkProperties.java`: импорт `java.util.ArrayList; java.util.List;` дополнить `java.util.LinkedHashMap; java.util.Map;`. В корневой класс после `private int resultsTtlHours = 24;` добавить поле и аксессоры:

```java
    // spark_conf keys a user may not set: they would change the master, the queue or the credentials
    private List<String> deniedSparkConfPrefixes = new ArrayList<>(List.of(
            "spark.master", "spark.submit.deployMode", "spark.yarn.queue",
            "spark.yarn.keytab", "spark.yarn.principal", "spark.kerberos."));

    public List<String> getDeniedSparkConfPrefixes() {
        return deniedSparkConfPrefixes;
    }

    public void setDeniedSparkConfPrefixes(List<String> deniedSparkConfPrefixes) {
        this.deniedSparkConfPrefixes = deniedSparkConfPrefixes;
    }
```

В `SparkClusterConfig` после `private List<String> allowedGroups = new ArrayList<>();` добавить `private LivyConfig livy = new LivyConfig();`, а после `setAllowedGroups` —

```java

        public LivyConfig getLivy() {
            return livy;
        }

        public void setLivy(LivyConfig livy) {
            this.livy = livy;
        }
```

В каждый из классов `SparkVersionConfig`, `PythonEnvConfig`, `MetastoreConfig` добавить поле и аксессоры (в YAML ключи с точками пишутся в квадратных скобках: `"[spark.yarn.dist.archives]": "..."`):

```java
        private Map<String, String> sparkConf = new LinkedHashMap<>();

        public Map<String, String> getSparkConf() {
            return sparkConf;
        }

        public void setSparkConf(Map<String, String> sparkConf) {
            this.sparkConf = sparkConf;
        }
```

В конец файла перед последней `}` добавить:

```java

    public static class LivyConfig {
        private String auth = "none";               // none | spnego
        private boolean proxyUser = true;
        private int connectTimeoutSeconds = 10;
        private int readTimeoutSeconds = 60;
        private int sessionStartTimeoutSeconds = 300;
        private int statementTimeoutSeconds = 3600;
        private long pollIntervalMs = 500;

        public String getAuth() { return auth; }
        public void setAuth(String auth) { this.auth = auth; }
        public boolean isProxyUser() { return proxyUser; }
        public void setProxyUser(boolean proxyUser) { this.proxyUser = proxyUser; }
        public int getConnectTimeoutSeconds() { return connectTimeoutSeconds; }
        public void setConnectTimeoutSeconds(int connectTimeoutSeconds) { this.connectTimeoutSeconds = connectTimeoutSeconds; }
        public int getReadTimeoutSeconds() { return readTimeoutSeconds; }
        public void setReadTimeoutSeconds(int readTimeoutSeconds) { this.readTimeoutSeconds = readTimeoutSeconds; }
        public int getSessionStartTimeoutSeconds() { return sessionStartTimeoutSeconds; }
        public void setSessionStartTimeoutSeconds(int sessionStartTimeoutSeconds) { this.sessionStartTimeoutSeconds = sessionStartTimeoutSeconds; }
        public int getStatementTimeoutSeconds() { return statementTimeoutSeconds; }
        public void setStatementTimeoutSeconds(int statementTimeoutSeconds) { this.statementTimeoutSeconds = statementTimeoutSeconds; }
        public long getPollIntervalMs() { return pollIntervalMs; }
        public void setPollIntervalMs(long pollIntervalMs) { this.pollIntervalMs = pollIntervalMs; }
    }
```

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS (только новые поля, поведение не меняется).

- [ ] **Step 2: Write the failing tests for the payload builder and the output parser**

`backend/spark/src/test/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivySessionPayloadBuilderTest.java`:

```java
package org.apache.hadoop.explorer.spark.service.engine.livy;

import org.apache.hadoop.explorer.spark.config.SparkProperties;
import org.apache.hadoop.explorer.spark.dto.CreateSessionRequest;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LivySessionPayloadBuilderTest {

    static SparkProperties.SparkClusterConfig cluster() {
        SparkProperties.SparkClusterConfig cluster = new SparkProperties.SparkClusterConfig();
        cluster.setId("livy-test");
        cluster.setName("Livy test");
        SparkProperties.ResourceProfileConfig small = new SparkProperties.ResourceProfileConfig();
        small.setId("small");
        small.setDriverMemory("1g");
        small.setDriverCores(1);
        small.setExecutorMemory("2g");
        small.setExecutorCores(1);
        small.setNumExecutors(1);
        cluster.setResourceProfiles(List.of(small));
        SparkProperties.PythonEnvConfig py = new SparkProperties.PythonEnvConfig();
        py.setId("py310");
        py.setSparkConf(Map.of("spark.pyspark.python", "/opt/py310/bin/python"));
        SparkProperties.SparkVersionConfig version = new SparkProperties.SparkVersionConfig();
        version.setId("spark-3.5.1");
        version.setSparkConf(Map.of("spark.yarn.archive", "hdfs:///apps/spark-3.5.1.zip"));
        version.setPythonVersions(List.of(py));
        cluster.setSparkVersions(List.of(version));
        return cluster;
    }

    static CreateSessionRequest request(String kind, Map<String, String> conf) {
        return new CreateSessionRequest("livy-test", "spark-3.5.1", "hive-prod", "root.analytics", "small", kind, "py310",
                null, null, List.of("org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1"), List.of(), List.of(), conf);
    }

    private final LivySessionPayloadBuilder builder = new LivySessionPayloadBuilder(new SparkProperties());

    @Test
    void mapsUserQueueProfileAndConf() {
        Map<String, Object> body = builder.build(cluster(), "analyst", request("pyspark", Map.of("spark.sql.shuffle.partitions", "8")));

        assertEquals("pyspark", body.get("kind"));
        assertEquals("analyst", body.get("proxyUser"));
        assertEquals("root.analytics", body.get("queue"));
        assertEquals("1g", body.get("driverMemory"));
        assertEquals(1, body.get("numExecutors"));
        @SuppressWarnings("unchecked")
        Map<String, String> conf = (Map<String, String>) body.get("conf");
        assertEquals("hdfs:///apps/spark-3.5.1.zip", conf.get("spark.yarn.archive"));
        assertEquals("/opt/py310/bin/python", conf.get("spark.pyspark.python"));
        assertEquals("org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1", conf.get("spark.jars.packages"));
        assertEquals("8", conf.get("spark.sql.shuffle.partitions"));
    }

    @Test
    void scalaSessionKindIsSpark() {
        assertEquals("spark", builder.build(cluster(), "analyst", request("spark", Map.of())).get("kind"));
    }

    @Test
    void proxyUserCanBeDisabled() {
        SparkProperties.SparkClusterConfig cluster = cluster();
        cluster.getLivy().setProxyUser(false);
        assertFalse(builder.build(cluster, "analyst", request("pyspark", Map.of())).containsKey("proxyUser"));
    }

    @Test
    void deniedConfIsRejected() {
        assertThrows(InvalidSessionRequestException.class,
                () -> builder.build(cluster(), "analyst", request("pyspark", Map.of("spark.yarn.principal", "hdfs"))));
    }

    @Test
    void unknownResourceProfileIsRejected() {
        CreateSessionRequest req = new CreateSessionRequest("livy-test", "spark-3.5.1", "hive-prod", "root.analytics", "huge",
                "pyspark", null, null, null, List.of(), List.of(), List.of(), Map.of());
        assertThrows(InvalidSessionRequestException.class, () -> builder.build(cluster(), "analyst", req));
    }
}
```

`backend/spark/src/test/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivyOutputParserTest.java`:

```java
package org.apache.hadoop.explorer.spark.service.engine.livy;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.explorer.spark.dto.ColumnMetadata;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LivyOutputParserTest {

    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void sqlOutputBecomesTable() throws Exception {
        LivyOutputParser.Parsed parsed = LivyOutputParser.parse(mapper.readTree("""
                {"status":"ok","execution_count":0,"data":{"application/json":{
                  "schema":{"type":"struct","fields":[
                    {"name":"id","type":"long","nullable":true,"metadata":{}},
                    {"name":"tags","type":{"type":"array","elementType":"string","containsNull":true},"nullable":true,"metadata":{}}]},
                  "data":[[1,["a"]],[2,null]]}}}"""));

        assertEquals(List.of(new ColumnMetadata("id", "long"), new ColumnMetadata("tags", "array")), parsed.columns());
        assertEquals(1L, parsed.rows().get(0).get(0));
        assertEquals("[\"a\"]", parsed.rows().get(0).get(1));
        assertNull(parsed.rows().get(1).get(1));
        assertNull(parsed.error());
    }

    @Test
    void textOutputGoesToLogs() throws Exception {
        LivyOutputParser.Parsed parsed = LivyOutputParser.parse(mapper.readTree(
                "{\"status\":\"ok\",\"data\":{\"text/plain\":\"+---+\\n| id|\\n+---+\"}}"));

        assertTrue(parsed.columns().isEmpty());
        assertEquals("+---+\n| id|\n+---+", parsed.text());
    }

    @Test
    void errorOutputCarriesExceptionAndTraceback() throws Exception {
        LivyOutputParser.Parsed parsed = LivyOutputParser.parse(mapper.readTree(
                "{\"status\":\"error\",\"ename\":\"NameError\",\"evalue\":\"name 'x' is not defined\","
                        + "\"traceback\":[\"Traceback (most recent call last):\\n\",\"NameError: name 'x' is not defined\\n\"]}"));

        assertEquals("NameError: name 'x' is not defined", parsed.error());
        assertTrue(parsed.text().startsWith("Traceback"));
    }
}
```

- [ ] **Step 3: Run them to verify they fail**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dtest='LivySessionPayloadBuilderTest,LivyOutputParserTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL — `cannot find symbol: class LivySessionPayloadBuilder` / `LivyOutputParser` / `InvalidSessionRequestException`.

- [ ] **Step 4: Implement exceptions, payload builder and parser**

`backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivyException.java`:

```java
package org.apache.hadoop.explorer.spark.service.engine.livy;

/** Livy call failed: HTTP error (status from Livy), unreachable server (503) or authentication (401). */
public class LivyException extends RuntimeException {

    private final int status;

    public LivyException(int status, String message) {
        super(message);
        this.status = status;
    }

    public LivyException(int status, String message, Throwable cause) {
        super(message, cause);
        this.status = status;
    }

    public int getStatus() {
        return status;
    }
}
```

`backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/livy/InvalidSessionRequestException.java`:

```java
package org.apache.hadoop.explorer.spark.service.engine.livy;

/** The session request contradicts the cluster configuration (unknown profile, denied spark_conf key). */
public class InvalidSessionRequestException extends RuntimeException {

    public InvalidSessionRequestException(String message) {
        super(message);
    }
}
```

`backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivySessionPayloadBuilder.java`:

```java
package org.apache.hadoop.explorer.spark.service.engine.livy;

import org.apache.hadoop.explorer.spark.config.SparkProperties;
import org.apache.hadoop.explorer.spark.dto.CreateSessionRequest;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Body of POST /sessions. Conf precedence (later wins): Spark version, Python env, metastore,
 * packages and custom Python path, then the user's spark_conf (minus denied prefixes).
 */
public final class LivySessionPayloadBuilder {

    private final SparkProperties properties;

    public LivySessionPayloadBuilder(SparkProperties properties) {
        this.properties = properties;
    }

    public Map<String, Object> build(SparkProperties.SparkClusterConfig cluster, String username, CreateSessionRequest req) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("kind", "spark".equals(req.kind()) ? "spark" : "pyspark");
        body.put("name", "hexp-" + username + "-" + UUID.randomUUID().toString().substring(0, 8));
        if (cluster.getLivy().isProxyUser()) {
            body.put("proxyUser", username);
        }
        if (notBlank(req.yarnQueue())) {
            body.put("queue", req.yarnQueue());
        }

        SparkProperties.ResourceProfileConfig profile = cluster.getResourceProfiles().stream()
                .filter(p -> p.getId().equals(req.resourceProfile()))
                .findFirst()
                .orElseThrow(() -> new InvalidSessionRequestException("Неизвестный профиль ресурсов: " + req.resourceProfile()));
        body.put("driverMemory", profile.getDriverMemory());
        body.put("driverCores", profile.getDriverCores());
        body.put("executorMemory", profile.getExecutorMemory());
        body.put("executorCores", profile.getExecutorCores());
        body.put("numExecutors", profile.getNumExecutors());

        if (req.jars() != null && !req.jars().isEmpty()) {
            body.put("jars", req.jars());
        }
        if (req.pyFiles() != null && !req.pyFiles().isEmpty()) {
            body.put("pyFiles", req.pyFiles());
        }
        if (notBlank(req.customPythonArchive())) {
            body.put("archives", List.of(req.customPythonArchive()));
        }

        Map<String, String> conf = new LinkedHashMap<>();
        Optional<SparkProperties.SparkVersionConfig> version = cluster.getSparkVersions().stream()
                .filter(v -> v.getId().equals(req.sparkVersionId())).findFirst();
        version.ifPresent(v -> conf.putAll(v.getSparkConf()));
        version.flatMap(v -> v.getPythonVersions().stream().filter(p -> p.getId().equals(req.pythonEnvId())).findFirst())
                .ifPresent(p -> conf.putAll(p.getSparkConf()));
        cluster.getMetastores().stream().filter(m -> m.getId().equals(req.metastoreId())).findFirst()
                .ifPresent(m -> conf.putAll(m.getSparkConf()));
        if (req.packages() != null && !req.packages().isEmpty()) {
            conf.put("spark.jars.packages", String.join(",", req.packages()));
        }
        if (notBlank(req.customPythonPath())) {
            conf.put("spark.pyspark.python", req.customPythonPath());
        }
        if (req.sparkConf() != null) {
            for (Map.Entry<String, String> entry : req.sparkConf().entrySet()) {
                if (properties.getDeniedSparkConfPrefixes().stream().anyMatch(entry.getKey()::startsWith)) {
                    throw new InvalidSessionRequestException("Параметр spark_conf запрещен администратором: " + entry.getKey());
                }
                conf.put(entry.getKey(), entry.getValue());
            }
        }
        if (!conf.isEmpty()) {
            body.put("conf", conf);
        }
        return body;
    }

    private static boolean notBlank(String value) {
        return value != null && !value.isBlank();
    }
}
```

`backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivyOutputParser.java`:

```java
package org.apache.hadoop.explorer.spark.service.engine.livy;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.hadoop.explorer.spark.dto.ColumnMetadata;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Livy statement output: {"status":"ok","data":{"text/plain":..., "application/json":{"schema":..., "data":[...]}}}
 * or {"status":"error","ename":...,"evalue":...,"traceback":[...]}. Tables come from kind=sql.
 */
public final class LivyOutputParser {

    public record Parsed(List<ColumnMetadata> columns, List<List<Object>> rows, String text, String error) {}

    private LivyOutputParser() {
    }

    public static Parsed parse(JsonNode output) {
        if (output == null || output.isNull() || output.isMissingNode()) {
            return new Parsed(List.of(), List.of(), "", null);
        }
        if ("error".equals(output.path("status").asText())) {
            String error = output.path("ename").asText("Error") + ": " + output.path("evalue").asText("");
            StringBuilder trace = new StringBuilder();
            output.path("traceback").forEach(line -> trace.append(line.asText()));
            return new Parsed(List.of(), List.of(), trace.toString(), error);
        }
        JsonNode data = output.path("data");
        String text = data.path("text/plain").asText("");
        JsonNode table = data.path("application/json");
        if (!table.has("schema") || !table.has("data")) {
            return new Parsed(List.of(), List.of(), text, null);
        }
        List<ColumnMetadata> columns = new ArrayList<>();
        for (JsonNode field : table.path("schema").path("fields")) {
            JsonNode type = field.path("type");
            columns.add(new ColumnMetadata(field.path("name").asText(), type.isTextual() ? type.asText() : type.path("type").asText("struct")));
        }
        List<List<Object>> rows = new ArrayList<>();
        for (JsonNode row : table.path("data")) {
            List<Object> values = new ArrayList<>(row.size());
            row.forEach(cell -> values.add(toValue(cell)));
            rows.add(Collections.unmodifiableList(values));
        }
        return new Parsed(columns, rows, text, null);
    }

    private static Object toValue(JsonNode cell) {
        if (cell == null || cell.isNull()) {
            return null;
        }
        if (cell.isTextual()) {
            return cell.asText();
        }
        if (cell.isBoolean()) {
            return cell.asBoolean();
        }
        if (cell.isIntegralNumber()) {
            return cell.canConvertToLong() ? cell.asLong() : cell.asText();
        }
        if (cell.isNumber()) {
            return cell.asDouble();
        }
        return cell.toString(); // arrays, maps, structs as JSON text
    }
}
```

- [ ] **Step 5: Run them to verify they pass**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dtest='LivySessionPayloadBuilderTest,LivyOutputParserTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Tests run: 8, Failures: 0`.

- [ ] **Step 6: Write the failing WireMock test for the engine**

`backend/spark/src/test/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivySparkEngineTest.java`:

```java
package org.apache.hadoop.explorer.spark.service.engine.livy;

import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import org.apache.hadoop.explorer.spark.config.SparkProperties;
import org.apache.hadoop.explorer.spark.dto.ColumnMetadata;
import org.apache.hadoop.explorer.spark.service.engine.SparkEngine;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LivySparkEngineTest {

    @RegisterExtension
    static WireMockExtension livy = WireMockExtension.newInstance().options(wireMockConfig().dynamicPort()).build();

    private static final String SQL_OUTPUT = """
            {"id":0,"state":"available","progress":1.0,"output":{"status":"ok","execution_count":0,"data":{
              "application/json":{"schema":{"type":"struct","fields":[{"name":"namespace","type":"string","nullable":false,"metadata":{}}]},
              "data":[["default"],["analytics"]]}}}}""";

    private LivySparkEngine engine;

    @BeforeEach
    void setUp() {
        SparkProperties.SparkClusterConfig cluster = LivySessionPayloadBuilderTest.cluster();
        cluster.setLivyUrl(livy.baseUrl());
        cluster.getLivy().setPollIntervalMs(20);
        cluster.getLivy().setSessionStartTimeoutSeconds(5);
        LivyClient client = new LivyClient(livy.baseUrl(), LivyAuthHeaderProvider.NONE, Duration.ofSeconds(2), Duration.ofSeconds(5));
        engine = new LivySparkEngine(cluster, client, new LivySessionPayloadBuilder(new SparkProperties()));
    }

    private static String session(int id, String state) {
        return "{\"id\":" + id + ",\"appId\":\"application_1_0007\",\"state\":\"" + state + "\"}";
    }

    @Test
    void createSessionPostsPayloadWithCsrfHeader() {
        livy.stubFor(post("/sessions").willReturn(okJson("{\"id\":7,\"appId\":null,\"state\":\"starting\"}")));

        SparkEngine.SessionHandle handle = engine.createSession("analyst",
                LivySessionPayloadBuilderTest.request("pyspark", Map.of("spark.sql.shuffle.partitions", "8")));

        assertEquals(7, handle.livySessionId());
        assertEquals("starting", handle.state());
        livy.verify(postRequestedFor(urlEqualTo("/sessions"))
                .withHeader("X-Requested-By", equalTo("hadoop-explorer"))
                .withRequestBody(matchingJsonPath("$.proxyUser", equalTo("analyst")))
                .withRequestBody(matchingJsonPath("$.queue", equalTo("root.analytics")))
                .withRequestBody(matchingJsonPath("$.conf['spark.sql.shuffle.partitions']", equalTo("8"))));
    }

    @Test
    void deniedConfIsRejectedBeforeCallingLivy() {
        assertThrows(InvalidSessionRequestException.class, () -> engine.createSession("analyst",
                LivySessionPayloadBuilderTest.request("pyspark", Map.of("spark.master", "local[*]"))));
        livy.verify(0, postRequestedFor(urlEqualTo("/sessions")));
    }

    @Test
    void executeWaitsForIdleThenReturnsSqlTable() {
        livy.stubFor(get("/sessions/7").inScenario("start").whenScenarioStateIs(STARTED)
                .willReturn(okJson(session(7, "starting"))).willSetStateTo("ready"));
        livy.stubFor(get("/sessions/7").inScenario("start").whenScenarioStateIs("ready")
                .willReturn(okJson(session(7, "idle"))));
        livy.stubFor(post("/sessions/7/statements")
                .willReturn(okJson("{\"id\":0,\"state\":\"waiting\",\"progress\":0.0,\"output\":null}")));
        livy.stubFor(get("/sessions/7/statements/0").inScenario("stmt").whenScenarioStateIs(STARTED)
                .willReturn(okJson("{\"id\":0,\"state\":\"running\",\"progress\":0.5,\"output\":null}")).willSetStateTo("done"));
        livy.stubFor(get("/sessions/7/statements/0").inScenario("stmt").whenScenarioStateIs("done")
                .willReturn(okJson(SQL_OUTPUT)));
        List<Map<String, Object>> events = new CopyOnWriteArrayList<>();

        SparkEngine.ExecutionResult result = engine.execute(7, "exec-1", "SHOW DATABASES", "sql", "analyst",
                events::add, new AtomicBoolean());

        assertEquals("FINISHED", result.status());
        assertEquals(List.of(new ColumnMetadata("namespace", "string")), result.columns());
        assertEquals(List.of(List.of("default"), List.of("analytics")), result.rows());
        livy.verify(postRequestedFor(urlEqualTo("/sessions/7/statements"))
                .withRequestBody(matchingJsonPath("$.kind", equalTo("sql")))
                .withRequestBody(matchingJsonPath("$.code", equalTo("SHOW DATABASES"))));
        assertEquals("finished", events.get(events.size() - 1).get("type"));
    }

    @Test
    void scalaLanguageIsSentAsSparkKind() {
        livy.stubFor(get("/sessions/7").willReturn(okJson(session(7, "idle"))));
        livy.stubFor(post("/sessions/7/statements").willReturn(okJson("{\"id\":1,\"state\":\"waiting\",\"progress\":0.0}")));
        livy.stubFor(get("/sessions/7/statements/1").willReturn(okJson(
                "{\"id\":1,\"state\":\"available\",\"progress\":1.0,\"output\":{\"status\":\"ok\",\"data\":{\"text/plain\":\"res0: Int = 2\"}}}")));

        SparkEngine.ExecutionResult result = engine.execute(7, "exec-2", "1 + 1", "scalaspark", "analyst", e -> { }, new AtomicBoolean());

        assertEquals("res0: Int = 2", result.logs());
        livy.verify(postRequestedFor(urlEqualTo("/sessions/7/statements")).withRequestBody(matchingJsonPath("$.kind", equalTo("spark"))));
    }

    @Test
    void userCodeErrorIsFailedResult() {
        livy.stubFor(get("/sessions/7").willReturn(okJson(session(7, "idle"))));
        livy.stubFor(post("/sessions/7/statements").willReturn(okJson("{\"id\":2,\"state\":\"waiting\",\"progress\":0.0}")));
        livy.stubFor(get("/sessions/7/statements/2").willReturn(okJson(
                "{\"id\":2,\"state\":\"available\",\"progress\":1.0,\"output\":{\"status\":\"error\",\"ename\":\"NameError\","
                        + "\"evalue\":\"name 'x' is not defined\",\"traceback\":[]}}")));

        SparkEngine.ExecutionResult result = engine.execute(7, "exec-3", "x", "pyspark", "analyst", e -> { }, new AtomicBoolean());

        assertEquals("FAILED", result.status());
        assertEquals("NameError: name 'x' is not defined", result.errorMessage());
    }

    @Test
    void cancelSendsCancelToLivy() {
        livy.stubFor(get("/sessions/7").willReturn(okJson(session(7, "idle"))));
        livy.stubFor(post("/sessions/7/statements").willReturn(okJson("{\"id\":3,\"state\":\"waiting\",\"progress\":0.0}")));
        livy.stubFor(get("/sessions/7/statements/3").willReturn(okJson("{\"id\":3,\"state\":\"running\",\"progress\":0.1}")));
        livy.stubFor(post("/sessions/7/statements/3/cancel").willReturn(okJson("{\"msg\":\"canceled\"}")));
        AtomicBoolean cancel = new AtomicBoolean();

        // Cancel as soon as the statement reports progress
        SparkEngine.ExecutionResult result = engine.execute(7, "exec-4", "spark.range(10**12).count()", "pyspark", "analyst",
                e -> { if (String.valueOf(e.get("message")).contains("statement #3")) cancel.set(true); }, cancel);

        assertEquals("CANCELLED", result.status());
        livy.verify(postRequestedFor(urlEqualTo("/sessions/7/statements/3/cancel")));
    }

    @Test
    void deadSessionFailsExecution() {
        livy.stubFor(get("/sessions/7").willReturn(okJson(session(7, "dead"))));

        LivyException e = assertThrows(LivyException.class,
                () -> engine.execute(7, "exec-5", "1", "pyspark", "analyst", ev -> { }, new AtomicBoolean()));
        assertEquals(409, e.getStatus());
    }

    @Test
    void refreshMapsLivyStates() {
        livy.stubFor(get("/sessions/7").willReturn(okJson(session(7, "shutting_down"))));
        SparkEngine.SessionHandle handle = engine.refreshSession(7);
        assertEquals("dead", handle.state());
        assertEquals("application_1_0007", handle.appId());
    }

    @Test
    void deleteIgnoresMissingSession() {
        livy.stubFor(delete("/sessions/7").willReturn(notFound()));
        engine.deleteSession(7);
        livy.verify(deleteRequestedFor(urlEqualTo("/sessions/7")));
    }

    @Test
    void unreachableLivyIsReportedAs503() {
        LivyClient client = new LivyClient("http://127.0.0.1:1", LivyAuthHeaderProvider.NONE, Duration.ofSeconds(1), Duration.ofSeconds(1));
        LivyException e = assertThrows(LivyException.class, () -> client.getSession(1));
        assertEquals(503, e.getStatus());
    }
}
```

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dtest=LivySparkEngineTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL — `cannot find symbol: class LivyClient` (пакет `livy`) / `LivySparkEngine` / `LivyAuthHeaderProvider`.

- [ ] **Step 7: Implement the auth hook and the REST client**

`backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivyAuthHeaderProvider.java`:

```java
package org.apache.hadoop.explorer.spark.service.engine.livy;

import java.net.URI;
import java.util.Optional;

/** Value of the Authorization header for a Livy request; empty when Livy runs without authentication. */
@FunctionalInterface
public interface LivyAuthHeaderProvider {

    LivyAuthHeaderProvider NONE = target -> Optional.empty();

    Optional<String> authorizationHeader(URI target);
}
```

`backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivyClient.java`:

```java
package org.apache.hadoop.explorer.spark.service.engine.livy;

import com.fasterxml.jackson.databind.JsonNode;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.HttpStatusCodeException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Map;
import java.util.function.Supplier;

/** Apache Livy REST API: /sessions and /sessions/{id}/statements. */
public class LivyClient {

    public record LivySession(int id, String appId, String state) {}

    public record LivyStatement(int id, String state, double progress, JsonNode output) {}

    private final String baseUrl;
    private final RestClient rest;

    public LivyClient(String baseUrl, LivyAuthHeaderProvider auth, Duration connectTimeout, Duration readTimeout) {
        this.baseUrl = baseUrl;
        HttpClient http = HttpClient.newBuilder()
                .connectTimeout(connectTimeout)
                .version(HttpClient.Version.HTTP_1_1)
                .build();
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(http);
        factory.setReadTimeout(readTimeout);
        this.rest = RestClient.builder()
                .baseUrl(baseUrl)
                .requestFactory(factory)
                // Required when livy.server.csrf-protection.enabled = true, ignored otherwise
                .defaultHeader("X-Requested-By", "hadoop-explorer")
                .requestInterceptor((request, body, execution) -> {
                    auth.authorizationHeader(request.getURI())
                            .ifPresent(value -> request.getHeaders().set(HttpHeaders.AUTHORIZATION, value));
                    return execution.execute(request, body);
                })
                .build();
    }

    public LivySession createSession(Map<String, Object> body) {
        return toSession(call("POST /sessions", () -> rest.post().uri("/sessions")
                .contentType(MediaType.APPLICATION_JSON).body(body).retrieve().body(JsonNode.class)));
    }

    public LivySession getSession(int sessionId) {
        return toSession(call("GET /sessions/" + sessionId, () -> rest.get().uri("/sessions/{id}", sessionId)
                .retrieve().body(JsonNode.class)));
    }

    /** Idempotent: a session Livy already forgot (404) counts as deleted. */
    public void deleteSession(int sessionId) {
        try {
            call("DELETE /sessions/" + sessionId, () -> rest.delete().uri("/sessions/{id}", sessionId)
                    .retrieve().toBodilessEntity());
        } catch (LivyException e) {
            if (e.getStatus() != 404) {
                throw e;
            }
        }
    }

    public LivyStatement submitStatement(int sessionId, String code, String kind) {
        return toStatement(call("POST /sessions/" + sessionId + "/statements", () -> rest.post()
                .uri("/sessions/{id}/statements", sessionId).contentType(MediaType.APPLICATION_JSON)
                .body(Map.of("code", code, "kind", kind)).retrieve().body(JsonNode.class)));
    }

    public LivyStatement getStatement(int sessionId, int statementId) {
        return toStatement(call("GET /sessions/" + sessionId + "/statements/" + statementId, () -> rest.get()
                .uri("/sessions/{id}/statements/{sid}", sessionId, statementId).retrieve().body(JsonNode.class)));
    }

    public void cancelStatement(int sessionId, int statementId) {
        call("POST /sessions/" + sessionId + "/statements/" + statementId + "/cancel", () -> rest.post()
                .uri("/sessions/{id}/statements/{sid}/cancel", sessionId, statementId).retrieve().toBodilessEntity());
    }

    private <T> T call(String operation, Supplier<T> request) {
        try {
            return request.get();
        } catch (HttpStatusCodeException e) {
            throw new LivyException(e.getStatusCode().value(), "Livy " + baseUrl + " " + operation + ": HTTP "
                    + e.getStatusCode().value() + " " + e.getResponseBodyAsString(), e);
        } catch (RestClientException e) {
            throw new LivyException(503, "Livy " + baseUrl + " недоступен (" + operation + "): " + e.getMessage(), e);
        }
    }

    private static LivySession toSession(JsonNode node) {
        return new LivySession(node.path("id").asInt(), node.path("appId").asText(null), node.path("state").asText("unknown"));
    }

    private static LivyStatement toStatement(JsonNode node) {
        return new LivyStatement(node.path("id").asInt(), node.path("state").asText("unknown"),
                node.path("progress").asDouble(0.0), node.path("output"));
    }
}
```

- [ ] **Step 8: Implement `LivySparkEngine`**

`backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/livy/LivySparkEngine.java`:

```java
package org.apache.hadoop.explorer.spark.service.engine.livy;

import org.apache.hadoop.explorer.spark.config.SparkProperties;
import org.apache.hadoop.explorer.spark.dto.CreateSessionRequest;
import org.apache.hadoop.explorer.spark.service.engine.SparkEngine;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/** Spark through Apache Livy interactive sessions; used for type: livy with mock-storage: false. */
public class LivySparkEngine implements SparkEngine {

    private static final Set<String> READY_STATES = Set.of("idle", "busy");      // busy: Livy queues the statement
    private static final Set<String> STARTING_STATES = Set.of("not_started", "starting");

    private final SparkProperties.SparkClusterConfig cluster;
    private final LivyClient client;
    private final LivySessionPayloadBuilder payloads;

    public LivySparkEngine(SparkProperties.SparkClusterConfig cluster, LivyClient client, LivySessionPayloadBuilder payloads) {
        this.cluster = cluster;
        this.client = client;
        this.payloads = payloads;
    }

    /** Livy session state -> spark_sessions.status understood by the UI. */
    public static String sessionState(String livyState) {
        return switch (livyState) {
            case "not_started", "starting" -> "starting";
            case "idle" -> "idle";
            case "busy" -> "busy";
            case "killed" -> "killed";
            default -> "dead"; // shutting_down, error, dead, success, unknown
        };
    }

    /** UI language -> Livy statement kind. */
    public static String statementKind(String language) {
        return switch (language == null ? "pyspark" : language) {
            case "scalaspark", "spark" -> "spark";
            case "sql" -> "sql";
            default -> "pyspark";
        };
    }

    @Override
    public SessionHandle createSession(String username, CreateSessionRequest request) {
        LivyClient.LivySession session = client.createSession(payloads.build(cluster, username, request));
        return new SessionHandle(session.id(), session.appId(), sessionState(session.state()));
    }

    @Override
    public SessionHandle refreshSession(int livySessionId) {
        LivyClient.LivySession session = client.getSession(livySessionId);
        return new SessionHandle(session.id(), session.appId(), sessionState(session.state()));
    }

    @Override
    public void deleteSession(int livySessionId) {
        client.deleteSession(livySessionId);
    }

    @Override
    public ExecutionResult execute(int livySessionId, String executionId, String code, String language, String username,
                                   Consumer<Map<String, Object>> events, AtomicBoolean cancel) {
        long startNanos = System.nanoTime();
        SparkProperties.LivyConfig livy = cluster.getLivy();
        if (!waitUntilReady(livySessionId, events, cancel, startNanos + Duration.ofSeconds(livy.getSessionStartTimeoutSeconds()).toNanos())) {
            return cancelled(events, startNanos);
        }
        LivyClient.LivyStatement statement = client.submitStatement(livySessionId, code, statementKind(language));
        long deadline = System.nanoTime() + Duration.ofSeconds(livy.getStatementTimeoutSeconds()).toNanos();
        while (true) {
            if (cancel.get()) {
                client.cancelStatement(livySessionId, statement.id());
                return cancelled(events, startNanos);
            }
            if (System.nanoTime() - deadline >= 0) {
                client.cancelStatement(livySessionId, statement.id());
                throw new LivyException(504, "Превышен лимит времени выполнения statement в Livy: "
                        + livy.getStatementTimeoutSeconds() + " с (livy.statement-timeout-seconds)");
            }
            statement = client.getStatement(livySessionId, statement.id());
            switch (statement.state()) {
                case "available" -> {
                    return completed(statement, events, startNanos);
                }
                case "cancelling", "cancelled" -> {
                    return cancelled(events, startNanos);
                }
                case "error" -> throw new LivyException(502, "Livy statement #" + statement.id() + " завершился ошибкой");
                default -> events.accept(Map.of(
                        "type", "status",
                        "status", "RUNNING",
                        "progress", statement.progress(),
                        "message", "Livy statement #" + statement.id() + ": " + statement.state()));
            }
            if (!pause(livy.getPollIntervalMs())) {
                cancel.set(true);
            }
        }
    }

    private boolean waitUntilReady(int livySessionId, Consumer<Map<String, Object>> events, AtomicBoolean cancel, long deadline) {
        while (true) {
            if (cancel.get()) {
                return false;
            }
            String state = client.getSession(livySessionId).state();
            if (READY_STATES.contains(state)) {
                return true;
            }
            if (!STARTING_STATES.contains(state)) {
                throw new LivyException(409, "Сессия Livy #" + livySessionId + " в состоянии " + state + ", запустите новую сессию");
            }
            if (System.nanoTime() - deadline >= 0) {
                throw new LivyException(504, "Сессия Livy #" + livySessionId + " не запустилась за "
                        + cluster.getLivy().getSessionStartTimeoutSeconds() + " с (livy.session-start-timeout-seconds)");
            }
            events.accept(Map.of("type", "status", "status", "RUNNING", "progress", 0.0,
                    "message", "Ожидание запуска сессии Livy #" + livySessionId + " (" + state + ")..."));
            if (!pause(cluster.getLivy().getPollIntervalMs())) {
                return false;
            }
        }
    }

    private ExecutionResult completed(LivyClient.LivyStatement statement, Consumer<Map<String, Object>> events, long startNanos) {
        LivyOutputParser.Parsed parsed = LivyOutputParser.parse(statement.output());
        double durationMs = (System.nanoTime() - startNanos) / 1_000_000.0;
        if (parsed.error() != null) {
            events.accept(Map.of("type", "finished", "status", "FAILED", "progress", 1.0,
                    "error", parsed.error(), "logs", parsed.text(), "execution_time_ms", durationMs));
            return new ExecutionResult(List.of(), List.of(), 0, parsed.text(), durationMs, "FAILED", parsed.error());
        }
        events.accept(Map.of("type", "finished", "status", "FINISHED", "progress", 1.0,
                "columns", parsed.columns(), "rows", parsed.rows(), "total_rows", parsed.rows().size(),
                "logs", parsed.text(), "execution_time_ms", durationMs));
        return new ExecutionResult(parsed.columns(), parsed.rows(), parsed.rows().size(), parsed.text(), durationMs, "FINISHED", null);
    }

    private static ExecutionResult cancelled(Consumer<Map<String, Object>> events, long startNanos) {
        double durationMs = (System.nanoTime() - startNanos) / 1_000_000.0;
        events.accept(Map.of("type", "finished", "status", "CANCELLED", "message", "Выполнение отменено пользователем",
                "execution_time_ms", durationMs));
        return new ExecutionResult(List.of(), List.of(), 0, "", durationMs, "CANCELLED", "Отменено");
    }

    private static boolean pause(long millis) {
        try {
            Thread.sleep(millis);
            return true;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}
```

- [ ] **Step 9: Route `type: livy` clusters to Livy in the registry**

Заменить содержимое `SparkEngineRegistry.java` целиком:

```java
package org.apache.hadoop.explorer.spark.service.engine;

import org.apache.hadoop.explorer.spark.config.SparkProperties;
import org.apache.hadoop.explorer.spark.service.engine.livy.LivyAuthHeaderProvider;
import org.apache.hadoop.explorer.spark.service.engine.livy.LivyClient;
import org.apache.hadoop.explorer.spark.service.engine.livy.LivySessionPayloadBuilder;
import org.apache.hadoop.explorer.spark.service.engine.livy.LivySparkEngine;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Picks the engine of a cluster: the emulator for mock-storage: true or a non-livy type, Livy otherwise. */
@Component
public class SparkEngineRegistry {

    private final SparkProperties properties;
    private final MockSparkEngine mockEngine = new MockSparkEngine();
    private final Map<String, SparkEngine> engines = new ConcurrentHashMap<>();

    public SparkEngineRegistry(SparkProperties properties) {
        this.properties = properties;
    }

    public SparkEngine forCluster(SparkProperties.SparkClusterConfig cluster) {
        if (cluster.isMockStorage() || !"livy".equalsIgnoreCase(cluster.getType())) {
            return mockEngine;
        }
        return engines.computeIfAbsent(cluster.getId(), id -> createLivyEngine(cluster));
    }

    public MockSparkEngine mock() {
        return mockEngine;
    }

    private SparkEngine createLivyEngine(SparkProperties.SparkClusterConfig cluster) {
        SparkProperties.LivyConfig livy = cluster.getLivy();
        LivyClient client = new LivyClient(cluster.getLivyUrl(), authFor(cluster),
                Duration.ofSeconds(livy.getConnectTimeoutSeconds()), Duration.ofSeconds(livy.getReadTimeoutSeconds()));
        return new LivySparkEngine(cluster, client, new LivySessionPayloadBuilder(properties));
    }

    LivyAuthHeaderProvider authFor(SparkProperties.SparkClusterConfig cluster) {
        String auth = cluster.getLivy().getAuth() == null ? "none" : cluster.getLivy().getAuth().toLowerCase(Locale.ROOT);
        return switch (auth) {
            case "none" -> LivyAuthHeaderProvider.NONE;
            default -> throw new IllegalStateException("spark.clusters[" + cluster.getId() + "].livy.auth: неизвестное значение " + auth);
        };
    }
}
```

`backend/spark/src/main/java/org/apache/hadoop/explorer/spark/controller/SparkEngineExceptionHandler.java`:

```java
package org.apache.hadoop.explorer.spark.controller;

import org.apache.hadoop.explorer.spark.service.engine.livy.InvalidSessionRequestException;
import org.apache.hadoop.explorer.spark.service.engine.livy.LivyException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.Map;

@RestControllerAdvice
public class SparkEngineExceptionHandler {

    @ExceptionHandler(LivyException.class)
    public ResponseEntity<Map<String, Object>> livyFailure(LivyException e) {
        return body(HttpStatus.BAD_GATEWAY, e.getMessage());
    }

    @ExceptionHandler(InvalidSessionRequestException.class)
    public ResponseEntity<Map<String, Object>> invalidRequest(InvalidSessionRequestException e) {
        return body(HttpStatus.BAD_REQUEST, e.getMessage());
    }

    private static ResponseEntity<Map<String, Object>> body(HttpStatus status, String detail) {
        return ResponseEntity.status(status).body(Map.of("detail", detail, "status", status.value()));
    }
}
```

- [ ] **Step 10: Run the Livy tests and the module**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dtest='LivySparkEngineTest,LivySessionPayloadBuilderTest,LivyOutputParserTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Tests run: 18, Failures: 0`.

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Failures: 0` (кластер `prod-analytics` в упакованном `application.yml` имеет `mock-storage: true`).

- [ ] **Step 11: Update documentation (intermediate state)**

1. `docs/spark-admin-guide.md`: пункт «- `LivyClient.createSession` не обращается к Livy: идентификатор сессии Livy и YARN application ID генерируются случайно, код выполняет `MockSparkEngine`. `livy-url` только записывается в лог.» заменить на:

```markdown
- При `mock-storage: false` и `type: livy` сессии создаются в Apache Livy (`POST /sessions` с `proxyUser`, очередью и ресурсами профиля), код выполняется как statement (`POST /sessions/{id}/statements`). Остановка сессии, закрытие по `session-ttl-minutes` и выход пользователя сессию в Livy пока не удаляют: она живет до `livy.server.session.timeout` Livy. Аутентификация к Livy — только `livy.auth: none`.
```

2. `docs/CONFIGURATION.md`, раздел 6: абзац «**Внимание.** `LivyClient` в текущем коде не обращается к Apache Livy: …» заменить на:

```markdown
**Внимание.** При `mock-storage: true` (или `type`, отличном от `livy`) сессии и код обслуживает встроенный `MockSparkEngine`. При `mock-storage: false` Spark Explorer создает интерактивные сессии Apache Livy с `proxyUser` — Livy должен работать с `livy.impersonation.enabled = true`, а его principal должен быть разрешен как `hadoop.proxyuser.<livy>.*` в `core-site.xml` кластера.
```

После блока YAML раздела 6.1 добавить таблицу (внешняя рамка `~~~` только для плана):

~~~markdown
| Параметр | По умолчанию | Что делает | Когда менять |
|---|---|---|---|
| `livy.auth` | `none` | Аутентификация к Livy | Livy с `livy.server.auth.type = kerberos` (значение `spnego`) |
| `livy.proxy-user` | `true` | Передает вошедшего пользователя в `proxyUser` сессии | `false` — сессии от имени учетки Livy |
| `livy.connect-timeout-seconds`, `livy.read-timeout-seconds` | `10`, `60` | Таймауты HTTP к Livy | Медленная сеть |
| `livy.session-start-timeout-seconds` | `300` | Сколько statement ждет перехода сессии из `starting` в `idle` | YARN долго выделяет контейнер драйвера |
| `livy.statement-timeout-seconds` | `3600` | По истечении сервис отменяет statement (`POST .../cancel`) и отмечает выполнение `FAILED` | Длинные задания |
| `livy.poll-interval-ms` | `500` | Период опроса состояния сессии и statement | — |
| `spark.denied-spark-conf-prefixes` | `spark.master`, `spark.submit.deployMode`, `spark.yarn.queue`, `spark.yarn.keytab`, `spark.yarn.principal`, `spark.kerberos.` | Ключи `spark_conf`, которые пользователь не может задать; запрос сессии с ними получает HTTP 400 | Расширить список под политику кластера |

`spark-versions[].spark-conf`, `spark-versions[].python-versions[].spark-conf` и `metastores[].spark-conf` задают параметры Spark, которые добавляются в `conf` сессии при выборе соответствующего элемента. Ключи с точками в YAML пишутся в квадратных скобках, иначе Spring Boot разберет их как вложенные:

```yaml
      spark-versions:
        - id: "spark-3.5.1"
          spark-conf:
            "[spark.yarn.archive]": "hdfs:///apps/spark/spark-3.5.1-jars.zip"
          python-versions:
            - id: "py310"
              spark-conf:
                "[spark.yarn.dist.archives]": "hdfs:///apps/python/py310.tar.gz#py310"
                "[spark.pyspark.python]": "./py310/bin/python"
```
~~~

В абзаце «Оба значения сохраняются в записи сессии (`SparkSessionRecord`) и возвращаются в API; в Livy они не передаются (см. предупреждение в начале раздела).» заменить вторую часть на «; при `mock-storage: false` архив передается в `archives` сессии Livy, путь — в `spark.pyspark.python`.»

3. `docs/ARCHITECTURE.md`, раздел 5.4: пункт «- Apache Livy не вызывается: …» заменить на:

```markdown
- `SparkEngineRegistry` выбирает движок кластера: `MockSparkEngine` при `mock-storage: true` или `type`, отличном от `livy`, иначе `LivySparkEngine`. `LivySparkEngine` работает через Spring `RestClient` (JDK HttpClient, HTTP/1.1, заголовок `X-Requested-By` для CSRF-защиты Livy): `POST /sessions` с `proxyUser`, `queue`, ресурсами профиля и `conf`; перед statement ждет состояния `idle`/`busy`; statement опрашивается каждые `livy.poll-interval-ms`, отмена — `POST /sessions/{id}/statements/{sid}/cancel`. Таблица результата берется из `output.data["application/json"]` (statement `kind: sql`), текстовый вывод PySpark/Scala — в `logs`. Ошибки Livy в синхронных вызовах — HTTP 502, недопустимый запрос сессии — 400 (`SparkEngineExceptionHandler`).
```

Пункт «- Три языка в интерфейсе: … но никуда не передаются, так как Livy-сессия не создается.» заменить на «- Три языка в интерфейсе: PySpark (`kind: pyspark`), Scala Spark (`kind: spark`) и Spark SQL (`kind: sql`); язык передается в каждом statement, поэтому SQL выполняется и в PySpark-, и в Scala-сессии. Параметры сессии (`packages` → `spark.jars.packages`, `jars`, `py_files`, `spark_conf`, `custom_python_archive` → `archives`) передаются в Livy при `mock-storage: false`.»

- [ ] **Step 12: Commit (только по команде пользователя)**

```bash
git add backend/spark/pom.xml \
        backend/spark/src/main/java/org/apache/hadoop/explorer/spark/config/SparkProperties.java \
        backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine \
        backend/spark/src/main/java/org/apache/hadoop/explorer/spark/controller/SparkEngineExceptionHandler.java \
        backend/spark/src/test/java/org/apache/hadoop/explorer/spark/service/engine/livy \
        docs/spark-admin-guide.md docs/CONFIGURATION.md docs/ARCHITECTURE.md
git commit -m "feat(spark): create Livy sessions and run statements with proxyUser, cancel and timeouts"
```

---

### Task 7: Spark — SPNEGO к Livy на JDK GSS-API

**Files:**
- Modify: `backend/spark/pom.xml` (test dependency)
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/config/SparkProperties.java` (`LivyConfig`)
- Create: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/livy/SpnegoAuthHeaderProvider.java`
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/SparkEngineRegistry.java` (`authFor`)
- Test: `backend/spark/src/test/java/org/apache/hadoop/explorer/spark/service/engine/livy/SpnegoAuthHeaderProviderTest.java`
- Test: `backend/spark/src/test/java/org/apache/hadoop/explorer/spark/service/engine/SparkEngineRegistryTest.java`
- Modify: `docs/CONFIGURATION.md` (таблица раздела 6.1), `docs/spark-admin-guide.md`

**Interfaces:**
- Consumes: `LivyAuthHeaderProvider`, `LivyException` (задача 6).
- Produces:
  - `SparkProperties.LivyConfig#getPrincipal()`, `#getKeytab()`, `#getReloginIntervalMinutes()` (по умолчанию 60).
  - `final class SpnegoAuthHeaderProvider implements LivyAuthHeaderProvider` — `SpnegoAuthHeaderProvider(String principal, String keytab, Duration reloginInterval)`; заголовок `Negotiate <base64 SPNEGO token>` для SPN `HTTP/<host из URL Livy>`.
  - `SparkEngineRegistry.authFor` возвращает `SpnegoAuthHeaderProvider` для `livy.auth: spnego`.

- [ ] **Step 1: Add Kerby and the SPNEGO settings**

`backend/spark/pom.xml`, после `wiremock-standalone`:

```xml
        <!-- In-process KDC for the SPNEGO client test -->
        <dependency>
            <groupId>org.apache.kerby</groupId>
            <artifactId>kerb-simplekdc</artifactId>
            <version>2.1.2</version>
            <scope>test</scope>
        </dependency>
```

В `SparkProperties.LivyConfig` добавить:

```java
        private String principal;                   // livy.auth=spnego: principal of the service
        private String keytab;                      // livy.auth=spnego: keytab of the service
        private int reloginIntervalMinutes = 60;

        public String getPrincipal() { return principal; }
        public void setPrincipal(String principal) { this.principal = principal; }
        public String getKeytab() { return keytab; }
        public void setKeytab(String keytab) { this.keytab = keytab; }
        public int getReloginIntervalMinutes() { return reloginIntervalMinutes; }
        public void setReloginIntervalMinutes(int reloginIntervalMinutes) { this.reloginIntervalMinutes = reloginIntervalMinutes; }
```

- [ ] **Step 2: Write the failing test with an in-process KDC**

`backend/spark/src/test/java/org/apache/hadoop/explorer/spark/service/engine/livy/SpnegoAuthHeaderProviderTest.java`:

```java
package org.apache.hadoop.explorer.spark.service.engine.livy;

import org.apache.kerby.kerberos.kerb.server.SimpleKdcServer;
import org.ietf.jgss.GSSContext;
import org.ietf.jgss.GSSCredential;
import org.ietf.jgss.GSSManager;
import org.ietf.jgss.Oid;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.security.auth.Subject;
import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.Configuration;
import javax.security.auth.login.LoginContext;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SpnegoAuthHeaderProviderTest {

    private static final String REALM = "EXAMPLE.COM";

    @TempDir
    static Path workDir;

    private static SimpleKdcServer kdc;
    private static Path clientKeytab;
    private static Path serverKeytab;

    @BeforeAll
    static void startKdc() throws Exception {
        kdc = new SimpleKdcServer();
        kdc.setWorkDir(workDir.toFile());
        kdc.setKdcHost("localhost");
        kdc.setKdcRealm(REALM);
        kdc.setAllowUdp(false);
        kdc.setKdcTcpPort(freePort());
        kdc.init();   // writes <workDir>/krb5.conf
        kdc.start();
        clientKeytab = workDir.resolve("svc.keytab");
        serverKeytab = workDir.resolve("http.keytab");
        kdc.createAndExportPrincipals(clientKeytab.toFile(), "svc_spark_explorer");
        kdc.createAndExportPrincipals(serverKeytab.toFile(), "HTTP/localhost");
        // Read by Krb5LoginModule with refreshKrb5Config=true
        System.setProperty("java.security.krb5.conf", workDir.resolve("krb5.conf").toString());
    }

    @AfterAll
    static void stopKdc() throws Exception {
        kdc.stop();
        System.clearProperty("java.security.krb5.conf");
    }

    @Test
    void producesTokenAcceptedByTheHttpService() throws Exception {
        SpnegoAuthHeaderProvider provider = new SpnegoAuthHeaderProvider(
                "svc_spark_explorer@" + REALM, clientKeytab.toString(), Duration.ofHours(1));

        String header = provider.authorizationHeader(URI.create("http://localhost:8998/sessions")).orElseThrow();

        assertTrue(header.startsWith("Negotiate "));
        byte[] token = Base64.getDecoder().decode(header.substring("Negotiate ".length()));
        assertEquals("svc_spark_explorer@" + REALM, acceptAsHttpService(token));
    }

    @Test
    void missingKeytabIsReportedAsLivyException() {
        SpnegoAuthHeaderProvider provider = new SpnegoAuthHeaderProvider(
                "svc_spark_explorer@" + REALM, workDir.resolve("missing.keytab").toString(), Duration.ofHours(1));

        LivyException e = assertThrows(LivyException.class,
                () -> provider.authorizationHeader(URI.create("http://localhost:8998/sessions")));
        assertEquals(401, e.getStatus());
    }

    @Test
    void principalAndKeytabAreRequired() {
        assertThrows(IllegalStateException.class, () -> new SpnegoAuthHeaderProvider(null, "/k", Duration.ofHours(1)));
    }

    /** Server side of SPNEGO, as Livy's AuthenticationFilter does it. */
    private static String acceptAsHttpService(byte[] token) throws Exception {
        Map<String, String> options = Map.of("useKeyTab", "true", "keyTab", serverKeytab.toString(),
                "principal", "HTTP/localhost@" + REALM, "storeKey", "true", "doNotPrompt", "true",
                "isInitiator", "false", "refreshKrb5Config", "true");
        Configuration config = new Configuration() {
            @Override
            public AppConfigurationEntry[] getAppConfigurationEntry(String name) {
                return new AppConfigurationEntry[]{new AppConfigurationEntry("com.sun.security.auth.module.Krb5LoginModule",
                        AppConfigurationEntry.LoginModuleControlFlag.REQUIRED, options)};
            }
        };
        LoginContext login = new LoginContext("http-acceptor", new Subject(), null, config);
        login.login();
        return Subject.callAs(login.getSubject(), () -> {
            GSSManager manager = GSSManager.getInstance();
            Oid spnego = new Oid("1.3.6.1.5.5.2");
            GSSCredential credential = manager.createCredential(null, GSSCredential.INDEFINITE_LIFETIME, spnego, GSSCredential.ACCEPT_ONLY);
            GSSContext context = manager.createContext(credential);
            context.acceptSecContext(token, 0, token.length);
            assertTrue(context.isEstablished());
            return context.getSrcName().toString();
        });
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
```

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dtest=SpnegoAuthHeaderProviderTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL — `cannot find symbol: class SpnegoAuthHeaderProvider`. Если компиляция падает на API Kerby (`createAndExportPrincipals`, `setKdcTcpPort`), сверьте сигнатуры с `SimpleKdcServer` в `kerb-simplekdc-2.1.2.jar` (`javap -cp ~/.m2/repository/org/apache/kerby/kerb-simplekdc/2.1.2/kerb-simplekdc-2.1.2.jar org.apache.kerby.kerberos.kerb.server.SimpleKdcServer`) и поправьте тест, не меняя проверяемое поведение.

- [ ] **Step 3: Implement the provider**

`backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine/livy/SpnegoAuthHeaderProvider.java`:

```java
package org.apache.hadoop.explorer.spark.service.engine.livy;

import org.ietf.jgss.GSSContext;
import org.ietf.jgss.GSSException;
import org.ietf.jgss.GSSManager;
import org.ietf.jgss.GSSName;
import org.ietf.jgss.Oid;

import javax.security.auth.Subject;
import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.Configuration;
import javax.security.auth.login.LoginContext;
import javax.security.auth.login.LoginException;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.locks.ReentrantLock;

/**
 * SPNEGO (RFC 4559) client for Livy with livy.server.auth.type = kerberos: keytab login through
 * Krb5LoginModule, a fresh service ticket for HTTP/<livy host> per request. No Hadoop UGI involved.
 * Subject.callAs works on Java 21 (delegates to doAs) and on newer JDKs where GSS reads Subject.current().
 */
public final class SpnegoAuthHeaderProvider implements LivyAuthHeaderProvider {

    private static final String SPNEGO_OID = "1.3.6.1.5.5.2";

    private final String principal;
    private final String keytab;
    private final Duration reloginInterval;
    private final ReentrantLock loginLock = new ReentrantLock();
    private volatile Subject subject;
    private volatile Instant loggedInAt = Instant.EPOCH;

    public SpnegoAuthHeaderProvider(String principal, String keytab, Duration reloginInterval) {
        if (principal == null || principal.isBlank() || keytab == null || keytab.isBlank()) {
            throw new IllegalStateException("livy.auth=spnego требует livy.principal и livy.keytab");
        }
        this.principal = principal;
        this.keytab = keytab;
        this.reloginInterval = reloginInterval;
    }

    @Override
    public Optional<String> authorizationHeader(URI target) {
        Subject current = currentSubject();
        try {
            byte[] token = Subject.callAs(current, () -> initToken(target.getHost()));
            return Optional.of("Negotiate " + Base64.getEncoder().encodeToString(token));
        } catch (CompletionException e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            throw new LivyException(401, "SPNEGO: не удалось получить билет для HTTP/" + target.getHost()
                    + " от имени " + principal + ": " + cause.getMessage(), cause);
        }
    }

    private static byte[] initToken(String host) throws GSSException {
        GSSManager manager = GSSManager.getInstance();
        GSSName server = manager.createName("HTTP@" + host, GSSName.NT_HOSTBASED_SERVICE);
        GSSContext context = manager.createContext(server, new Oid(SPNEGO_OID), null, GSSContext.DEFAULT_LIFETIME);
        try {
            context.requestMutualAuth(false);
            context.requestCredDeleg(false);
            return context.initSecContext(new byte[0], 0, 0);
        } finally {
            context.dispose();
        }
    }

    private Subject currentSubject() {
        Subject current = subject;
        if (current != null && Instant.now().isBefore(loggedInAt.plus(reloginInterval))) {
            return current;
        }
        loginLock.lock();
        try {
            if (subject == null || !Instant.now().isBefore(loggedInAt.plus(reloginInterval))) {
                subject = login();
                loggedInAt = Instant.now();
            }
            return subject;
        } finally {
            loginLock.unlock();
        }
    }

    private Subject login() {
        Map<String, String> options = Map.of(
                "useKeyTab", "true",
                "keyTab", keytab,
                "principal", principal,
                "storeKey", "true",
                "doNotPrompt", "true",
                "isInitiator", "true",
                "refreshKrb5Config", "true");
        Configuration config = new Configuration() {
            @Override
            public AppConfigurationEntry[] getAppConfigurationEntry(String name) {
                return new AppConfigurationEntry[]{new AppConfigurationEntry("com.sun.security.auth.module.Krb5LoginModule",
                        AppConfigurationEntry.LoginModuleControlFlag.REQUIRED, options)};
            }
        };
        try {
            LoginContext context = new LoginContext("hadoop-explorer-livy", new Subject(), null, config);
            context.login();
            return context.getSubject();
        } catch (LoginException e) {
            throw new LivyException(401, "Kerberos-вход " + principal + " по keytab " + keytab + " не выполнен: " + e.getMessage(), e);
        }
    }
}
```

- [ ] **Step 4: Run it to verify it passes**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dtest=SpnegoAuthHeaderProviderTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Tests run: 3, Failures: 0`. Ошибка `Receive timed out` означает, что JDK пошел к KDC по UDP: проверьте, что в `<workDir>/krb5.conf` есть `udp_preference_limit = 1`, и при отсутствии допишите его в тесте после `kdc.init()`.

- [ ] **Step 5: Wire `livy.auth: spnego` into the registry — test first**

`backend/spark/src/test/java/org/apache/hadoop/explorer/spark/service/engine/SparkEngineRegistryTest.java`:

```java
package org.apache.hadoop.explorer.spark.service.engine;

import org.apache.hadoop.explorer.spark.config.SparkProperties;
import org.apache.hadoop.explorer.spark.service.engine.livy.LivyAuthHeaderProvider;
import org.apache.hadoop.explorer.spark.service.engine.livy.LivySparkEngine;
import org.apache.hadoop.explorer.spark.service.engine.livy.SpnegoAuthHeaderProvider;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SparkEngineRegistryTest {

    private final SparkEngineRegistry registry = new SparkEngineRegistry(new SparkProperties());

    private static SparkProperties.SparkClusterConfig cluster(boolean mock) {
        SparkProperties.SparkClusterConfig c = new SparkProperties.SparkClusterConfig();
        c.setId(mock ? "mock" : "real");
        c.setType("livy");
        c.setLivyUrl("http://livy.company.local:8998");
        c.setMockStorage(mock);
        return c;
    }

    @Test
    void mockStorageUsesEmulator() {
        assertSame(registry.mock(), registry.forCluster(cluster(true)));
    }

    @Test
    void realClusterUsesLivy() {
        assertInstanceOf(LivySparkEngine.class, registry.forCluster(cluster(false)));
    }

    @Test
    void authModes() {
        SparkProperties.SparkClusterConfig c = cluster(false);
        assertSame(LivyAuthHeaderProvider.NONE, registry.authFor(c));

        c.getLivy().setAuth("spnego");
        c.getLivy().setPrincipal("svc_spark_explorer@COMPANY.LOCAL");
        c.getLivy().setKeytab("/etc/security/keytabs/spark-explorer.keytab");
        assertInstanceOf(SpnegoAuthHeaderProvider.class, registry.authFor(c));

        c.getLivy().setAuth("basic");
        assertThrows(IllegalStateException.class, () -> registry.authFor(c));
    }
}
```

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dtest=SparkEngineRegistryTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL в `authModes` — `IllegalStateException: ... неизвестное значение spnego`.

- [ ] **Step 6: Add the `spnego` branch**

В `SparkEngineRegistry.authFor` добавить импорт `org.apache.hadoop.explorer.spark.service.engine.livy.SpnegoAuthHeaderProvider` и заменить `switch` на:

```java
        return switch (auth) {
            case "none" -> LivyAuthHeaderProvider.NONE;
            case "spnego" -> new SpnegoAuthHeaderProvider(cluster.getLivy().getPrincipal(), cluster.getLivy().getKeytab(),
                    Duration.ofMinutes(cluster.getLivy().getReloginIntervalMinutes()));
            default -> throw new IllegalStateException("spark.clusters[" + cluster.getId() + "].livy.auth: неизвестное значение " + auth);
        };
```

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Failures: 0`.

- [ ] **Step 7: Update documentation**

1. `docs/CONFIGURATION.md`, таблица раздела 6.1 (задача 6): строку `livy.auth` заменить и добавить строки:

```markdown
| `livy.auth` | `none` | `none` — без заголовка `Authorization`; `spnego` — `Authorization: Negotiate <токен>` на каждый запрос, SPN `HTTP/<хост из livy-url>` | Livy с `livy.server.auth.type = kerberos` |
| `livy.principal`, `livy.keytab` | — | Principal и keytab сервиса для `spnego`; путь к `krb5.conf` берется из JVM-параметра `-Djava.security.krb5.conf` | Обязательны при `livy.auth: spnego` |
| `livy.relogin-interval-minutes` | `60` | Через сколько минут сервис заново входит по keytab | Короткое время жизни TGT в realm |
```

После таблицы добавить абзац: «При `livy.auth: spnego` служебный principal должен входить в `livy.superusers` Livy: иначе Livy отклонит `proxyUser`, отличный от аутентифицированного пользователя [проверить на стенде: текст ответа Livy].»

2. `docs/spark-admin-guide.md`: в пункте задачи 6 фразу «Аутентификация к Livy — только `livy.auth: none`.» заменить на «Аутентификация к Livy — `livy.auth: none` или `spnego` (keytab сервиса, см. CONFIGURATION.md, раздел 6.1).» В таблицу «5.2 Типовые ошибки» добавить:

```markdown
| `502`, `SPNEGO: не удалось получить билет для HTTP/<host>` | Нет principal `HTTP/<host>` в KDC или `livy-url` указывает на алиас, а не на имя хоста из SPN | Укажите в `livy-url` имя хоста, на которое выписан `HTTP/...` principal Livy |
| `502`, `Kerberos-вход ... по keytab ... не выполнен` | Keytab не читается сервисом или не содержит `livy.principal` | `klist -kt <keytab>` от пользователя сервиса; права файла `0400` |
```

- [ ] **Step 8: Commit (только по команде пользователя)**

```bash
git add backend/spark/pom.xml \
        backend/spark/src/main/java/org/apache/hadoop/explorer/spark/config/SparkProperties.java \
        backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/engine \
        backend/spark/src/test/java/org/apache/hadoop/explorer/spark/service/engine \
        docs/CONFIGURATION.md docs/spark-admin-guide.md
git commit -m "feat(spark): authenticate to Livy with SPNEGO from a service keytab"
```

---

### Task 8: Spark — жизненный цикл сессий (состояние из Livy, остановка, TTL, выход), каталог через сессию, демо-стенд

**Files:**
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/config/SparkProperties.java` (`closeSessionsOnLogout`)
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/repository/SparkSessionRepository.java`
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/SparkSessionManager.java` (методы `getActiveSessions`, `getSession`, `stopSession`, `cleanupIdleSessions`, новые `refreshFromEngine`, `deleteRemoteSession`, `onUserLoggedOut`)
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/SparkCatalogService.java` (полная замена)
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/controller/CatalogController.java:51-85`
- Test: `backend/spark/src/test/java/org/apache/hadoop/explorer/spark/LivyLifecycleIntegrationTest.java`
- Modify: `demo/spark/livy/entrypoint.sh:128`, `demo/spark/application-demo.yml`, `demo/spark/README.md`
- Modify: `docs/spark-admin-guide.md`, `docs/spark-user-guide.md`, `docs/CONFIGURATION.md`, `docs/ARCHITECTURE.md`, `backend/spark/README.md`

**Interfaces:**
- Consumes: `UserLoggedOutEvent(String username)` (задача 4); `SparkEngine#refreshSession/deleteSession/execute/remote()`, `SparkEngineRegistry#forCluster/mock()` (задачи 5–6); `LivyException`.
- Produces:
  - `SparkProperties#isCloseSessionsOnLogout()` (по умолчанию `true`).
  - `SparkSessionRepository#findFirstByUsernameAndClusterIdAndStatusInOrderByLastActivityAtDesc(String username, String clusterId, Collection<String> statuses): Optional<SparkSessionRecord>`.
  - `SparkSessionManager#onUserLoggedOut(UserLoggedOutEvent)` (`@EventListener`, асинхронно в пуле менеджера).
  - `SparkCatalogService` — `getDatabases(cluster, username, metastoreId, refresh)`, `getTables(cluster, username, database, metastoreId, refresh)`, `getColumns(cluster, username, database, table, metastoreId, refresh)`; без активной сессии на реальном кластере — `ResponseStatusException(409)`.

- [ ] **Step 1: Write the failing integration test (Spring + WireMock Livy)**

`backend/spark/src/test/java/org/apache/hadoop/explorer/spark/LivyLifecycleIntegrationTest.java`:

```java
package org.apache.hadoop.explorer.spark;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import org.apache.hadoop.explorer.common.auth.UserLoggedOutEvent;
import org.apache.hadoop.explorer.spark.dto.CreateSessionRequest;
import org.apache.hadoop.explorer.spark.model.SparkSessionRecord;
import org.apache.hadoop.explorer.spark.repository.SparkSessionRepository;
import org.apache.hadoop.explorer.spark.service.SparkSessionManager;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.http.MediaType;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

// WireMock.get/post/delete clash with the MockMvc builders: WireMock stubs are written fully qualified
import static com.github.tomakehurst.wiremock.client.WireMock.deleteRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
class LivyLifecycleIntegrationTest {

    // Started before the Spring context reads livy-url
    static final WireMockServer LIVY = new WireMockServer(wireMockConfig().dynamicPort());

    static {
        LIVY.start();
    }

    // Spring Boot binds a list from one property source only: the cluster is described completely here
    @DynamicPropertySource
    static void livyCluster(DynamicPropertyRegistry registry) {
        registry.add("spark.clusters[0].id", () -> "livy-it");
        registry.add("spark.clusters[0].name", () -> "Livy IT");
        registry.add("spark.clusters[0].type", () -> "livy");
        registry.add("spark.clusters[0].livy-url", LIVY::baseUrl);
        registry.add("spark.clusters[0].mock-storage", () -> "false");
        registry.add("spark.clusters[0].livy.poll-interval-ms", () -> "20");
        registry.add("spark.clusters[0].resource-profiles[0].id", () -> "small");
        registry.add("spark.clusters[0].resource-profiles[0].name", () -> "Small");
    }

    @AfterAll
    static void stopLivy() {
        LIVY.stop();
    }

    @Autowired private MockMvc mockMvc;
    @Autowired private ObjectMapper objectMapper;
    @Autowired private SparkSessionRepository sessionRepository;
    @Autowired private SparkSessionManager sessionManager;
    @Autowired private ApplicationEventPublisher eventPublisher;

    @BeforeEach
    void resetLivy() {
        LIVY.resetAll();
    }

    private String createSession(int livyId) throws Exception {
        LIVY.stubFor(WireMock.post("/sessions").willReturn(okJson("{\"id\":" + livyId + ",\"appId\":null,\"state\":\"starting\"}")));
        CreateSessionRequest request = new CreateSessionRequest("livy-it", "spark-3.5.1", "hive-prod", "root.analytics",
                "small", "pyspark", null, null, null, List.of(), List.of(), List.of(), Map.of());
        String body = mockMvc.perform(post("/api/v1/sessions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status", is("starting")))
                .andReturn().getResponse().getContentAsString();
        return objectMapper.readTree(body).path("id").asText();
    }

    private static void stubLivySession(int livyId, String state) {
        LIVY.stubFor(WireMock.get("/sessions/" + livyId).willReturn(okJson(
                "{\"id\":" + livyId + ",\"appId\":\"application_1_00" + livyId + "\",\"state\":\"" + state + "\"}")));
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(50);
        }
        assertTrue(condition.getAsBoolean(), "condition not reached in 5 s");
    }

    @Test
    @WithMockUser(username = "data_engineer", roles = {"USER"})
    void sessionStateAndAppIdComeFromLivy() throws Exception {
        String sessionId = createSession(11);
        stubLivySession(11, "idle");

        mockMvc.perform(get("/api/v1/sessions/" + sessionId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status", is("idle")))
                .andExpect(jsonPath("$.yarn_application_id", is("application_1_0011")));
    }

    @Test
    @WithMockUser(username = "data_engineer", roles = {"USER"})
    void stopDeletesLivySession() throws Exception {
        String sessionId = createSession(12);
        LIVY.stubFor(WireMock.delete("/sessions/12").willReturn(okJson("{\"msg\":\"deleted\"}")));

        mockMvc.perform(delete("/api/v1/sessions/" + sessionId)).andExpect(status().isOk());

        LIVY.verify(deleteRequestedFor(urlEqualTo("/sessions/12")));
    }

    @Test
    @WithMockUser(username = "data_engineer", roles = {"USER"})
    void idleTtlDeletesLivySession() throws Exception {
        String sessionId = createSession(13);
        LIVY.stubFor(WireMock.delete("/sessions/13").willReturn(okJson("{\"msg\":\"deleted\"}")));
        SparkSessionRecord record = sessionRepository.findById(sessionId).orElseThrow();
        record.setStatus("idle");
        record.setLastActivityAt(Instant.now().minus(Duration.ofHours(3)));
        sessionRepository.save(record);

        sessionManager.cleanupIdleSessions();

        LIVY.verify(deleteRequestedFor(urlEqualTo("/sessions/13")));
        assertEquals("killed", sessionRepository.findById(sessionId).orElseThrow().getStatus());
    }

    @Test
    @WithMockUser(username = "data_engineer", roles = {"USER"})
    void logoutClosesUserSessions() throws Exception {
        String sessionId = createSession(14);
        LIVY.stubFor(WireMock.delete("/sessions/14").willReturn(okJson("{\"msg\":\"deleted\"}")));

        eventPublisher.publishEvent(new UserLoggedOutEvent("data_engineer"));

        await(() -> "killed".equals(sessionRepository.findById(sessionId).orElseThrow().getStatus()));
        LIVY.verify(deleteRequestedFor(urlEqualTo("/sessions/14")));
    }

    @Test
    @WithMockUser(username = "catalog_user", roles = {"USER"})
    void catalogRunsShowDatabasesInUserSession() throws Exception {
        mockMvc.perform(get("/api/v1/catalog/livy-it/databases").param("refresh", "true"))
                .andExpect(status().isConflict());

        String sessionId = createSession(15);
        SparkSessionRecord record = sessionRepository.findById(sessionId).orElseThrow();
        record.setStatus("idle");
        sessionRepository.save(record);
        stubLivySession(15, "idle");
        LIVY.stubFor(WireMock.post("/sessions/15/statements").willReturn(okJson("{\"id\":0,\"state\":\"waiting\",\"progress\":0.0}")));
        LIVY.stubFor(WireMock.get("/sessions/15/statements/0").willReturn(okJson("""
                {"id":0,"state":"available","progress":1.0,"output":{"status":"ok","data":{"application/json":{
                  "schema":{"type":"struct","fields":[{"name":"namespace","type":"string","nullable":false,"metadata":{}}]},
                  "data":[["default"],["analytics"]]}}}}""")));

        mockMvc.perform(get("/api/v1/catalog/livy-it/databases").param("refresh", "true"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", contains("default", "analytics")));
        LIVY.verify(postRequestedFor(urlEqualTo("/sessions/15/statements"))
                .withRequestBody(matchingJsonPath("$.code", equalTo("SHOW DATABASES")))
                .withRequestBody(matchingJsonPath("$.kind", equalTo("sql"))));
    }
}
```

- [ ] **Step 2: Run it to verify it fails**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dtest=LivyLifecycleIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL — `sessionStateAndAppIdComeFromLivy`: `status` остается `starting`; `stopDeletesLivySession`, `idleTtlDeletesLivySession`, `logoutClosesUserSessions`: `Expected at least one request matching DELETE /sessions/1x`; `catalogRunsShowDatabasesInUserSession`: 200 вместо 409.

- [ ] **Step 3: Add the repository query and the logout switch**

`SparkSessionRepository`: добавить импорт `java.util.Collection` и метод:

```java
    Optional<SparkSessionRecord> findFirstByUsernameAndClusterIdAndStatusInOrderByLastActivityAtDesc(
            String username, String clusterId, Collection<String> statuses);
```

`SparkProperties` (корневой класс): добавить

```java
    private boolean closeSessionsOnLogout = true;

    public boolean isCloseSessionsOnLogout() {
        return closeSessionsOnLogout;
    }

    public void setCloseSessionsOnLogout(boolean closeSessionsOnLogout) {
        this.closeSessionsOnLogout = closeSessionsOnLogout;
    }
```

- [ ] **Step 4: Sync state, delete in Livy on stop/TTL/logout**

В `SparkSessionManager` (версия из задачи 5):
- добавить импорты `org.apache.hadoop.explorer.common.auth.UserLoggedOutEvent`, `org.apache.hadoop.explorer.spark.service.engine.livy.LivyException`, `org.springframework.context.event.EventListener`;
- методы `getActiveSessions` и `getSession` заменить на:

```java
    public List<SessionResponse> getActiveSessions(String username) {
        return sessionRepository.findByUsernameAndStatusNotInOrderByCreatedAtDesc(username, List.of("dead", "killed"))
                .stream()
                .map(this::refreshFromEngine)
                .map(this::toResponse)
                .toList();
    }

    public Optional<SessionResponse> getSession(String sessionId, String username) {
        return sessionRepository.findByIdAndUsername(sessionId, username)
                .map(this::refreshFromEngine)
                .map(this::toResponse);
    }
```

- метод `stopSession` заменить на:

```java
    public boolean stopSession(String sessionId, String username, boolean isAdmin) {
        Optional<SparkSessionRecord> opt = sessionRepository.findById(sessionId);
        if (opt.isEmpty()) return false;
        SparkSessionRecord rec = opt.get();
        if (!isAdmin && !rec.getUsername().equals(username)) return false;

        deleteRemoteSession(rec);
        rec.setStatus("killed");
        rec.setStoppedAt(Instant.now());
        sessionRepository.save(rec);
        return true;
    }
```

- метод `cleanupIdleSessions` заменить на:

```java
    @Scheduled(fixedRate = 60000)
    public void cleanupIdleSessions() {
        Instant threshold = Instant.now().minusSeconds(sparkProperties.getSessionTtlMinutes() * 60L);
        for (SparkSessionRecord s : sessionRepository.findAll()) {
            if ("idle".equalsIgnoreCase(s.getStatus()) && s.getLastActivityAt().isBefore(threshold)) {
                log.info("Завершение неактивной сессии Spark: {}", s.getId());
                deleteRemoteSession(s);
                s.setStatus("killed");
                s.setStoppedAt(Instant.now());
                sessionRepository.save(s);
            }
        }
    }

    /** POST /api/v1/auth/logout closes the user's sessions in all browsers (spark.close-sessions-on-logout). */
    @EventListener
    public void onUserLoggedOut(UserLoggedOutEvent event) {
        if (!sparkProperties.isCloseSessionsOnLogout()) {
            return;
        }
        // Off the logout request thread: an unreachable Livy must not delay the logout response
        executor.submit(() -> {
            for (SparkSessionRecord s : sessionRepository.findByUsernameAndStatusNotInOrderByCreatedAtDesc(
                    event.username(), List.of("dead", "killed"))) {
                log.info("Закрытие сессии Spark {} после выхода пользователя {}", s.getId(), event.username());
                stopSession(s.getId(), event.username(), false);
            }
        });
    }

    /** Pulls the state and YARN application id from Livy; on failure the stored state is kept. */
    private SparkSessionRecord refreshFromEngine(SparkSessionRecord record) {
        if (record.getLivySessionId() == null || TERMINAL_SESSION_STATES.contains(record.getStatus())) {
            return record;
        }
        Optional<SparkProperties.SparkClusterConfig> cluster = clusterService.findCluster(record.getClusterId());
        if (cluster.isEmpty()) {
            return record;
        }
        SparkEngine engine = engines.forCluster(cluster.get());
        if (!engine.remote()) {
            return record;
        }
        try {
            SparkEngine.SessionHandle handle = engine.refreshSession(record.getLivySessionId());
            boolean stateChanged = !handle.state().equals(record.getStatus());
            boolean appIdChanged = handle.appId() != null && !handle.appId().equals(record.getYarnApplicationId());
            if (!stateChanged && !appIdChanged) {
                return record;
            }
            record.setStatus(handle.state());
            if (handle.appId() != null) {
                record.setYarnApplicationId(handle.appId());
            }
            if (TERMINAL_SESSION_STATES.contains(handle.state())) {
                record.setStoppedAt(Instant.now());
            }
            return sessionRepository.save(record);
        } catch (LivyException e) {
            log.warn("Состояние сессии Spark {} не обновлено из Livy: {}", record.getId(), e.getMessage());
            return record;
        }
    }

    /** A Livy failure is logged, not thrown: the session would otherwise stay "alive" in the UI forever. */
    private void deleteRemoteSession(SparkSessionRecord record) {
        if (record.getLivySessionId() == null) {
            return;
        }
        clusterService.findCluster(record.getClusterId())
                .map(engines::forCluster)
                .filter(SparkEngine::remote)
                .ifPresent(engine -> {
                    try {
                        engine.deleteSession(record.getLivySessionId());
                    } catch (LivyException e) {
                        log.warn("Сессия Livy #{} не удалена: {}. Livy закроет ее по livy.server.session.timeout",
                                record.getLivySessionId(), e.getMessage());
                    }
                });
    }
```

- [ ] **Step 5: Real catalog through the user's session**

Заменить содержимое `SparkCatalogService.java` целиком:

```java
package org.apache.hadoop.explorer.spark.service;

import org.apache.hadoop.explorer.spark.config.SparkProperties;
import org.apache.hadoop.explorer.spark.dto.ColumnMetadata;
import org.apache.hadoop.explorer.spark.model.SparkSessionRecord;
import org.apache.hadoop.explorer.spark.repository.SparkSessionRepository;
import org.apache.hadoop.explorer.spark.service.engine.SparkEngine;
import org.apache.hadoop.explorer.spark.service.engine.SparkEngineRegistry;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Catalog tree. Emulator clusters answer from MockSparkEngine; Livy clusters run SHOW/DESCRIBE as
 * kind=sql statements in the user's active session, so the user's own metastore permissions apply.
 */
@Service
public class SparkCatalogService {

    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z0-9_]+");
    private static final List<String> ACTIVE_STATES = List.of("idle", "busy");

    private final SparkEngineRegistry engines;
    private final SparkSessionRepository sessionRepository;
    private final Map<String, Object> cache = new ConcurrentHashMap<>();

    public SparkCatalogService(SparkEngineRegistry engines, SparkSessionRepository sessionRepository) {
        this.engines = engines;
        this.sessionRepository = sessionRepository;
    }

    public List<String> getDatabases(SparkProperties.SparkClusterConfig cluster, String username, String metastoreId, boolean refresh) {
        return cached(cluster.getId() + ":" + username + ":" + metastoreId + ":dbs", refresh, () -> {
            if (!engines.forCluster(cluster).remote()) {
                return engines.mock().getDatabases();
            }
            return column(runInUserSession(cluster, username, "SHOW DATABASES"), "namespace");
        });
    }

    public List<String> getTables(SparkProperties.SparkClusterConfig cluster, String username, String database, String metastoreId, boolean refresh) {
        return cached(cluster.getId() + ":" + username + ":" + database + ":" + metastoreId + ":tables", refresh, () -> {
            if (!engines.forCluster(cluster).remote()) {
                return engines.mock().getTables(database);
            }
            return column(runInUserSession(cluster, username, "SHOW TABLES IN `" + identifier(database) + "`"), "tableName");
        });
    }

    public List<ColumnMetadata> getColumns(SparkProperties.SparkClusterConfig cluster, String username, String database, String table,
                                           String metastoreId, boolean refresh) {
        return cached(cluster.getId() + ":" + username + ":" + database + ":" + table + ":" + metastoreId + ":cols", refresh, () -> {
            if (!engines.forCluster(cluster).remote()) {
                return engines.mock().getColumns(database, table);
            }
            SparkEngine.ExecutionResult result = runInUserSession(cluster, username,
                    "DESCRIBE `" + identifier(database) + "`.`" + identifier(table) + "`");
            List<ColumnMetadata> columns = new ArrayList<>();
            for (List<Object> row : result.rows()) {
                String name = row.get(0) == null ? "" : row.get(0).toString();
                if (name.isBlank() || name.startsWith("#")) {
                    break; // "# Partition Information" and later sections repeat columns
                }
                columns.add(new ColumnMetadata(name, row.size() > 1 && row.get(1) != null ? row.get(1).toString() : ""));
            }
            return columns;
        });
    }

    private SparkEngine.ExecutionResult runInUserSession(SparkProperties.SparkClusterConfig cluster, String username, String sql) {
        SparkSessionRecord session = sessionRepository
                .findFirstByUsernameAndClusterIdAndStatusInOrderByLastActivityAtDesc(username, cluster.getId(), ACTIVE_STATES)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.CONFLICT,
                        "Для просмотра каталога запустите сессию Spark на кластере " + cluster.getName()));
        SparkEngine.ExecutionResult result = engines.forCluster(cluster).execute(session.getLivySessionId(),
                "catalog-" + UUID.randomUUID(), sql, "sql", username, event -> { }, new AtomicBoolean());
        if (!"FINISHED".equals(result.status())) {
            throw new ResponseStatusException(HttpStatus.BAD_GATEWAY, "Spark: " + result.errorMessage());
        }
        return result;
    }

    private static List<String> column(SparkEngine.ExecutionResult result, String name) {
        int index = 0;
        for (int i = 0; i < result.columns().size(); i++) {
            if (result.columns().get(i).name().equals(name)) {
                index = i;
            }
        }
        List<String> values = new ArrayList<>();
        for (List<Object> row : result.rows()) {
            values.add(String.valueOf(row.get(index)));
        }
        return values;
    }

    private static String identifier(String value) {
        if (value == null || !IDENTIFIER.matcher(value).matches()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Недопустимое имя базы или таблицы: " + value);
        }
        return value;
    }

    @SuppressWarnings("unchecked")
    private <T> T cached(String key, boolean refresh, Supplier<T> loader) {
        if (!refresh && cache.containsKey(key)) {
            return (T) cache.get(key);
        }
        T value = loader.get();
        cache.put(key, value);
        return value;
    }
}
```

`CatalogController`: в методах `getDatabases`, `getTables`, `getColumns` передавать имя пользователя. Вызовы заменить на:

```java
        return catalogService.getDatabases(cluster, SecurityUtils.getUsername(authentication), metastoreId, refresh);
```

```java
        return catalogService.getTables(cluster, SecurityUtils.getUsername(authentication), database, metastoreId, refresh);
```

```java
        return catalogService.getColumns(cluster, SecurityUtils.getUsername(authentication), database, table, metastoreId, refresh);
```

- [ ] **Step 6: Run the lifecycle test and the module**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dtest=LivyLifecycleIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Tests run: 5, Failures: 0`.

Run: `make test-spark`
Expected: PASS, `Failures: 0` (перед этим стартер установлен в задаче 4, шаг 4).

- [ ] **Step 7: Turn on impersonation on the demo Livy**

`demo/spark/livy/entrypoint.sh`: строку `livy.impersonation.enabled = false` заменить на

```
livy.impersonation.enabled = true
```

Принципал запуска Livy (`hive/...`) уже разрешен как `hadoop.proxyuser.hive.*` в HDFS-кластерах стенда. SPNEGO на стенде не включается (решение Р5).

`demo/spark/application-demo.yml`: в секцию `spark:` после `results-ttl-hours: 24` добавить `close-sessions-on-logout: true`; в оба кластера (`spark-cluster-1`, `spark-cluster-2`) после `mock-storage: false` добавить:

```yaml
      livy:
        auth: "none"          # SPNEGO needs HTTP/spark-livy principals in demo/infra/kdc (not provisioned)
        proxy-user: true
        session-start-timeout-seconds: 180
```

- [ ] **Step 8: Verify on the demo stand**

Run:

```bash
cd demo/spark && ./start-demo.sh && cd ../..
```

Войти в http://localhost:8004 как `de_user` / `password123`, на кластере `spark-cluster-1` запустить PySpark-сессию, дождаться статуса `Idle`, выполнить `spark.sql("SELECT current_user()").show()`. Затем:

```bash
curl -s http://localhost:8998/sessions | jq -c '.sessions[] | {id, proxyUser, state, appId}'
```

Expected: сессия с `"proxyUser":"de_user"` и `"state":"idle"`; в результате statement — `de_user` [проверить на стенде]. После кнопки выхода в UI повторный `curl` не показывает этой сессии (или показывает `shutting_down`).

- [ ] **Step 9: Update documentation**

1. `docs/spark-admin-guide.md`, раздел 1.1: пункт «- Перевод сессий, простаивающих в статусе `idle` дольше `spark.session-ttl-minutes` (по умолчанию 120 минут), в статус `killed`.» заменить на «- Закрытие сессий: кнопка остановки, простой в статусе `idle` дольше `spark.session-ttl-minutes` (по умолчанию 120 минут, проверка раз в минуту) и выход пользователя (`spark.close-sessions-on-logout`, по умолчанию `true`) удаляют сессию в Livy (`DELETE /sessions/{id}`) и переводят запись в `killed`. Если Livy недоступен, запись все равно переводится в `killed`, а сессию закроет Livy по `livy.server.session.timeout`.» Пункт из задачи 6 «- При `mock-storage: false` и `type: livy` …» заменить на:

```markdown
- При `mock-storage: false` и `type: livy` сессии создаются в Apache Livy (`POST /sessions` с `proxyUser`, очередью и ресурсами профиля), код выполняется как statement (`POST /sessions/{id}/statements`). Состояние сессии (`starting`, `idle`, `busy`, `dead`) и YARN application ID обновляются из Livy при каждом запросе списка сессий. Аутентификация к Livy — `livy.auth: none` или `spnego`.
- Выход пользователя закрывает все его Spark-сессии, в том числе открытые в других вкладках и браузерах: сервис не различает браузерные сессии одного пользователя. Отключение — `spark.close-sessions-on-logout: false`.
```

В «5.2 Типовые ошибки» добавить строку: «| `409` от `/api/v1/catalog/.../databases` | На реальном кластере каталог читается через сессию пользователя, а активной сессии нет | Запустите сессию на этом кластере и обновите дерево каталога |».

2. `docs/spark-user-guide.md`: после раздела «Имперсонация в Livy и YARN (`proxyUser` / `doAs`)» (абзац «Код, отправленный через шлюз, …») добавить: «Дерево каталога (базы, таблицы, колонки) на реальном кластере строится запросами `SHOW DATABASES`, `SHOW TABLES` и `DESCRIBE` в вашей активной сессии: без запущенной сессии дерево показывает сообщение «запустите сессию». После выхода из Spark Explorer ваши сессии закрываются, в том числе открытые в других вкладках.»

3. `docs/CONFIGURATION.md`, раздел 6.1: в блок YAML после `results-ttl-hours: 24` добавить строку `  close-sessions-on-logout: true # Выход пользователя закрывает его сессии в Livy`; комментарий у `session-ttl-minutes` заменить на `# Сессии idle без активности дольше этого срока удаляются в Livy и получают статус killed`.

4. `docs/ARCHITECTURE.md`, раздел 5.4: пункт «- Сессии (`spark_sessions`) создаются через `POST /api/v1/sessions` … выход пользователя (`POST /api/v1/auth/logout`) его сессии не закрывает. …» заменить на:

```markdown
- Сессии (`spark_sessions`) создаются через `POST /api/v1/sessions` и останавливаются через `DELETE /api/v1/sessions/{sessionId}`. Для кластеров Livy `GET /api/v1/sessions` и `GET /api/v1/sessions/{id}` обновляют статус и YARN application ID из `GET /sessions/{livyId}`; ошибка Livy оставляет сохраненный статус. Остановка, `cleanupIdleSessions` (раз в минуту, `idle` дольше `spark.session-ttl-minutes`) и событие `UserLoggedOutEvent` из `common-security-starter` (публикуется `AuthController` после `POST /api/v1/auth/logout`, обрабатывается асинхронно) вызывают `DELETE /sessions/{livyId}`; 404 от Livy считается успешным удалением.
```

Пункт «- Кэш метаданных: `SparkCatalogService` … Данные берутся из `MockSparkEngine`.» заменить на «- Каталог: для кластеров Livy `SparkCatalogService` выполняет `SHOW DATABASES`, `SHOW TABLES IN` и `DESCRIBE` как statement `kind: sql` в последней активной (`idle`/`busy`) сессии пользователя на кластере; без сессии — HTTP 409. Имена баз и таблиц проверяются по `[A-Za-z0-9_]+`. Кэш — `ConcurrentHashMap` процесса с ключом `<cluster>:<user>:...` без TTL, сброс — `?refresh=true`.» Строку таблицы тестов Spark заменить (число — `grep -rc "@Test" backend/spark/src/test | awk -F: '{s+=$2} END {print s}'`):

```markdown
| Spark Explorer | <N> тестов (Java 21) | MockMvc API (кластеры, сессии, statements, пайплайны, воркспейс), статусы `FAILED`/`CANCELLED`, клиент Livy на WireMock (сессии, `proxyUser`, ожидание `idle`, statements `pyspark`/`spark`/`sql`, отмена, ошибки), разбор вывода Livy, SPNEGO-токен против KDC Kerby, жизненный цикл сессий (состояние из Livy, остановка, TTL, выход), каталог через сессию |
```

Строку «HDFS Explorer обращается к NameNode через клиент Hadoop (`hadoop-hdfs-client`), Spark Explorer к Livy не обращается (см. 5.4).» заменить на «HDFS Explorer обращается к NameNode через клиент Hadoop (`hadoop-hdfs-client`), Spark Explorer — к Apache Livy по REST (см. 5.4).» В пункте 4 вводного списка («4. Spark Explorer — … (вызовы Livy пока заменены встроенным эмулятором, см. 5.4).») убрать текст в скобках.

5. `backend/spark/README.md`: строку «- Движки исполнения: клиент REST API Apache Livy и `MockSparkEngine`, …» заменить на «- Движки исполнения: `LivySparkEngine` (REST API Apache Livy, `proxyUser`, SPNEGO) для кластеров с `mock-storage: false` и `MockSparkEngine`, который эмулирует сессии и выполнение на всех трёх языках, для `mock-storage: true`.»

6. `demo/spark/README.md`: пункт «2. Apache Livy Server (порт `8998`):» дополнить строкой «   - Имперсонация включена (`livy.impersonation.enabled = true`): сессии создаются с `proxyUser` вошедшего пользователя. Аутентификация к Livy на стенде не включена.»

- [ ] **Step 10: Commit (только по команде пользователя)**

```bash
git add backend/spark/src/main/java/org/apache/hadoop/explorer/spark \
        backend/spark/src/test/java/org/apache/hadoop/explorer/spark/LivyLifecycleIntegrationTest.java \
        backend/spark/README.md demo/spark \
        docs/spark-admin-guide.md docs/spark-user-guide.md docs/CONFIGURATION.md docs/ARCHITECTURE.md
git commit -m "feat(spark): sync Livy session state, delete sessions on stop, TTL and logout, read catalog via user session"
```

---

### Task 9 (опционально): SQL — LLM для `AiService` через OpenAI-совместимый API с фолбэком на правила

Сейчас: `AiService` строит ответы правилами, `sql.ai.url`/`sql.ai.model` только возвращаются в `/api/v1/ai/status` (`AiService.java:24-35`), `getStatus` всегда отвечает `available: true`. Демо-стенд уже задает `provider: "openai_compatible"` и `url: "http://host.docker.internal:11434/v1"` (`demo/sql/application-demo.yml`).

После задачи: при `sql.ai.provider: openai_compatible` операции `check`, `explain`, `optimize`, `fix`, `generate` отправляются в `POST {url}/chat/completions`; при ошибке, таймауте или ответе не в JSON сервис отвечает правилами и помечает это (`fallback_used: true` в `check`/`generate`, `provider: mock-builtin` во всех ответах). `format` всегда работает правилами. Контракт DTO не меняется.

**Files:**
- Modify: `backend/sql/pom.xml` (test dependency)
- Modify: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/config/SqlProperties.java` (`AiConfig.timeoutSeconds`)
- Create: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/ai/LlmUnavailableException.java`
- Create: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/ai/OpenAiCompatibleClient.java`
- Create: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/ai/SqlAssistantPrompts.java`
- Modify: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/AiService.java` (полная замена)
- Test: `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/AiServiceLlmTest.java`
- Modify: `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/SqlIntegrationTest.java:132-134`
- Modify: `demo/sql/application-demo.yml` (`sql.ai`), `demo/sql/README.md`
- Modify: `docs/CONFIGURATION.md` (5.3), `docs/sql-admin-guide.md`, `docs/sql-user-guide.md` (разделы 1, 10, 12), `docs/ARCHITECTURE.md` (5.3)

**Interfaces:**
- Consumes: DTO `AIStatusResponse`, `AICheckResponse`, `AIIssue`, `AIExplainResponse`, `AIOptimizeResponse`, `AIFixResponse`, `AIFormatResponse`, `AIGenerateResponse` (без изменений); `SqlProperties.AiConfig` (`enabled`, `url`, `model`, `apiKey`, `provider`).
- Produces:
  - `SqlProperties.AiConfig#getTimeoutSeconds()` (по умолчанию 30).
  - `class LlmUnavailableException extends Exception` — `(String message)`, `(String message, Throwable cause)`.
  - `class OpenAiCompatibleClient` — `OpenAiCompatibleClient(SqlProperties.AiConfig, ObjectMapper)`; `JsonNode completeJson(String systemPrompt, String userPrompt) throws LlmUnavailableException`; `double ping() throws LlmUnavailableException` (мс); `static String stripCodeFence(String)`.
  - `final class SqlAssistantPrompts` — константы `CHECK`, `EXPLAIN`, `OPTIMIZE`, `FIX`, `GENERATE`; `static String userMessage(ObjectMapper, String dialect, String sql, Map<String,Object> context, String extra)`.
  - `AiService(SqlProperties, ObjectMapper)`; константы `RULES_PROVIDER = "mock-builtin"`, `RULES_MODEL = "builtin-rules"`, `LLM_PROVIDER = "openai_compatible"`.

- [ ] **Step 1: Add WireMock to the SQL module and the timeout setting**

`backend/sql/pom.xml`, после `testcontainers-junit-jupiter`:

```xml
        <dependency>
            <groupId>org.wiremock</groupId>
            <artifactId>wiremock-standalone</artifactId>
            <version>3.13.2</version>
            <scope>test</scope>
        </dependency>
```

`SqlProperties.AiConfig`: после `private String provider = "mock-builtin";` добавить `private int timeoutSeconds = 30;` и аксессоры:

```java
        public int getTimeoutSeconds() {
            return timeoutSeconds;
        }

        public void setTimeoutSeconds(int timeoutSeconds) {
            this.timeoutSeconds = timeoutSeconds;
        }
```

- [ ] **Step 2: Write the failing WireMock test**

`backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/AiServiceLlmTest.java`:

````java
package org.apache.hadoop.explorer.sql.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import org.apache.hadoop.explorer.sql.config.SqlProperties;
import org.apache.hadoop.explorer.sql.dto.AICheckResponse;
import org.apache.hadoop.explorer.sql.dto.AIFixResponse;
import org.apache.hadoop.explorer.sql.dto.AIGenerateResponse;
import org.apache.hadoop.explorer.sql.dto.AIStatusResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.util.List;
import java.util.Map;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AiServiceLlmTest {

    @RegisterExtension
    static WireMockExtension llm = WireMockExtension.newInstance().options(wireMockConfig().dynamicPort()).build();

    private final ObjectMapper mapper = new ObjectMapper();

    private AiService service(String apiKey, int timeoutSeconds) {
        SqlProperties properties = new SqlProperties();
        properties.getAi().setProvider("openai_compatible");
        properties.getAi().setUrl(llm.baseUrl() + "/v1");
        properties.getAi().setModel("qwen-test");
        properties.getAi().setApiKey(apiKey);
        properties.getAi().setTimeoutSeconds(timeoutSeconds);
        return new AiService(properties, mapper);
    }

    private String chat(String content) throws Exception {
        return mapper.writeValueAsString(Map.of("choices",
                List.of(Map.of("index", 0, "message", Map.of("role", "assistant", "content", content)))));
    }

    @Test
    void generateUsesModelAnswer() throws Exception {
        llm.stubFor(post("/v1/chat/completions").willReturn(okJson(chat(
                "{\"generated_sql\":\"SELECT 1\",\"explanation\":\"тест\",\"tables_used\":[\"t\"]}"))));

        AIGenerateResponse response = service("", 5).generateQuery("покажи что-нибудь", "trino", Map.of());

        assertEquals("SELECT 1", response.generatedSql());
        assertEquals(List.of("t"), response.tablesUsed());
        assertFalse(response.fallbackUsed());
        assertEquals("qwen-test", response.model());
        assertEquals("openai_compatible", response.provider());
        llm.verify(postRequestedFor(urlEqualTo("/v1/chat/completions"))
                .withRequestBody(matchingJsonPath("$.model", equalTo("qwen-test")))
                .withRequestBody(matchingJsonPath("$.temperature", equalTo("0"))));
    }

    @Test
    void generateFallsBackToRulesWhenModelFails() {
        llm.stubFor(post("/v1/chat/completions").willReturn(serverError()));

        AIGenerateResponse response = service("", 5).generateQuery("покажи топ пользователей", "trino", Map.of());

        assertTrue(response.fallbackUsed());
        assertEquals("mock-builtin", response.provider());
        assertEquals("builtin-rules", response.model());
        assertTrue(response.generatedSql().contains("analytics.events.user_actions"));
    }

    @Test
    void checkFallsBackOnNonJsonAnswer() throws Exception {
        llm.stubFor(post("/v1/chat/completions").willReturn(okJson(chat("Извините, не могу ответить"))));

        AICheckResponse response = service("", 5).checkQuery("SELECT * FROM orders", "trino", Map.of());

        assertTrue(response.fallbackUsed());
        assertEquals("avoid-select-star-without-limit", response.issues().get(0).rule());
    }

    @Test
    void checkAcceptsCodeFencedJson() throws Exception {
        llm.stubFor(post("/v1/chat/completions").willReturn(okJson(chat("""
                ```json
                {"is_valid": false, "summary": "Нет условия JOIN", "complexity_score": 4, "estimated_notes": [],
                 "issues": [{"line": 1, "column": 15, "end_line": null, "end_column": null, "severity": "error",
                             "category": "syntax", "message": "JOIN без ON", "rule": "join-missing-on", "suggestion": "ON a.id = b.id"}]}
                ```"""))));

        AICheckResponse response = service("", 5).checkQuery("SELECT * FROM a JOIN b", "trino", Map.of());

        assertFalse(response.fallbackUsed());
        assertFalse(response.valid());
        assertEquals(4, response.complexityScore());
        assertEquals("join-missing-on", response.issues().get(0).rule());
    }

    @Test
    void fixWithoutRequiredFieldFallsBack() throws Exception {
        llm.stubFor(post("/v1/chat/completions").willReturn(okJson(chat("{\"explanation\":\"без поля fixed_sql\"}"))));

        AIFixResponse response = service("", 5).fixQuery("SELEC 1", "trino", "syntax error");

        assertEquals("mock-builtin", response.provider());
        assertEquals("SELEC 1;", response.fixedSql());
    }

    @Test
    void apiKeyIsSentAsBearerToken() throws Exception {
        llm.stubFor(post("/v1/chat/completions").willReturn(okJson(chat("{\"fixed_sql\":\"SELECT 1\",\"explanation\":\"ok\"}"))));

        service("secret-key", 5).fixQuery("SELEC 1", "trino", "syntax error");

        llm.verify(postRequestedFor(urlEqualTo("/v1/chat/completions")).withHeader("Authorization", equalTo("Bearer secret-key")));
    }

    @Test
    void slowModelFallsBackAfterTimeout() throws Exception {
        llm.stubFor(post("/v1/chat/completions").willReturn(okJson(chat("{\"generated_sql\":\"SELECT 2\"}")).withFixedDelay(3000)));

        AIGenerateResponse response = service("", 1).generateQuery("заказы", "trino", Map.of());

        assertTrue(response.fallbackUsed());
    }

    @Test
    void statusReflectsModelAvailability() {
        llm.stubFor(get("/v1/models").willReturn(okJson("{\"data\":[{\"id\":\"qwen-test\"}]}")));
        AIStatusResponse up = service("", 5).getStatus();
        assertTrue(up.available());
        assertEquals("qwen-test", up.model());

        llm.stubFor(get("/v1/models").willReturn(serverError()));
        AIStatusResponse down = service("", 5).getStatus();
        assertFalse(down.available());
        assertTrue(down.message().contains("встроенными правилами"), down.message());
    }

    @Test
    void rulesProviderReportsUnavailableModel() {
        AIStatusResponse status = new AiService(new SqlProperties(), mapper).getStatus();

        assertFalse(status.available());
        assertEquals("mock-builtin", status.provider());
        assertEquals("builtin-rules", status.model());
    }
}
````

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=AiServiceLlmTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL — `constructor AiService in class AiService cannot be applied to given types` (нет конструктора `(SqlProperties, ObjectMapper)`).

- [ ] **Step 3: Implement the LLM client and prompts**

`backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/ai/LlmUnavailableException.java`:

```java
package org.apache.hadoop.explorer.sql.service.ai;

/** The model did not answer, timed out or answered something that is not the expected JSON. */
public class LlmUnavailableException extends Exception {

    public LlmUnavailableException(String message) {
        super(message);
    }

    public LlmUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
```

`backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/ai/OpenAiCompatibleClient.java`:

```java
package org.apache.hadoop.explorer.sql.service.ai;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.explorer.sql.config.SqlProperties;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.net.http.HttpClient;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/** Chat Completions API of OpenAI-compatible servers (vLLM, Ollama /v1, LM Studio, OpenAI). */
public class OpenAiCompatibleClient {

    private final RestClient rest;
    private final ObjectMapper mapper;
    private final String model;

    public OpenAiCompatibleClient(SqlProperties.AiConfig config, ObjectMapper mapper) {
        Duration timeout = Duration.ofSeconds(config.getTimeoutSeconds());
        HttpClient http = HttpClient.newBuilder()
                .connectTimeout(timeout.compareTo(Duration.ofSeconds(10)) < 0 ? timeout : Duration.ofSeconds(10))
                .version(HttpClient.Version.HTTP_1_1)
                .build();
        JdkClientHttpRequestFactory factory = new JdkClientHttpRequestFactory(http);
        factory.setReadTimeout(timeout);
        String baseUrl = config.getUrl().endsWith("/") ? config.getUrl().substring(0, config.getUrl().length() - 1) : config.getUrl();
        RestClient.Builder builder = RestClient.builder().baseUrl(baseUrl).requestFactory(factory);
        if (config.getApiKey() != null && !config.getApiKey().isBlank()) {
            builder.defaultHeader(HttpHeaders.AUTHORIZATION, "Bearer " + config.getApiKey());
        }
        this.rest = builder.build();
        this.mapper = mapper;
        this.model = config.getModel();
    }

    public JsonNode completeJson(String systemPrompt, String userPrompt) throws LlmUnavailableException {
        Map<String, Object> body = Map.of(
                "model", model,
                "temperature", 0,
                "messages", List.of(
                        Map.of("role", "system", "content", systemPrompt),
                        Map.of("role", "user", "content", userPrompt)));
        JsonNode response;
        try {
            response = rest.post().uri("/chat/completions").contentType(MediaType.APPLICATION_JSON)
                    .body(body).retrieve().body(JsonNode.class);
        } catch (RestClientException e) {
            throw new LlmUnavailableException("POST /chat/completions: " + e.getMessage(), e);
        }
        String content = response == null ? "" : response.path("choices").path(0).path("message").path("content").asText("");
        if (content.isBlank()) {
            throw new LlmUnavailableException("пустой ответ модели");
        }
        try {
            JsonNode json = mapper.readTree(stripCodeFence(content));
            if (json == null || !json.isObject()) {
                throw new LlmUnavailableException("ответ модели не JSON-объект");
            }
            return json;
        } catch (JsonProcessingException e) {
            throw new LlmUnavailableException("ответ модели не JSON: " + abbreviate(content), e);
        }
    }

    /** Round trip to GET /models in milliseconds. */
    public double ping() throws LlmUnavailableException {
        long start = System.nanoTime();
        try {
            rest.get().uri("/models").retrieve().toBodilessEntity();
        } catch (RestClientException e) {
            throw new LlmUnavailableException("GET /models: " + e.getMessage(), e);
        }
        return (System.nanoTime() - start) / 1_000_000.0;
    }

    /** Models often wrap JSON in ```json ... ``` despite the instruction. */
    public static String stripCodeFence(String content) {
        String text = content.strip();
        if (text.startsWith("```")) {
            int firstNewline = text.indexOf('\n');
            int closing = text.lastIndexOf("```");
            if (firstNewline > 0 && closing > firstNewline) {
                return text.substring(firstNewline + 1, closing).strip();
            }
        }
        return text;
    }

    private static String abbreviate(String text) {
        return text.length() <= 200 ? text : text.substring(0, 200) + "…";
    }
}
```

`backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/ai/SqlAssistantPrompts.java`:

```java
package org.apache.hadoop.explorer.sql.service.ai;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.util.Map;

/** System prompts: each asks for one JSON object whose fields map 1:1 onto the response DTO. */
public final class SqlAssistantPrompts {

    private static final String JSON_ONLY = " Ответь одним JSON-объектом без текста вне JSON. Тексты пиши на русском.";

    public static final String CHECK = "Ты проверяешь SQL-запрос для указанного диалекта на синтаксические ошибки, "
            + "риски производительности и безопасности. Схема ответа: {\"is_valid\": boolean, \"summary\": string, "
            + "\"complexity_score\": integer 1..10, \"estimated_notes\": [string], \"issues\": [{\"line\": integer, "
            + "\"column\": integer, \"end_line\": integer|null, \"end_column\": integer|null, \"severity\": "
            + "\"error\"|\"warning\"|\"info\", \"category\": \"syntax\"|\"performance\"|\"security\"|\"style\", "
            + "\"message\": string, \"rule\": string, \"suggestion\": string|null}]}." + JSON_ONLY;

    public static final String EXPLAIN = "Ты объясняешь, как движок выполнит SQL-запрос указанного диалекта. "
            + "Схема ответа: {\"explanation\": string (Markdown, шаги плана), \"summary\": string, "
            + "\"tables_used\": [string], \"operations\": [string]}." + JSON_ONLY;

    public static final String OPTIMIZE = "Ты оптимизируешь SQL-запрос указанного диалекта, не меняя результат. "
            + "Схема ответа: {\"optimized_sql\": string, \"optimizations\": [string], \"diff_summary\": string}." + JSON_ONLY;

    public static final String FIX = "Ты исправляешь SQL-запрос указанного диалекта по тексту ошибки движка. "
            + "Схема ответа: {\"fixed_sql\": string, \"explanation\": string}." + JSON_ONLY;

    public static final String GENERATE = "Ты пишешь SQL-запрос указанного диалекта по описанию на естественном языке, "
            + "используя только таблицы и колонки из контекста каталога, если он передан. Схема ответа: "
            + "{\"generated_sql\": string, \"explanation\": string, \"tables_used\": [string]}." + JSON_ONLY;

    private SqlAssistantPrompts() {
    }

    public static String userMessage(ObjectMapper mapper, String dialect, String sql, Map<String, Object> context, String extra) {
        StringBuilder message = new StringBuilder("Диалект: ").append(dialect).append('\n');
        if (sql != null) {
            message.append("SQL:\n```sql\n").append(sql).append("\n```\n");
        }
        if (extra != null) {
            message.append(extra).append('\n');
        }
        if (context != null && !context.isEmpty()) {
            try {
                message.append("Контекст каталога (JSON): ").append(mapper.writeValueAsString(context)).append('\n');
            } catch (Exception ignored) {
                // context is optional
            }
        }
        return message.toString();
    }
}
```

- [ ] **Step 4: Replace `AiService`**

Заменить содержимое `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/AiService.java` целиком (правила перенесены без изменений логики в методы `rules*`; модель и провайдер в их ответах — `builtin-rules`/`mock-builtin`):

```java
package org.apache.hadoop.explorer.sql.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.explorer.sql.config.SqlProperties;
import org.apache.hadoop.explorer.sql.dto.*;
import org.apache.hadoop.explorer.sql.service.ai.LlmUnavailableException;
import org.apache.hadoop.explorer.sql.service.ai.OpenAiCompatibleClient;
import org.apache.hadoop.explorer.sql.service.ai.SqlAssistantPrompts;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

@Service
public class AiService {

    static final String RULES_PROVIDER = "mock-builtin";
    static final String RULES_MODEL = "builtin-rules";
    static final String LLM_PROVIDER = "openai_compatible";

    private static final Logger log = LoggerFactory.getLogger(AiService.class);

    private final SqlProperties sqlProperties;
    private final ObjectMapper objectMapper;
    private final OpenAiCompatibleClient llm; // null: rules only

    public AiService(SqlProperties sqlProperties, ObjectMapper objectMapper) {
        this.sqlProperties = sqlProperties;
        this.objectMapper = objectMapper;
        SqlProperties.AiConfig ai = sqlProperties.getAi();
        this.llm = ai.isEnabled() && LLM_PROVIDER.equalsIgnoreCase(ai.getProvider())
                ? new OpenAiCompatibleClient(ai, objectMapper)
                : null;
    }

    public AIStatusResponse getStatus() {
        var ai = sqlProperties.getAi();
        if (llm == null) {
            return new AIStatusResponse(ai.isEnabled(), RULES_PROVIDER, RULES_MODEL, ai.getUrl(), false,
                    "LLM не подключена (sql.ai.provider: " + ai.getProvider() + "), ответы строятся встроенными правилами", null);
        }
        try {
            double latencyMs = llm.ping();
            return new AIStatusResponse(true, ai.getProvider(), ai.getModel(), ai.getUrl(), true,
                    "LLM " + ai.getModel() + " отвечает", latencyMs);
        } catch (LlmUnavailableException e) {
            log.warn("LLM {} недоступна: {}", ai.getUrl(), e.getMessage());
            return new AIStatusResponse(true, ai.getProvider(), ai.getModel(), ai.getUrl(), false,
                    "LLM недоступна (" + e.getMessage() + "), ответы строятся встроенными правилами", null);
        }
    }

    public AICheckResponse checkQuery(String sql, String dialect, Map<String, Object> context) {
        if (llm == null) {
            return rulesCheck(sql, dialect, false);
        }
        long start = System.nanoTime();
        try {
            JsonNode r = llm.completeJson(SqlAssistantPrompts.CHECK, SqlAssistantPrompts.userMessage(objectMapper, dialect, sql, context, null));
            List<AIIssue> issues = new ArrayList<>();
            for (JsonNode n : r.path("issues")) {
                issues.add(new AIIssue(
                        n.path("line").asInt(1),
                        n.path("column").asInt(1),
                        n.hasNonNull("end_line") ? n.get("end_line").asInt() : null,
                        n.hasNonNull("end_column") ? n.get("end_column").asInt() : null,
                        n.path("severity").asText("warning"),
                        n.path("category").asText("style"),
                        n.path("message").asText(""),
                        n.path("rule").asText("llm"),
                        n.hasNonNull("suggestion") ? n.get("suggestion").asText() : null));
            }
            boolean valid = r.has("is_valid")
                    ? r.get("is_valid").asBoolean()
                    : issues.stream().noneMatch(i -> "error".equalsIgnoreCase(i.severity()));
            int score = Math.max(1, Math.min(10, r.path("complexity_score").asInt(1)));
            return new AICheckResponse(valid, issues, r.path("summary").asText(""), score, complexityLevel(score),
                    texts(r.path("estimated_notes")), llmModel(), llmProvider(), elapsedMs(start), false);
        } catch (LlmUnavailableException e) {
            logFallback("check", e);
            return rulesCheck(sql, dialect, true);
        }
    }

    public AIExplainResponse explainQuery(String sql, String dialect) {
        if (llm == null) {
            return rulesExplain(sql, dialect);
        }
        long start = System.nanoTime();
        try {
            JsonNode r = llm.completeJson(SqlAssistantPrompts.EXPLAIN, SqlAssistantPrompts.userMessage(objectMapper, dialect, sql, null, null));
            return new AIExplainResponse(requireText(r, "explanation"), r.path("summary").asText(""),
                    texts(r.path("tables_used")), texts(r.path("operations")), llmModel(), llmProvider(), elapsedMs(start));
        } catch (LlmUnavailableException e) {
            logFallback("explain", e);
            return rulesExplain(sql, dialect);
        }
    }

    public AIOptimizeResponse optimizeQuery(String sql, String dialect, Map<String, Object> context) {
        if (llm == null) {
            return rulesOptimize(sql, dialect);
        }
        long start = System.nanoTime();
        try {
            JsonNode r = llm.completeJson(SqlAssistantPrompts.OPTIMIZE, SqlAssistantPrompts.userMessage(objectMapper, dialect, sql, context, null));
            return new AIOptimizeResponse(sql, requireText(r, "optimized_sql"), texts(r.path("optimizations")),
                    r.path("diff_summary").asText(""), llmModel(), llmProvider(), elapsedMs(start));
        } catch (LlmUnavailableException e) {
            logFallback("optimize", e);
            return rulesOptimize(sql, dialect);
        }
    }

    public AIFixResponse fixQuery(String sql, String dialect, String errorMessage) {
        if (llm == null) {
            return rulesFix(sql, dialect, errorMessage);
        }
        long start = System.nanoTime();
        try {
            JsonNode r = llm.completeJson(SqlAssistantPrompts.FIX,
                    SqlAssistantPrompts.userMessage(objectMapper, dialect, sql, null, "Ошибка движка: " + errorMessage));
            return new AIFixResponse(sql, requireText(r, "fixed_sql"), r.path("explanation").asText(""),
                    llmModel(), llmProvider(), elapsedMs(start));
        } catch (LlmUnavailableException e) {
            logFallback("fix", e);
            return rulesFix(sql, dialect, errorMessage);
        }
    }

    public AIFormatResponse formatSql(String sql, String dialect) {
        String formatted = sql
                .replaceAll("(?i)\\bSELECT\\b", "\nSELECT\n  ")
                .replaceAll("(?i)\\bFROM\\b", "\nFROM\n  ")
                .replaceAll("(?i)\\bWHERE\\b", "\nWHERE\n  ")
                .replaceAll("(?i)\\bAND\\b", "\n  AND ")
                .replaceAll("(?i)\\bGROUP BY\\b", "\nGROUP BY\n  ")
                .replaceAll("(?i)\\bORDER BY\\b", "\nORDER BY\n  ")
                .replaceAll("(?i)\\bLIMIT\\b", "\nLIMIT ")
                .replaceAll("(?i)\\bJOIN\\b", "\nJOIN\n  ")
                .replaceAll("(?i)\\bLEFT JOIN\\b", "\nLEFT JOIN\n  ")
                .trim();

        return new AIFormatResponse(sql, formatted, dialect != null ? dialect : "trino");
    }

    public AIGenerateResponse generateQuery(String prompt, String dialect, Map<String, Object> context) {
        if (llm == null) {
            return rulesGenerate(prompt, dialect, false);
        }
        long start = System.nanoTime();
        try {
            JsonNode r = llm.completeJson(SqlAssistantPrompts.GENERATE,
                    SqlAssistantPrompts.userMessage(objectMapper, dialect, null, context, "Описание: " + prompt));
            return new AIGenerateResponse(prompt, requireText(r, "generated_sql"), r.path("explanation").asText(""),
                    texts(r.path("tables_used")), llmModel(), llmProvider(), elapsedMs(start), false);
        } catch (LlmUnavailableException e) {
            logFallback("generate", e);
            return rulesGenerate(prompt, dialect, true);
        }
    }

    // ---- Built-in rules (used when no LLM is configured and as the fallback) ----

    private AICheckResponse rulesCheck(String sql, String dialect, boolean fallbackUsed) {
        long start = System.currentTimeMillis();
        List<AIIssue> issues = new ArrayList<>();
        String upper = sql.toUpperCase();

        if (upper.contains("SELECT *") && !upper.contains("LIMIT")) {
            issues.add(new AIIssue(
                    1, 1, 1, 8,
                    "warning",
                    "performance",
                    "Использование 'SELECT *' без секции LIMIT может привести к перегрузке памяти и медленному выполнению",
                    "avoid-select-star-without-limit",
                    "Укажите конкретные столбцы или добавьте 'LIMIT 1000'"
            ));
        }

        if (upper.contains("JOIN") && !upper.contains(" ON ") && !upper.contains(" USING ")) {
            issues.add(new AIIssue(
                    1, 1, null, null,
                    "error",
                    "syntax",
                    "Обнаружен JOIN без условия сцепления (ON / USING), что приведет к Cross Join (декартову произведению)",
                    "join-missing-on",
                    "Добавьте условие соединения, например: ON t1.id = t2.id"
            ));
        }

        boolean isValid = issues.stream().noneMatch(i -> "error".equalsIgnoreCase(i.severity()));
        int score = issues.isEmpty() ? 1 : Math.min(10, issues.size() * 2 + 1);

        double execTime = System.currentTimeMillis() - start;
        return new AICheckResponse(
                isValid,
                issues,
                isValid ? "Синтаксис корректен. Проблем безопасности не обнаружено." : "Обнаружены потенциальные ошибки в запросе.",
                score,
                complexityLevel(score),
                List.of("Синтаксис проверен для диалекта: " + dialect),
                RULES_MODEL,
                RULES_PROVIDER,
                execTime,
                fallbackUsed
        );
    }

    private AIExplainResponse rulesExplain(String sql, String dialect) {
        long start = System.currentTimeMillis();
        List<String> tables = extractTables(sql);
        List<String> ops = new ArrayList<>();
        if (sql.toUpperCase().contains("JOIN")) ops.add("Слияние таблиц (JOIN)");
        if (sql.toUpperCase().contains("GROUP BY")) ops.add("Агрегация данных (GROUP BY)");
        if (sql.toUpperCase().contains("ORDER BY")) ops.add("Сортировка результатов (ORDER BY)");
        if (sql.toUpperCase().contains("WHERE")) ops.add("Фильтрация строк (WHERE)");
        if (ops.isEmpty()) ops.add("Прямая выборка (SELECT SCAN)");

        StringBuilder explanation = new StringBuilder();
        explanation.append("### План выполнения запроса (").append(dialect.toUpperCase()).append(")\n\n");
        explanation.append("1. **Фильтрация и сканирование**: Чтение строк из таблиц: ").append(String.join(", ", tables)).append(".\n");
        if (ops.contains("Слияние таблиц (JOIN)")) {
            explanation.append("2. **Распределенный Hash Join**: Сопоставление ключей между наборами данных в памяти воркеров.\n");
        }
        if (ops.contains("Агрегация данных (GROUP BY)")) {
            explanation.append("3. **Частичная и финальная агрегация**: Группировка на воркерах и объединение на координаторе.\n");
        }
        if (ops.contains("Сортировка результатов (ORDER BY)")) {
            explanation.append("4. **TopN / Сортировка**: Упорядочивание итогового потока строк.\n");
        }
        explanation.append("5. **Формирование результата**: Передача ответа клиенту.");

        double execTime = System.currentTimeMillis() - start;
        return new AIExplainResponse(
                explanation.toString(),
                "Запрос обращается к " + tables.size() + " таблицам с операциями: " + String.join(", ", ops),
                tables,
                ops,
                RULES_MODEL,
                RULES_PROVIDER,
                execTime
        );
    }

    private AIOptimizeResponse rulesOptimize(String sql, String dialect) {
        long start = System.currentTimeMillis();
        String upper = sql.toUpperCase();
        List<String> opts = new ArrayList<>();
        String optimized = sql.trim();

        if (upper.contains("SELECT *") && !upper.contains("LIMIT")) {
            optimized = optimized + "\nLIMIT 1000";
            opts.add("Добавлен защитный лимит LIMIT 1000 для предотвращения исчерпания памяти драйвера");
        }
        if (!upper.contains("/*+") && dialect.equalsIgnoreCase("trino")) {
            opts.add("Рекомендовано использовать dynamic filtering для больших распределенных JOIN");
        }
        if (opts.isEmpty()) {
            opts.add("Запрос уже оптимален по структуре сканирования и фильтров");
        }

        double execTime = System.currentTimeMillis() - start;
        return new AIOptimizeResponse(
                sql,
                optimized,
                opts,
                "Оптимизация завершена (" + opts.size() + " улучшений)",
                RULES_MODEL,
                RULES_PROVIDER,
                execTime
        );
    }

    private AIFixResponse rulesFix(String sql, String dialect, String errorMessage) {
        long start = System.currentTimeMillis();
        String fixed = sql.trim();
        String explanation = "Автоматическое исправление на основе ошибки: " + errorMessage;

        if (errorMessage.toLowerCase().contains("syntax") || errorMessage.toLowerCase().contains("mismatched")) {
            if (!fixed.endsWith(";")) {
                fixed = fixed + ";";
            }
            explanation = "Скорректирован синтаксис окончания запроса и выражений диалекта " + dialect;
        }

        double execTime = System.currentTimeMillis() - start;
        return new AIFixResponse(
                sql,
                fixed,
                explanation,
                RULES_MODEL,
                RULES_PROVIDER,
                execTime
        );
    }

    private AIGenerateResponse rulesGenerate(String prompt, String dialect, boolean fallbackUsed) {
        long start = System.currentTimeMillis();
        String lower = prompt.toLowerCase();
        String genSql;
        List<String> tables;

        if (lower.contains("пользовател") || lower.contains("user")) {
            genSql = "SELECT \n  user_id,\n  COUNT(*) as action_count,\n  MAX(created_at) as last_seen\nFROM analytics.events.user_actions\nGROUP BY user_id\nORDER BY action_count DESC\nLIMIT 100;";
            tables = List.of("analytics.events.user_actions");
        } else if (lower.contains("заказ") || lower.contains("order")) {
            genSql = "SELECT \n  c.name as customer_name,\n  o.orderstatus,\n  SUM(o.totalprice) as total_spent\nFROM tpch.sf1.customer c\nJOIN tpch.sf1.orders o ON c.custkey = o.custkey\nGROUP BY c.name, o.orderstatus\nORDER BY total_spent DESC\nLIMIT 50;";
            tables = List.of("tpch.sf1.customer", "tpch.sf1.orders");
        } else {
            genSql = "SELECT \n  report_date,\n  platform,\n  active_users,\n  avg_session_sec\nFROM analytics.events.dau_metrics\nORDER BY report_date DESC\nLIMIT 30;";
            tables = List.of("analytics.events.dau_metrics");
        }

        double execTime = System.currentTimeMillis() - start;
        return new AIGenerateResponse(
                prompt,
                genSql,
                "Запрос сгенерирован для диалекта " + dialect + " на основе ключевых понятий схемы.",
                tables,
                RULES_MODEL,
                RULES_PROVIDER,
                execTime,
                fallbackUsed
        );
    }

    // ---- helpers ----

    private String llmModel() {
        return sqlProperties.getAi().getModel();
    }

    private String llmProvider() {
        return sqlProperties.getAi().getProvider();
    }

    private static String complexityLevel(int score) {
        return score <= 2 ? "Низкая" : (score <= 5 ? "Средняя" : "Высокая");
    }

    private static List<String> texts(JsonNode array) {
        List<String> values = new ArrayList<>();
        array.forEach(node -> values.add(node.asText()));
        return values;
    }

    private static String requireText(JsonNode node, String field) throws LlmUnavailableException {
        String value = node.path(field).asText("");
        if (value.isBlank()) {
            throw new LlmUnavailableException("в ответе модели нет поля " + field);
        }
        return value;
    }

    private static double elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000.0;
    }

    private void logFallback(String operation, LlmUnavailableException e) {
        log.warn("LLM недоступна для {}, ответ построен встроенными правилами: {}", operation, e.getMessage());
    }

    private List<String> extractTables(String sql) {
        List<String> tables = new ArrayList<>();
        Pattern p = Pattern.compile("(?i)(?:FROM|JOIN)\\s+([a-zA-Z0-9_.]+)");
        Matcher m = p.matcher(sql);
        while (m.find()) {
            tables.add(m.group(1));
        }
        if (tables.isEmpty()) {
            tables.add("unknown_table");
        }
        return tables;
    }
}
```

- [ ] **Step 5: Align the existing integration test with the status semantics (решение Р8)**

В `SqlIntegrationTest.testAiOperations` блок

```java
        mockMvc.perform(get("/api/v1/ai/status"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.available", is(true)));
```

заменить на

```java
        // Packaged config uses provider mock-builtin: no LLM, answers come from the built-in rules
        mockMvc.perform(get("/api/v1/ai/status"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.available", is(false)))
                .andExpect(jsonPath("$.provider", is("mock-builtin")));
```

- [ ] **Step 6: Run the tests**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest='AiServiceLlmTest,SqlIntegrationTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Tests run: 15, Failures: 0` (9 + 6).

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, `Failures: 0`.

- [ ] **Step 7: Demo stand and documentation**

1. `demo/sql/application-demo.yml`, секция `sql.ai`: после `provider: "openai_compatible"` добавить `timeout-seconds: 60` (модель 7B на CPU отвечает десятки секунд).

2. `demo/sql/README.md`: добавить абзац «ИИ-ассистент обращается к Ollama на хосте (`http://host.docker.internal:11434/v1`, модель `qwen2.5-coder:7b`; загрузка: `ollama pull qwen2.5-coder:7b`). Без Ollama ассистент отвечает встроенными правилами, статус в окне ассистента — «Автономный Mock-режим».»

3. `docs/CONFIGURATION.md`, раздел 5.3: блок YAML заменить на

```yaml
sql:
  ai:
    enabled: true
    provider: "openai_compatible"   # mock-builtin | openai_compatible
    url: "http://llm-server.company.local:11434/v1"
    model: "qwen2.5-coder-32b"
    api-key: ""
    timeout-seconds: 30
```

а абзац «`AiService` не обращается к LLM: …» заменить на:

```markdown
| Параметр | По умолчанию | Что делает |
|---|---|---|
| `provider` | `mock-builtin` | `mock-builtin` — ответы строятся встроенными правилами, LLM не вызывается; `openai_compatible` — запросы `check`, `explain`, `optimize`, `fix`, `generate` идут в `POST {url}/chat/completions` (vLLM, Ollama `/v1`, LM Studio, OpenAI) |
| `url` | `http://localhost:8000/v1` | Базовый URL API, к нему дописываются `/chat/completions` и `/models` |
| `model` | `qwen2.5-coder-32b` | Поле `model` запроса |
| `api-key` | пусто | Если задан — заголовок `Authorization: Bearer <api-key>` |
| `timeout-seconds` | `30` | Таймаут ответа модели; подключение — не дольше 10 с |
| `enabled` | `true` | `false` — LLM не вызывается при любом `provider` |

Если модель не ответила за `timeout-seconds`, вернула HTTP-ошибку или ответ без JSON-объекта с обязательным полем, сервис отвечает встроенными правилами: в ответе `provider: mock-builtin`, `model: builtin-rules`, у `check` и `generate` — `fallback_used: true`; в лог пишется `LLM недоступна для <операция>`. `format` всегда выполняется правилами. `GET /api/v1/ai/status` проверяет `GET {url}/models`: `available: true` только если LLM отвечает. В модель отправляются текст SQL и переданный интерфейсом контекст каталога (имена таблиц и колонок); данные таблиц не отправляются.
```

4. `docs/sql-admin-guide.md`: строку «- ИИ-ассистент для проверки, форматирования и оптимизации SQL на встроенных правилах, без обращения к LLM.» заменить на «- ИИ-ассистент для проверки, объяснения, оптимизации, исправления и генерации SQL: OpenAI-совместимая LLM (`sql.ai.provider: openai_compatible`) с откатом на встроенные правила либо только правила (`mock-builtin`).» Пункт «- ИИ-ассистент (`AiService`) проверяет и переписывает SQL встроенными правилами …» удалить.

5. `docs/sql-user-guide.md`: в диаграмме раздела 1 строку `    Gateway -->|"встроенные правила"| AI["AiService\nбез обращения к LLM"]` заменить на `    Gateway -->|"OpenAI-совместимый API"| AI["LLM\nоткат на встроенные правила"]`. В разделе 10 строку «ИИ-ассистент работает на встроенных правилах, без обращения к LLM (см. раздел 12).» заменить на «Если администратор подключил LLM, ассистент отправляет ей текст запроса и имена таблиц и колонок из каталога; без LLM или при ее недоступности ответы строят встроенные правила, а в ответе генерации видна пометка об откате (см. раздел 12).» Ответ на вопрос «Как подключить локальную LLM к ИИ-ассистенту?» заменить на «Подключение выполняет администратор: `sql.ai.provider: openai_compatible`, `sql.ai.url` (например, `http://llm-server:11434/v1` для Ollama) и `sql.ai.model` в `application.yml` (см. CONFIGURATION.md, раздел 5.3). Статус подключения виден в окне ассистента.»

6. `docs/ARCHITECTURE.md`, раздел 5.3: пункт «- ИИ-ассистент (`AiService`, …) обращений к LLM не делает: …» заменить на «- ИИ-ассистент (`AiService`, `/api/v1/ai/status|check|explain|optimize|fix|format|generate`): при `sql.ai.provider: openai_compatible` `OpenAiCompatibleClient` (Spring `RestClient`, `temperature: 0`, таймаут `sql.ai.timeout-seconds`) отправляет системный промпт со схемой JSON ответа и текст SQL; ответ разбирается в те же DTO. При ошибке, таймауте или ответе не по схеме — встроенные правила (`SELECT *` без `LIMIT`, `JOIN` без `ON`/`USING`, три заготовленных запроса `generate`) с `provider: mock-builtin` и `fallback_used: true` у `check`/`generate`. `format` всегда правилами. `status` проверяет `GET {url}/models`.»

- [ ] **Step 8: Commit (только по команде пользователя)**

```bash
git add backend/sql/pom.xml \
        backend/sql/src/main/java/org/apache/hadoop/explorer/sql/config/SqlProperties.java \
        backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/ai \
        backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/AiService.java \
        backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/AiServiceLlmTest.java \
        backend/sql/src/test/java/org/apache/hadoop/explorer/sql/SqlIntegrationTest.java \
        demo/sql docs/CONFIGURATION.md docs/sql-admin-guide.md docs/sql-user-guide.md docs/ARCHITECTURE.md
git commit -m "feat(sql): call an OpenAI-compatible LLM from the AI assistant with fallback to built-in rules"
```

---

## Self-Review

**1. Покрытие требований брифа.**

| Требование | Задача |
|---|---|
| (a) Trino через JDBC, имперсонация (`X-Trino-User` через `sessionUser`, `user` — служебный), Kerberos | 2 (`TrinoConnectionFactory`, тесты свойств и `current_user` в Testcontainers) |
| (a) Отмена запросов | 1 (сторожевой поток, H2), 2 (отмена на координаторе Trino) |
| (a) Таймауты | 1 (`jdbc.query-timeout-seconds`, `QueryTimeoutException` → `FAILED`) |
| (a) Стриминг результатов в существующий SSE | 1 (`rows` пакетами, `QueryEventHub` с повтором, терминальные события под текущий UI) |
| (b) Hive через HiveServer2 JDBC с `hive.server2.proxy.user` | 3 |
| (c) Livy REST: sessions, statements, `proxyUser` | 6 |
| (c) SPNEGO | 7 |
| (c) Закрытие сессий по TTL и logout | 4 (событие), 8 (TTL, logout, остановка с `DELETE`) |
| (d) LLM для `AiService` через OpenAI-совместимый API с фолбэком | 9 |
| Сохранить контракт движка | `SqlEngine` не меняется (задачи 1–3); `SparkEngine` — новый внутренний интерфейс, REST/DTO Spark не меняются (5–8) |
| Переключение mock/real через конфиг | существующий `mock-storage` (`ClusterService.getEngine`, `SparkEngineRegistry.forCluster`) |
| Интеграционные тесты: Testcontainers с Trino, WireMock для Livy/LLM | 2, 3 (Testcontainers Trino и HiveServer2), 6, 8 (WireMock Livy), 9 (WireMock LLM), 7 (Kerby KDC) |
| Обновление демо-стендов | 2, 3 (`demo/sql`), 8 (`demo/spark`), 9 (`demo/sql` AI) |
| Обновление документации | в каждой задаче, меняющей поведение: 1, 2, 3, 6, 7, 8, 9 |
| Решения от владельца: делать ли, порядок, зависимости и shading | Р1, Р2, Р3 (+ Р4–Р8) |

Пробелы, оставленные сознательно: SPNEGO на демо-стенде (Р5, нужна правка `demo/infra/kdc`); TLS и `transportMode=http` для HiveServer2; пул соединений Hive; восстановление записей `QUEUED`/`RUNNING` после перезапуска (существующее ограничение, описано в ARCHITECTURE.md). Фронтенд не меняется: терминальные события приведены к тому, что обрабатывают `frontend/apps/sql/src/App.svelte:461-497` и `frontend/apps/spark/src/App.svelte:932-955`.

**2. Проверка на заглушки.** Каждый шаг с кодом содержит код целиком или точный фрагмент замены с якорем. Места, где факт проверяется только во время выполнения, помечены `[проверить]` или `[проверить на стенде]` с конкретной командой проверки и действием при расхождении (ключ `sessionUser` в trino-jdbc 484, `current_user()` в HiveServer2, API Kerby, `udp_preference_limit`, формат вывода Livy, тексты ошибок Trino/Livy). Числа тестов в таблице ARCHITECTURE.md подставляются командой `grep -rc "@Test"`, а не придумываются.

**3. Согласованность типов и имен.**
- `SqlProperties.JdbcConfig`/`KerberosConfig` и их аксессоры определены в задаче 1 и используются в 2, 3 с теми же именами (`getQueryTimeoutSeconds`, `getFetchSize`, `getConnectTimeoutSeconds`, `getServiceUser`, `getServerPrincipal`, `getServiceName`, `getKrb5Conf`).
- `JdbcQueryRunner.StatementCustomizer.NONE` и `customize(Statement, Consumer<Map<String,Object>>)` — задача 1; `TrinoSqlEngine::attachProgressMonitor` (2) и `HiveSqlEngine` (3) используют ту же сигнатуру.
- `ServiceUser.resolve(ClusterConfig)` — задача 2, используется в 3.
- `SparkEngine.SessionHandle(int livySessionId, String appId, String state)` и `SparkEngine.ExecutionResult(columns, rows, totalRows, logs, executionTimeMs, status, errorMessage)` — задача 5; `MockSparkEngine`, `LivySparkEngine` (6), `ScriptedEngine` (тест 5), `SparkCatalogService` (8) используют тот же порядок полей.
- `SparkEngineRegistry(SparkProperties)` — конструктор появляется в задаче 6 (в задаче 5 конструктор по умолчанию); `@SpyBean` в `SparkExecutionFailureTest` работает с обоими вариантами.
- `LivyException(int status, String message[, Throwable])` и `getStatus()` — задача 6; используются в 7 (`SpnegoAuthHeaderProvider`, статус 401) и 8 (`refreshFromEngine`, `deleteRemoteSession`).
- `UserLoggedOutEvent(String username)` — задача 4, `org.apache.hadoop.explorer.common.auth`; слушатель в задаче 8 и тест импортируют этот пакет.
- `SparkSessionRepository.findFirstByUsernameAndClusterIdAndStatusInOrderByLastActivityAtDesc` — объявлен и используется в задаче 8.
- `AiService(SqlProperties, ObjectMapper)` и константы `RULES_PROVIDER`/`RULES_MODEL` — задача 9; ожидания `AiServiceLlmTest` и `SqlIntegrationTest` совпадают с ними (`mock-builtin`, `builtin-rules`).
