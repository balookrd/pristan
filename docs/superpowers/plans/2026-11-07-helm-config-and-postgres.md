# Spring-конфигурация в Helm-чартах и PostgreSQL для нескольких реплик: план реализации

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** чарты `helm/charts/{yarn,hdfs,sql,spark}-explorer` передают Java-сервисам Spring-конфигурацию, JAR сервисов содержат драйвер PostgreSQL, `replicaCount > 1` рендерится только с внешней БД и общим session-store, длинные тексты SQL и Spark Explorer работают на PostgreSQL, а публичные JWT-секреты не доходят до production.

**Architecture:** каждый чарт кладет секцию `application` (ключи Spring Boot как есть) в ConfigMap `<fullname>-config` под ключом `application.yml`, монтирует ее в `/app/config/application.yml` и сам задает `SPRING_CONFIG_ADDITIONAL_LOCATION` — это подход, который `yarn-explorer` сейчас требует настраивать вручную через `extraEnv`. Подключение к БД задается секцией `database` и уходит в `SPRING_DATASOURCE_*`; при внешней БД чарт включает `hadoop.security.session-store.type=jdbc` и правило egress на порт БД. Значения, с которыми сервис не может работать (секция `config` старого формата, несколько реплик на встроенной БД, общий PVC у нескольких реплик), останавливают `helm template` через `fail`. Драйвер `org.postgresql:postgresql` становится транзитивной runtime-зависимостью `common-security-starter`, а явный `driver-class-name: org.h2.Driver` уходит из `application.yml`, чтобы Spring Boot выбирал драйвер по JDBC URL. `@Lob String` в сущностях SQL и Spark заменяется на `@Column(length = Length.LONG32)` (`text` в PostgreSQL, прежний `CLOB` в H2). У `secrets.jwtSecret` в чартах нет значения по умолчанию, а `SecurityConfigurationValidator` вне debug отвергает секреты, опубликованные в репозитории.

**Tech Stack:** Java 21, Spring Boot 3.3.4 (PostgreSQL JDBC 42.7.4, H2 2.2.224 из `spring-boot-dependencies`), JUnit 5, SnakeYAML, Helm 3/4 (локально `v4.3.0`), GitHub Actions.

## Решения, нужные от владельца

Задачи написаны по рекомендуемому варианту (отмечен первым).

1. Формат конфигурации в чартах.
   - Рекомендуется: новая секция `application` (сырой Spring YAML) плюс `database.url`/`database.username`; путь к файлу задает сам чарт. Секция `config` в values останавливает рендеринг с сообщением о переносе. Последствие: существующие `custom-values.yaml` с `config:` перестают устанавливаться, пока их не перепишут; это видно сразу при `helm upgrade`, а не после запуска пода.
   - Оставить имя `config`, сменив содержимое: старые values с snake_case-ключами молча попадут в Spring и будут проигнорированы — ровно та ошибка, которую исправляет план.
   - Только `extraEnv` (как сейчас в `yarn-explorer`): нет единого места для конфигурации, длинные списки переменных.
2. `replicaCount > 1` без внешней БД.
   - Рекомендуется: `fail` при рендеринге. Последствие: меняется поведение из коммита `e36867b7`, где Deployment молча получал `replicas: 1`.
   - Оставить тихое `replicas: 1`: пользователь не узнает, что его `replicaCount` проигнорирован.
3. Несколько реплик с `persistence.enabled: true`.
   - Рекомендуется: `fail`. Один ReadWriteOnce PVC не подключается к подам на разных узлах (поды висят в `ContainerCreating` с `Multi-Attach error`), а при внешней БД том сервису не нужен. В `hdfs-explorer` и `yarn-explorer` `persistence.enabled` по умолчанию `true`, поэтому для HA их нужно выключать явно.
   - Не рендерить PVC автоматически при внешней БД: меньше параметров, но чарт меняет поведение молча.
4. Подключение драйвера PostgreSQL.
   - Рекомендуется: в `backend/common-security-starter/pom.xml` убрать `<optional>` и поставить `<scope>runtime</scope>`. Драйвер попадет во все сервисы на стартере, включая `replicator/orchestrator`, где он уже объявлен явно.
   - Явная зависимость в четырех `pom.xml` сервисов: четыре правки вместо одной.
5. Тип session-store при внешней БД.
   - Рекомендуется: чарт сам задает `HADOOP_SECURITY_SESSIONSTORE_TYPE=jdbc`, когда `database.url` указывает на внешнюю БД.
   - Отдельный параметр в values: можно забыть включить, и реплики снова не увидят отзыв токена.
6. Helm в CI.
   - Рекомендуется: шаг `azure/setup-helm@v4` (Helm `v3.16.4`), `make helm-lint` и `HELM_REQUIRED=true` для `mvn test`. Без этого `HelmChartSpringConfigTest` в CI пропускается (helm на раннере не установлен) и ничего не проверяет.

7. Тип длинных текстовых колонок (задача 7).
   - Рекомендуется: `@Column(length = Length.LONG32)` — `text` в PostgreSQL, `CHARACTER LARGE OBJECT` в H2, как у прежнего `@Lob`; существующим базам H2 миграция не нужна.
   - `@Column(columnDefinition = "text")`: в новых базах H2 тип станет `CHARACTER VARYING`, отличаясь от существующих, и `columnDefinition` привязывает сущность к диалекту.
   - `@JdbcTypeCode(SqlTypes.LONG32VARCHAR)` отклонен: на Hibernate 6.5.3 с PostgreSQL падает вставка `null` (прототип).
   - Тест на PostgreSQL: Testcontainers в проекте нет, поэтому тест подключается к базе по `TEST_POSTGRES_URL` (локально Docker, в CI service container). Альтернатива — добавить `org.testcontainers:postgresql` (версия 1.19.8 из BOM Spring Boot): тест станет самодостаточным, но появится новая test-зависимость и требование Docker на машине разработчика при каждом `mvn test`.
8. JWT-секрет (задача 8).
   - Рекомендуется: `secrets.jwtSecret` без значения по умолчанию, проверка длины и прежних значений по умолчанию при рендеринге, `secrets.existingSecret` как альтернатива; сервис вне `debug: true` отвергает список опубликованных секретов. Последствие: `helm install` без `--set secrets.jwtSecret` перестает работать, команды в README обновляются.
   - Генерировать секрет в чарте (`randAlphaNum` + `lookup` существующего Secret): установка «в одну команду» сохраняется, но `helm template` и GitOps-инструменты без доступа к кластеру генерируют новый секрет на каждом рендеринге, и все сессии сбрасываются.

## Global Constraints

- Только Java 21 LTS. Перед любым `mvn` в задачах выполните из корня репозитория: `export JAVA_HOME="$(make -s check-jdk21 | sed -n 's/^Java 21: //p')"` (на этой машине — `~/Library/Java/JavaVirtualMachines/liberica-21.0.12.1`; `mvn` по умолчанию берет JDK 26).
- Модули сервисов собирать и тестировать через реактор корневого `pom.xml` (`-pl ... -am`): `mvn test -f backend/<svc>/pom.xml` берет `common-security-starter` из `~/.m2` и не увидит изменения его `pom.xml` из задачи 1.
- Работа прямо в `main`, без feature-веток и worktree.
- Коммит в конце задачи — только по команде пользователя. Без трейлеров `Co-Authored-By` и без пометок Claude/Claude Code.
- Документация только на русском (пары `*.ru.md` не заводить), стиль — `~/.claude/tech-docs-style.md`. Документацию править в той же задаче, где меняется поведение.
- Не читать `data/`, `node_modules/`, `target/`, lock-файлы. Для Java-структуры использовать `./scripts/java-index-query.sh`.
- Комментарии в коде, сообщения коммитов — на английском.
- Контракт чартов (общий для задач 2–6):

| Значение / объект | Что делает чарт |
|---|---|
| `application` | ConfigMap `<fullname>-config`, ключ `application.yml` = `toYaml .Values.application`; монтируется `subPath` в `/app/config/application.yml` |
| env `SPRING_CONFIG_ADDITIONAL_LOCATION` | всегда `file:/app/config/application.yml` |
| `secrets.jwtSecret` | Secret `<fullname>-secrets`, ключ `jwt-secret` → env `JWT_SECRET_KEY` |
| `secrets.ldapBindPassword` | ключ `ldap-password` → env `LDAP_MANAGER_PASSWORD` |
| `database.url` | env `SPRING_DATASOURCE_URL` (если не пусто) |
| `database.username` | env `SPRING_DATASOURCE_USERNAME` (если не пусто) |
| `secrets.databasePassword` | ключ `database-password` → env `SPRING_DATASOURCE_PASSWORD` (если не пусто) |
| внешняя БД (`database.url` с `jdbc:`, не SQLite и не встроенная H2) | env `HADOOP_SECURITY_SESSIONSTORE_TYPE=jdbc`; NetworkPolicy egress TCP на порт из URL (5432 без порта) |
| `extraEnv`, `envFrom` | добавляются в контейнер во всех четырех чартах |
| `fail` | `config` (и `clusters` в hdfs) в values; `replicaCount > 1` или `autoscaling.enabled` на встроенной БД; то же с `persistence.enabled: true`; `database.url` без `jdbc:` |

Переменные `CONFIG_PATH`, `HDFS_CONFIG_PATH`, `HDFS_CLUSTERS_PATH`, `HDFS_DATABASE_URL`, `HDFS_SECRET_KEY`, `HDFS_LDAP_PASSWORD`, `DATABASE_URL`, `DATABASE_PASSWORD`, `DB_PATH`, `PYTHONUNBUFFERED`, `LDAP_BIND_PASSWORD`, `KRB5_PRINCIPAL`, `KRB5_KEYTAB` чарты больше не задают: Java-сервисы их не читают.

## Карта файлов

| Файл | Задача | Изменение |
|---|---|---|
| `backend/common-security-starter/pom.xml` | 1 | `postgresql`: `optional` → `runtime` |
| `backend/{hdfs,sql,spark}/src/main/resources/application.yml` | 1 | убрать `driver-class-name: org.h2.Driver` |
| `backend/yarn/src/main/resources/application.yml` | 1 | `driverClassName: ${YARN_DB_DRIVER:}` |
| `backend/<svc>/src/test/java/org/apache/hadoop/explorer/<svc>/PostgresDataSourceConfigTest.java` | 1 | новый тест, 4 файла |
| `backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/HelmChartSpringConfigTest.java` | 2–5 | новый тест рендеринга чартов |
| `helm/charts/<svc>-explorer/templates/{_helpers.tpl,configmap*.yaml,deployment.yaml,networkpolicy.yaml}` | 2–5 | контракт выше |
| `helm/charts/<svc>-explorer/{values.yaml,.helmignore,ci/postgres-ha-values.yaml,README.md}` | 2–5 | values, ci-значения, документация |
| `helm/hadoop-explorer/charts/*.tgz`, `Chart.lock` | 6 | перепаковка подчартов |
| `Makefile`, `.github/workflows/ci.yml` | 6 | lint с ci-значениями, Helm в CI |
| `backend/sql/.../model/QueryHistory.java`, `backend/spark/.../model/{SparkExecutionHistory,SparkSessionRecord,SparkUserWorkspace}.java` | 7 | `@Lob` → `@Column(length = Length.LONG32)` |
| `backend/{sql,spark}/src/test/java/.../model/{PostgresTextColumnsTest,H2TextColumnsTest}.java` | 7 | новые тесты |
| `backend/common-security-starter/.../config/SecurityConfigurationValidator.java` (+ тест) | 8 | `PUBLISHED_SECRET_KEYS` |
| `helm/charts/<svc>-explorer/templates/secret.yaml` | 8 | `secrets.existingSecret`, без значения `jwtSecret` по умолчанию |
| `docs/{ARCHITECTURE,CONFIGURATION,production-database,*-admin-guide}.md`, `README.md` | 1–8 | документация |

---

### Task 1: драйвер PostgreSQL в JAR сервисов и выбор драйвера по URL

**Files:**
- Modify: `backend/common-security-starter/pom.xml:111-115`
- Modify: `backend/yarn/src/main/resources/application.yml:18`
- Modify: `backend/hdfs/src/main/resources/application.yml:12`, `backend/sql/src/main/resources/application.yml:12`, `backend/spark/src/main/resources/application.yml:12`
- Create: `backend/{yarn,hdfs,sql,spark}/src/test/java/org/apache/hadoop/explorer/{yarn,hdfs,sql,spark}/PostgresDataSourceConfigTest.java`
- Modify: `docs/ARCHITECTURE.md:441-449`, `docs/CONFIGURATION.md:985`, `docs/sql-admin-guide.md:157`, `docs/spark-admin-guide.md:162`, `docs/hdfs-admin-guide.md:165`, `docs/yarn-admin-guide.md:604`

**Interfaces:**
- Consumes: ничего.
- Produces: `org.postgresql.Driver` на runtime classpath всех четырех сервисов; `spring.datasource.driver-class-name` в упакованных `application.yml` пуст, поэтому `DataSourceProperties.determineDriverClassName()` для `jdbc:postgresql:...` возвращает `org.postgresql.Driver`. На это опираются задачи 2–5 (`HelmChartSpringConfigTest`), 7 и 9.

Почему два изменения в одной задаче: с драйвером в JAR, но с `driver-class-name: org.h2.Driver` в `application.yml` подключение по `SPRING_DATASOURCE_URL=jdbc:postgresql://...` падает в HikariCP с `Driver org.h2.Driver claims to not accept jdbcUrl`.

- [ ] **Step 1: Написать падающие тесты (4 файла)**

`backend/yarn/src/test/java/org/apache/hadoop/explorer/yarn/PostgresDataSourceConfigTest.java`:

```java
package org.apache.hadoop.explorer.yarn;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.io.FileSystemResource;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@DisplayName("PostgreSQL как spring.datasource сервиса")
class PostgresDataSourceConfigTest {

    // Read from disk: src/test/resources may hold an application.yml that shadows the packaged one
    private static final String PACKAGED_CONFIG = "src/main/resources/application.yml";

    @Test
    @DisplayName("Драйвер org.postgresql.Driver есть на runtime classpath сервиса")
    void postgresDriverIsOnRuntimeClasspath() throws Exception {
        assertNotNull(Class.forName("org.postgresql.Driver"));
    }

    @Test
    @DisplayName("SPRING_DATASOURCE_URL=jdbc:postgresql:... выбирает драйвер PostgreSQL")
    void postgresUrlSelectsPostgresDriver() throws IOException {
        DataSourceProperties datasource = bindDatasource(
                Map.of("SPRING_DATASOURCE_URL", "jdbc:postgresql://db.example.com:5432/explorer"));

        assertEquals("org.postgresql.Driver", datasource.determineDriverClassName());
    }

    @Test
    @DisplayName("Без переменных окружения остается встроенная H2")
    void defaultUrlKeepsH2() throws IOException {
        assertEquals("org.h2.Driver", bindDatasource(Map.of()).determineDriverClassName());
    }

    /** OS environment over the packaged application.yml, as in the running service. */
    private static DataSourceProperties bindDatasource(Map<String, String> env) throws IOException {
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources().replace(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                new SystemEnvironmentPropertySource(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                        new HashMap<String, Object>(env)));
        new YamlPropertySourceLoader()
                .load("packaged application.yml", new FileSystemResource(PACKAGED_CONFIG))
                .forEach(environment.getPropertySources()::addLast);
        return Binder.get(environment).bind("spring.datasource", DataSourceProperties.class).get();
    }
}
```

`backend/hdfs/src/test/java/org/apache/hadoop/explorer/hdfs/PostgresDataSourceConfigTest.java`:

```java
package org.apache.hadoop.explorer.hdfs;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.io.FileSystemResource;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@DisplayName("PostgreSQL как spring.datasource сервиса")
class PostgresDataSourceConfigTest {

    // Read from disk: src/test/resources may hold an application.yml that shadows the packaged one
    private static final String PACKAGED_CONFIG = "src/main/resources/application.yml";

    @Test
    @DisplayName("Драйвер org.postgresql.Driver есть на runtime classpath сервиса")
    void postgresDriverIsOnRuntimeClasspath() throws Exception {
        assertNotNull(Class.forName("org.postgresql.Driver"));
    }

    @Test
    @DisplayName("SPRING_DATASOURCE_URL=jdbc:postgresql:... выбирает драйвер PostgreSQL")
    void postgresUrlSelectsPostgresDriver() throws IOException {
        DataSourceProperties datasource = bindDatasource(
                Map.of("SPRING_DATASOURCE_URL", "jdbc:postgresql://db.example.com:5432/explorer"));

        assertEquals("org.postgresql.Driver", datasource.determineDriverClassName());
    }

    @Test
    @DisplayName("Без переменных окружения остается встроенная H2")
    void defaultUrlKeepsH2() throws IOException {
        assertEquals("org.h2.Driver", bindDatasource(Map.of()).determineDriverClassName());
    }

    /** OS environment over the packaged application.yml, as in the running service. */
    private static DataSourceProperties bindDatasource(Map<String, String> env) throws IOException {
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources().replace(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                new SystemEnvironmentPropertySource(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                        new HashMap<String, Object>(env)));
        new YamlPropertySourceLoader()
                .load("packaged application.yml", new FileSystemResource(PACKAGED_CONFIG))
                .forEach(environment.getPropertySources()::addLast);
        return Binder.get(environment).bind("spring.datasource", DataSourceProperties.class).get();
    }
}
```

`backend/sql/src/test/java/org/apache/hadoop/explorer/sql/PostgresDataSourceConfigTest.java`:

```java
package org.apache.hadoop.explorer.sql;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.io.FileSystemResource;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@DisplayName("PostgreSQL как spring.datasource сервиса")
class PostgresDataSourceConfigTest {

    // Read from disk: src/test/resources may hold an application.yml that shadows the packaged one
    private static final String PACKAGED_CONFIG = "src/main/resources/application.yml";

    @Test
    @DisplayName("Драйвер org.postgresql.Driver есть на runtime classpath сервиса")
    void postgresDriverIsOnRuntimeClasspath() throws Exception {
        assertNotNull(Class.forName("org.postgresql.Driver"));
    }

    @Test
    @DisplayName("SPRING_DATASOURCE_URL=jdbc:postgresql:... выбирает драйвер PostgreSQL")
    void postgresUrlSelectsPostgresDriver() throws IOException {
        DataSourceProperties datasource = bindDatasource(
                Map.of("SPRING_DATASOURCE_URL", "jdbc:postgresql://db.example.com:5432/explorer"));

        assertEquals("org.postgresql.Driver", datasource.determineDriverClassName());
    }

    @Test
    @DisplayName("Без переменных окружения остается встроенная H2")
    void defaultUrlKeepsH2() throws IOException {
        assertEquals("org.h2.Driver", bindDatasource(Map.of()).determineDriverClassName());
    }

    /** OS environment over the packaged application.yml, as in the running service. */
    private static DataSourceProperties bindDatasource(Map<String, String> env) throws IOException {
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources().replace(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                new SystemEnvironmentPropertySource(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                        new HashMap<String, Object>(env)));
        new YamlPropertySourceLoader()
                .load("packaged application.yml", new FileSystemResource(PACKAGED_CONFIG))
                .forEach(environment.getPropertySources()::addLast);
        return Binder.get(environment).bind("spring.datasource", DataSourceProperties.class).get();
    }
}
```

`backend/spark/src/test/java/org/apache/hadoop/explorer/spark/PostgresDataSourceConfigTest.java`:

```java
package org.apache.hadoop.explorer.spark;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.io.FileSystemResource;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@DisplayName("PostgreSQL как spring.datasource сервиса")
class PostgresDataSourceConfigTest {

    // Read from disk: src/test/resources may hold an application.yml that shadows the packaged one
    private static final String PACKAGED_CONFIG = "src/main/resources/application.yml";

    @Test
    @DisplayName("Драйвер org.postgresql.Driver есть на runtime classpath сервиса")
    void postgresDriverIsOnRuntimeClasspath() throws Exception {
        assertNotNull(Class.forName("org.postgresql.Driver"));
    }

    @Test
    @DisplayName("SPRING_DATASOURCE_URL=jdbc:postgresql:... выбирает драйвер PostgreSQL")
    void postgresUrlSelectsPostgresDriver() throws IOException {
        DataSourceProperties datasource = bindDatasource(
                Map.of("SPRING_DATASOURCE_URL", "jdbc:postgresql://db.example.com:5432/explorer"));

        assertEquals("org.postgresql.Driver", datasource.determineDriverClassName());
    }

    @Test
    @DisplayName("Без переменных окружения остается встроенная H2")
    void defaultUrlKeepsH2() throws IOException {
        assertEquals("org.h2.Driver", bindDatasource(Map.of()).determineDriverClassName());
    }

    /** OS environment over the packaged application.yml, as in the running service. */
    private static DataSourceProperties bindDatasource(Map<String, String> env) throws IOException {
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources().replace(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                new SystemEnvironmentPropertySource(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                        new HashMap<String, Object>(env)));
        new YamlPropertySourceLoader()
                .load("packaged application.yml", new FileSystemResource(PACKAGED_CONFIG))
                .forEach(environment.getPropertySources()::addLast);
        return Binder.get(environment).bind("spring.datasource", DataSourceProperties.class).get();
    }
}
```

Тест читает `src/main/resources/application.yml` с диска: в `backend/yarn/src/test/resources/application.yml` лежит собственный файл, который на classpath перекрывает упакованный.

- [ ] **Step 2: Запустить тесты и убедиться, что они падают**

```bash
export JAVA_HOME="$(make -s check-jdk21 | sed -n 's/^Java 21: //p')"
mvn -B --fail-at-end test -pl backend/yarn,backend/hdfs,backend/sql,backend/spark -am \
  -Dtest=PostgresDataSourceConfigTest -Dsurefire.failIfNoSpecifiedTests=false
```

Expected: `BUILD FAILURE`; в каждом из четырех модулей `Tests run: 3, Failures: 1, Errors: 1`: `postgresDriverIsOnRuntimeClasspath` — `ClassNotFoundException: org.postgresql.Driver`, `postgresUrlSelectsPostgresDriver` — `expected: <org.postgresql.Driver> but was: <org.h2.Driver>`.

- [ ] **Step 3: Сделать драйвер транзитивным**

В `backend/common-security-starter/pom.xml` замените

```xml
        <dependency>
            <groupId>org.postgresql</groupId>
            <artifactId>postgresql</artifactId>
            <optional>true</optional>
        </dependency>
```

на

```xml
        <!-- Runtime, not optional: services on this starter must reach a shared PostgreSQL
             (spring.datasource, SessionStore L2) without declaring the driver themselves -->
        <dependency>
            <groupId>org.postgresql</groupId>
            <artifactId>postgresql</artifactId>
            <scope>runtime</scope>
        </dependency>
```

- [ ] **Step 4: Убрать явный драйвер H2 из упакованной конфигурации**

В `backend/hdfs/src/main/resources/application.yml`, `backend/sql/src/main/resources/application.yml` и `backend/spark/src/main/resources/application.yml` удалите строку 12:

```yaml
    driver-class-name: org.h2.Driver
```

В `backend/yarn/src/main/resources/application.yml` строку 18

```yaml
    driverClassName: ${YARN_DB_DRIVER:org.h2.Driver}
```

замените на

```yaml
    # Empty: Spring Boot picks the driver from the URL (H2, PostgreSQL)
    driverClassName: ${YARN_DB_DRIVER:}
```

Пустая строка допустима: `DataSourceProperties.determineDriverClassName()` проверяет `StringUtils.hasText` и при пустом значении выводит драйвер из `url`.

- [ ] **Step 5: Запустить тесты и убедиться, что они проходят**

Команда из шага 2. Expected: `BUILD SUCCESS`, в каждом модуле `Tests run: 3, Failures: 0, Errors: 0`.

- [ ] **Step 6: Прогнать полные наборы тестов затронутых модулей**

```bash
mvn -B test -pl backend/common-security-starter,backend/yarn,backend/hdfs,backend/sql,backend/spark -am
```

Expected: `BUILD SUCCESS`. Падение интеграционного теста с `Cannot load driver class` означает, что где-то остался явный `driver-class-name`: `grep -rn "driver-class-name\|driverClassName" backend/*/src/*/resources`.

- [ ] **Step 7: Собрать JAR и проверить драйвер в `BOOT-INF/lib`**

```bash
mvn -B -DskipTests package -pl backend/yarn,backend/hdfs,backend/sql,backend/spark -am
for s in yarn hdfs sql spark; do
  printf '%s: ' "$s"
  unzip -l "backend/$s/target/$s-explorer-java-1.0.0.jar" | grep -o 'BOOT-INF/lib/postgresql-[0-9.]*\.jar'
done
```

Expected:

```text
yarn: BOOT-INF/lib/postgresql-42.7.4.jar
hdfs: BOOT-INF/lib/postgresql-42.7.4.jar
sql: BOOT-INF/lib/postgresql-42.7.4.jar
spark: BOOT-INF/lib/postgresql-42.7.4.jar
```

До задачи в этих JAR был только `BOOT-INF/lib/h2-2.2.224.jar` (и `sqlite-jdbc-3.46.1.3.jar` в hdfs). UI в JAR без `make frontend-build` не попадает — для проверки драйвера это не важно.

- [ ] **Step 8: Обновить документацию**

`docs/ARCHITECTURE.md`, таблица в разделе 8: в колонке «Драйверы JDBC в сборке» строки YARN и SQL Explorer `H2` → `H2, PostgreSQL`, строка HDFS `H2, SQLite` → `H2, SQLite, PostgreSQL`, строка Spark `H2` → `H2, PostgreSQL`. Пункт на строке 449 замените на:

```markdown
- Драйвер PostgreSQL (`org.postgresql:postgresql`, версия из Spring Boot 3.3.4 — 42.7.4) объявлен в `common-security-starter` со `scope` `runtime` и попадает в JAR всех сервисов на стартере (`BOOT-INF/lib/postgresql-42.7.4.jar`). Явного `driver-class-name` в упакованных `application.yml` нет: Spring Boot выбирает драйвер по `spring.datasource.url`, поэтому для перехода на PostgreSQL достаточно `SPRING_DATASOURCE_URL=jdbc:postgresql://...`.
```

`docs/CONFIGURATION.md:985`, третья колонка строки `YARN_DB_URL / YARN_DB_DRIVER / ...`: `` `jdbc:h2:file:./data/yarn_explorer` / `org.h2.Driver` / `sa` / пусто `` → `` `jdbc:h2:file:./data/yarn_explorer` / пусто (драйвер по URL) / `sa` / пусто ``.

`docs/sql-admin-guide.md:157` и `docs/spark-admin-guide.md:162`: комментарий `# Встроенная H2 в файле. JDBC-драйвера PostgreSQL в JAR нет.` → `# Встроенная H2 в файле. Для PostgreSQL: jdbc:postgresql://<host>:5432/<database> (драйвер есть в JAR).`

`docs/hdfs-admin-guide.md`, шаг 4: удалите строку `    driver-class-name: org.h2.Driver` (строка 165). Иначе раскомментированный ниже `url: jdbc:postgresql://...` уйдет в драйвер H2.

`docs/yarn-admin-guide.md:604`, третья колонка строки «Блокировка базы данных при конкурентном доступе»: `Запускайте одну реплику. Для 2 и более реплик нужен PostgreSQL в \`spring.datasource.url\`; драйвер PostgreSQL входит в JAR, порядок перехода — [docs/production-database.md](production-database.md).`

- [ ] **Step 9: Commit (только по команде пользователя)**

```bash
git add backend/common-security-starter/pom.xml \
  backend/{yarn,hdfs,sql,spark}/src/main/resources/application.yml \
  backend/yarn/src/test/java/org/apache/hadoop/explorer/yarn/PostgresDataSourceConfigTest.java \
  backend/hdfs/src/test/java/org/apache/hadoop/explorer/hdfs/PostgresDataSourceConfigTest.java \
  backend/sql/src/test/java/org/apache/hadoop/explorer/sql/PostgresDataSourceConfigTest.java \
  backend/spark/src/test/java/org/apache/hadoop/explorer/spark/PostgresDataSourceConfigTest.java \
  docs/ARCHITECTURE.md docs/CONFIGURATION.md docs/sql-admin-guide.md docs/spark-admin-guide.md \
  docs/hdfs-admin-guide.md docs/yarn-admin-guide.md
git commit -m "fix(db): ship the PostgreSQL driver and pick the JDBC driver from the URL"
```

---

### Task 2: тест рендеринга чартов и чарт `sql-explorer`

**Files:**
- Create: `backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/HelmChartSpringConfigTest.java`
- Create: `helm/charts/sql-explorer/ci/postgres-ha-values.yaml`
- Modify: `helm/charts/sql-explorer/templates/_helpers.tpl` (дописать в конец)
- Modify (полная замена): `helm/charts/sql-explorer/templates/configmap.yaml`, `helm/charts/sql-explorer/templates/deployment.yaml`
- Modify: `helm/charts/sql-explorer/templates/networkpolicy.yaml` (перед последней строкой)
- Modify: `helm/charts/sql-explorer/values.yaml:1-3,99,107-208`, `helm/charts/sql-explorer/.helmignore`
- Modify: `helm/charts/sql-explorer/README.md:14,27-89,143-144`, `docs/sql-admin-guide.md:398-450`

**Interfaces:**
- Consumes: из задачи 1 — пустой `driver-class-name` в `backend/sql/src/main/resources/application.yml`, `org.postgresql.Driver` на classpath стартера (runtime-scope в его собственном `pom.xml`).
- Produces: `HelmChartSpringConfigTest` с пятью `@ParameterizedTest`, у каждого `@ValueSource(strings = {"sql"})`; задачи 3–5 дописывают в этот список `"spark"`, `"hdfs"`, `"yarn"`. Шаблоны `"<chart>.databaseMode"` (`embedded`/`external`), `"<chart>.databasePort"`, `"<chart>.validateValues"` в `_helpers.tpl`; файл `ci/postgres-ha-values.yaml` с одинаковым содержимым во всех чартах.

Тест лежит в стартере: стартер владеет `hadoop.security` (`CommonSecurityProperties`, `SecurityConfigurationValidator`, `DefaultSessionStore`), а чарты передают сервисам именно эти ключи и `spring.datasource`. Тест вызывает `helm template`, разбирает манифесты SnakeYAML-ом и связывает результат через `Binder` в порядке Spring Boot: переменные окружения → `application.yml` из ConfigMap → `application.yml` из JAR.

- [ ] **Step 1: Создать значения для HA-рендеринга**

`helm/charts/sql-explorer/ci/postgres-ha-values.yaml`:

```yaml
# Two replicas on an external PostgreSQL. Rendered by `make helm-lint` and by
# HelmChartSpringConfigTest (backend/common-security-starter), which binds the result the way
# Spring Boot does at startup. Not packaged into the chart (.helmignore: ci/).
replicaCount: 2

database:
  url: "jdbc:postgresql://postgres.ci.svc:5432/explorer"
  username: "explorer"

# The state lives in PostgreSQL; a ReadWriteOnce PVC cannot be mounted by pods on several nodes
persistence:
  enabled: false

secrets:
  jwtSecret: "ci-jwt-secret-that-is-at-least-32-characters-long"
  ldapBindPassword: "ci-ldap-password"
  databasePassword: "ci-db-password"
```

В `helm/charts/sql-explorer/.helmignore` добавьте последней строкой:

```text
ci/
```

- [ ] **Step 2: Написать падающий тест**

`backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/HelmChartSpringConfigTest.java`:

```java
package org.apache.hadoop.explorer.common;

import org.apache.hadoop.explorer.common.config.CommonSecurityProperties;
import org.apache.hadoop.explorer.common.config.SecurityConfigurationValidator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.FileSystemResource;
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Renders each service chart with helm and binds the result the way Spring Boot does at startup:
 * container env (secretKeyRef values taken from the rendered Secret) over the ConfigMap
 * application.yml over the application.yml packaged in the service JAR.
 *
 * <p>Needs the helm binary. Without it the tests are skipped, unless HELM_REQUIRED=true (set in CI),
 * which turns a missing helm into a failure.
 */
@DisplayName("Helm-чарты передают сервисам Spring-конфигурацию")
class HelmChartSpringConfigTest {

    // Surefire runs with the module directory (backend/common-security-starter) as working directory
    private static final Path REPO_ROOT = Path.of("../..").toAbsolutePath().normalize();
    private static final String CI_VALUES = "ci/postgres-ha-values.yaml";
    private static final String CONFIG_MOUNT_PATH = "/app/config/application.yml";

    @ParameterizedTest(name = "{0}-explorer")
    @ValueSource(strings = {"sql"})
    @DisplayName("ci/postgres-ha-values.yaml: Spring получает PostgreSQL, общий session-store и секреты")
    void haValuesBindAsSpringConfiguration(String service) throws Exception {
        Rendered rendered = render(service, "-f", chartDir(service).resolve(CI_VALUES).toString());

        assertEquals(2, rendered.replicas());
        assertEquals("file:" + CONFIG_MOUNT_PATH, rendered.env().get("SPRING_CONFIG_ADDITIONAL_LOCATION"));
        assertEquals("application.yml", rendered.configMapKeyMountedAt(CONFIG_MOUNT_PATH));
        assertTrue(rendered.egressPorts().contains(5432),
                "NetworkPolicy has no egress rule for the database port: " + rendered.egressPorts());

        Binder binder = springBinder(rendered, service);
        CommonSecurityProperties security = binder.bind("hadoop.security", CommonSecurityProperties.class).get();
        assertEquals("ldap", security.getAuth().getMode());
        assertEquals("ci-jwt-secret-that-is-at-least-32-characters-long", security.getJwt().getSecretKey());
        assertEquals("ci-ldap-password", security.getLdap().getManagerPassword());
        assertEquals("jdbc", security.getSessionStore().getType());
        assertDoesNotThrow(() -> SecurityConfigurationValidator.validate(security));

        DataSourceProperties datasource = binder.bind("spring.datasource", DataSourceProperties.class).get();
        assertEquals("jdbc:postgresql://postgres.ci.svc:5432/explorer", datasource.getUrl());
        assertEquals("explorer", datasource.getUsername());
        assertEquals("ci-db-password", datasource.getPassword());
        assertEquals("org.postgresql.Driver", datasource.determineDriverClassName());
    }

    @ParameterizedTest(name = "{0}-explorer")
    @ValueSource(strings = {"sql"})
    @DisplayName("Значения по умолчанию: одна реплика, встроенная БД, session-store в памяти")
    void defaultValuesKeepEmbeddedDatabase(String service) throws Exception {
        Rendered rendered = render(service);

        assertEquals(1, rendered.replicas());
        assertFalse(rendered.env().containsKey("SPRING_DATASOURCE_URL"));
        assertFalse(rendered.env().containsKey("HADOOP_SECURITY_SESSIONSTORE_TYPE"));

        CommonSecurityProperties security = springBinder(rendered, service)
                .bind("hadoop.security", CommonSecurityProperties.class).get();
        assertEquals("ldap", security.getAuth().getMode());
        assertEquals("memory", security.getSessionStore().getType());
    }

    @ParameterizedTest(name = "{0}-explorer")
    @ValueSource(strings = {"sql"})
    @DisplayName("replicaCount > 1 без внешней БД не рендерится")
    void severalReplicasRequireExternalDatabase(String service) throws Exception {
        HelmResult result = helmTemplate(service, "--set", "replicaCount=2");

        assertNotEquals(0, result.exitCode());
        assertTrue(result.stderr().contains("needs an external database"), result.stderr());
    }

    @ParameterizedTest(name = "{0}-explorer")
    @ValueSource(strings = {"sql"})
    @DisplayName("Секция config в формате Python-сервиса отклоняется")
    void legacyConfigSectionIsRejected(String service) throws Exception {
        HelmResult result = helmTemplate(service, "--set", "config.database.url=sqlite:///app/data/x.db");

        assertNotEquals(0, result.exitCode());
        assertTrue(result.stderr().contains("former Python service"), result.stderr());
    }

    @ParameterizedTest(name = "{0}-explorer")
    @ValueSource(strings = {"sql"})
    @DisplayName("Несколько реплик с общим PVC не рендерятся")
    void severalReplicasRejectSharedVolume(String service) throws Exception {
        HelmResult result = helmTemplate(service,
                "-f", chartDir(service).resolve(CI_VALUES).toString(),
                "--set", "persistence.enabled=true");

        assertNotEquals(0, result.exitCode());
        assertTrue(result.stderr().contains("persistence.enabled=true"), result.stderr());
    }

    // --- helm --------------------------------------------------------------------------------

    private record HelmResult(int exitCode, String stdout, String stderr) {
    }

    private static Path chartDir(String service) {
        return REPO_ROOT.resolve("helm/charts/" + service + "-explorer");
    }

    private static Rendered render(String service, String... extraArgs) throws IOException, InterruptedException {
        HelmResult result = helmTemplate(service, extraArgs);
        assertEquals(0, result.exitCode(), "helm template failed: " + result.stderr());
        return Rendered.parse(result.stdout());
    }

    private static HelmResult helmTemplate(String service, String... extraArgs) throws IOException, InterruptedException {
        requireHelm();
        List<String> command = new ArrayList<>(List.of("helm", "template", "t", chartDir(service).toString()));
        command.addAll(List.of(extraArgs));
        Path stderr = Files.createTempFile("helm-template", ".err");
        try {
            Process process = new ProcessBuilder(command).redirectError(stderr.toFile()).start();
            String stdout = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            int exitCode = process.waitFor();
            return new HelmResult(exitCode, stdout, Files.readString(stderr));
        } finally {
            Files.deleteIfExists(stderr);
        }
    }

    private static void requireHelm() throws InterruptedException {
        boolean available;
        try {
            available = new ProcessBuilder("helm", "version", "--short")
                    .redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                    .start()
                    .waitFor() == 0;
        } catch (IOException e) {
            available = false;
        }
        if (!available && "true".equalsIgnoreCase(System.getenv("HELM_REQUIRED"))) {
            fail("helm is not on PATH, but HELM_REQUIRED=true");
        }
        assumeTrue(available, "helm is not on PATH; set HELM_REQUIRED=true to fail instead of skipping");
    }

    // --- Spring ------------------------------------------------------------------------------

    /**
     * Same precedence as the running service: OS environment, then the file from
     * SPRING_CONFIG_ADDITIONAL_LOCATION, then classpath:application.yml from the JAR. The service's
     * src/main copy is read from disk because test resources may shadow it (backend/yarn does).
     */
    private static Binder springBinder(Rendered rendered, String service) throws IOException {
        StandardEnvironment environment = new StandardEnvironment();
        MutablePropertySources sources = environment.getPropertySources();
        sources.replace(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                new SystemEnvironmentPropertySource(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                        new HashMap<>(rendered.env())));
        YamlPropertySourceLoader loader = new YamlPropertySourceLoader();
        loader.load("chart application.yml",
                        new ByteArrayResource(rendered.applicationYml().getBytes(StandardCharsets.UTF_8)))
                .forEach(sources::addLast);
        loader.load("packaged application.yml",
                        new FileSystemResource(REPO_ROOT.resolve("backend/" + service + "/src/main/resources/application.yml")))
                .forEach(sources::addLast);
        return Binder.get(environment);
    }

    // --- rendered manifests ------------------------------------------------------------------

    private record Rendered(Map<String, List<Map<String, Object>>> byKind) {

        @SuppressWarnings("unchecked")
        static Rendered parse(String manifests) {
            Map<String, List<Map<String, Object>>> byKind = new HashMap<>();
            for (Object document : new Yaml().loadAll(manifests)) {
                if (document instanceof Map<?, ?> map && map.get("kind") != null) {
                    byKind.computeIfAbsent(String.valueOf(map.get("kind")), kind -> new ArrayList<>())
                            .add((Map<String, Object>) map);
                }
            }
            return new Rendered(byKind);
        }

        int replicas() {
            return (Integer) at(first("Deployment"), "spec", "replicas");
        }

        String applicationYml() {
            String yml = (String) at(configMap(), "data", "application.yml");
            assertNotNull(yml, "ConfigMap " + at(configMap(), "metadata", "name") + " has no application.yml key");
            return yml;
        }

        /** Container env with secretKeyRef values decoded from the rendered Secret. */
        Map<String, Object> env() {
            Map<String, Object> secretData = asMap(at(first("Secret"), "data"));
            Map<String, Object> env = new LinkedHashMap<>();
            for (Map<String, Object> variable : listOfMaps(container().get("env"))) {
                Object value = variable.get("value");
                if (value == null) {
                    String key = (String) at(variable, "valueFrom", "secretKeyRef", "key");
                    value = new String(Base64.getDecoder().decode((String) secretData.get(key)), StandardCharsets.UTF_8);
                }
                env.put((String) variable.get("name"), value);
            }
            return env;
        }

        /** Key of the chart ConfigMap mounted (as subPath) at the given path, or null. */
        String configMapKeyMountedAt(String mountPath) {
            String configMapName = (String) at(configMap(), "metadata", "name");
            for (Map<String, Object> mount : listOfMaps(container().get("volumeMounts"))) {
                if (!mountPath.equals(mount.get("mountPath"))) {
                    continue;
                }
                for (Map<String, Object> volume : listOfMaps(podSpec().get("volumes"))) {
                    if (volume.get("name").equals(mount.get("name"))
                            && configMapName.equals(at(volume, "configMap", "name"))) {
                        return (String) mount.get("subPath");
                    }
                }
            }
            return null;
        }

        List<Integer> egressPorts() {
            List<Integer> ports = new ArrayList<>();
            for (Map<String, Object> rule : listOfMaps(at(first("NetworkPolicy"), "spec", "egress"))) {
                for (Map<String, Object> port : listOfMaps(rule.get("ports"))) {
                    ports.add(Integer.valueOf(String.valueOf(port.get("port"))));
                }
            }
            return ports;
        }

        private Map<String, Object> first(String kind) {
            List<Map<String, Object>> documents = byKind.getOrDefault(kind, List.of());
            assertFalse(documents.isEmpty(), "no " + kind + " in rendered manifests");
            return documents.get(0);
        }

        /** The application ConfigMap "<fullname>-config" (yarn-explorer also renders "<fullname>-krb5"). */
        private Map<String, Object> configMap() {
            return byKind.getOrDefault("ConfigMap", List.of()).stream()
                    .filter(map -> String.valueOf(at(map, "metadata", "name")).endsWith("-config"))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("no ConfigMap <fullname>-config in rendered manifests"));
        }

        private Map<String, Object> podSpec() {
            return asMap(at(first("Deployment"), "spec", "template", "spec"));
        }

        private Map<String, Object> container() {
            return listOfMaps(podSpec().get("containers")).get(0);
        }

        private static Object at(Map<String, Object> root, String... path) {
            Object node = root;
            for (String key : path) {
                assertTrue(node instanceof Map<?, ?>, "no '" + key + "' in rendered manifest");
                node = ((Map<?, ?>) node).get(key);
            }
            return node;
        }

        @SuppressWarnings("unchecked")
        private static Map<String, Object> asMap(Object node) {
            return node == null ? Map.of() : (Map<String, Object>) node;
        }

        @SuppressWarnings("unchecked")
        private static List<Map<String, Object>> listOfMaps(Object node) {
            return node == null ? List.of() : (List<Map<String, Object>>) node;
        }
    }
}
```

- [ ] **Step 3: Запустить тест и убедиться, что он падает**

```bash
export JAVA_HOME="$(make -s check-jdk21 | sed -n 's/^Java 21: //p')"
mvn -B test -f backend/common-security-starter/pom.xml -Dtest=HelmChartSpringConfigTest
```

Expected: `BUILD FAILURE`, `Tests run: 5`, падают все пять: `haValuesBindAsSpringConfiguration` — `expected: <2> but was: <1>` (текущий чарт читает `config.database.url` и ставит `replicas: 1`), `defaultValuesKeepEmbeddedDatabase` — `ConfigMap t-sql-explorer-config has no application.yml key`, три негативных теста — `expected: not equal but was: <0>`. Если вывод `Tests run: 5, ... Skipped: 5` — helm не найден в `PATH` (`helm version --short` должен печатать версию).

- [ ] **Step 4: Добавить шаблоны проверки значений**

Допишите в конец `helm/charts/sql-explorer/templates/_helpers.tpl` (после пустой строки):

```yaml
{{/*
Database mode derived from .Values.database.url:
  "embedded" - empty URL, SQLite or embedded H2 (file/mem): one pod only, the data is not shared;
  "external" - any other JDBC URL (PostgreSQL, H2 server mode): shared by every pod.
A URL without the "jdbc:" prefix (the SQLAlchemy form of the former Python services, such as
sqlite:///... or postgresql://...) fails rendering: Spring Boot cannot use it.
*/}}
{{- define "sql-explorer.databaseMode" -}}
{{- $url := .Values.database.url | default "" | lower -}}
{{- if eq $url "" -}}
embedded
{{- else if not (hasPrefix "jdbc:" $url) -}}
{{- fail (printf "database.url=%q is not a JDBC URL; expected jdbc:postgresql://<host>:<port>/<database>" .Values.database.url) -}}
{{- else -}}
{{- $u := trimPrefix "jdbc:" $url -}}
{{- if or (hasPrefix "sqlite:" $u) (and (hasPrefix "h2:" $u) (not (hasPrefix "h2:tcp:" $u)) (not (hasPrefix "h2:ssl:" $u))) -}}
embedded
{{- else -}}
external
{{- end -}}
{{- end -}}
{{- end }}

{{/*
TCP port of the external database: the ":<port>/" part of database.url, 5432 when absent.
*/}}
{{- define "sql-explorer.databasePort" -}}
{{- $port := regexFind ":[0-9]+/" (.Values.database.url | default "") | trimAll ":/" -}}
{{- $port | default "5432" -}}
{{- end }}

{{/*
Fails rendering on values the Java service cannot run with:
  - the legacy "config" section (Python service format, ignored by Spring Boot);
  - several pods (replicaCount > 1 or autoscaling) on an embedded database: sessions and token
    revocations live in hadoop.security.session-store, which is shared only through an external
    spring.datasource;
  - several pods with persistence.enabled: one ReadWriteOnce PVC cannot be attached on several nodes.
*/}}
{{- define "sql-explorer.validateValues" -}}
{{- if hasKey .Values "config" -}}
{{- fail "values: \"config\" is the format of the former Python service and is ignored by the Java service; move Spring Boot keys to \"application\" and the database URL to \"database.url\" (see the chart README)" -}}
{{- end -}}
{{- $multi := or .Values.autoscaling.enabled (gt (.Values.replicaCount | int) 1) -}}
{{- if and $multi (eq (include "sql-explorer.databaseMode" .) "embedded") -}}
{{- fail (printf "replicaCount=%v (autoscaling.enabled=%v) needs an external database: set database.url to jdbc:postgresql://<host>:<port>/<database>, otherwise every pod keeps its own sessions and token revocations" .Values.replicaCount .Values.autoscaling.enabled) -}}
{{- end -}}
{{- if and $multi .Values.persistence.enabled -}}
{{- fail (printf "replicaCount=%v (autoscaling.enabled=%v) with persistence.enabled=true: every pod would mount the same PersistentVolumeClaim, and a ReadWriteOnce volume cannot be attached on several nodes; set persistence.enabled=false, the external database keeps the state" .Values.replicaCount .Values.autoscaling.enabled) -}}
{{- end -}}
{{- end }}
```

- [ ] **Step 5: Заменить ConfigMap**

`helm/charts/sql-explorer/templates/configmap.yaml` целиком:

```yaml
{{- include "sql-explorer.validateValues" . -}}
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ include "sql-explorer.fullname" . }}-config
  labels:
    {{- include "sql-explorer.labels" . | nindent 4 }}
data:
  # Spring Boot configuration: .Values.application as is. The Deployment mounts it at
  # /app/config/application.yml and passes the path in SPRING_CONFIG_ADDITIONAL_LOCATION, so it
  # overrides the application.yml packaged in the JAR key by key.
  application.yml: |
    {{- toYaml (.Values.application | default dict) | nindent 4 }}

  {{- if .Values.kerberos.enabled }}
  krb5.conf: |
    {{- .Values.kerberos.krb5Conf | nindent 4 }}
  {{- end }}

  {{- if .Values.customLdapCaCert }}
  ldap-ca.crt: |
    {{- .Values.customLdapCaCert | nindent 4 }}
  {{- end }}
```

- [ ] **Step 6: Заменить Deployment**

`helm/charts/sql-explorer/templates/deployment.yaml` целиком:

```yaml
{{- include "sql-explorer.validateValues" . -}}
{{- $external := eq (include "sql-explorer.databaseMode" .) "external" -}}
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ include "sql-explorer.fullname" . }}
  labels:
    {{- include "sql-explorer.labels" . | nindent 4 }}
spec:
  {{- if not .Values.autoscaling.enabled }}
  replicas: {{ .Values.replicaCount }}
  {{- end }}
  selector:
    matchLabels:
      {{- include "sql-explorer.selectorLabels" . | nindent 6 }}
  template:
    metadata:
      annotations:
        checksum/config: {{ include (print $.Template.BasePath "/configmap.yaml") . | sha256sum }}
        checksum/secret: {{ include (print $.Template.BasePath "/secret.yaml") . | sha256sum }}
        {{- with .Values.podAnnotations }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      labels:
        {{- include "sql-explorer.selectorLabels" . | nindent 8 }}
    spec:
      {{- with .Values.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      serviceAccountName: {{ include "sql-explorer.serviceAccountName" . }}
      securityContext:
        {{- toYaml .Values.podSecurityContext | nindent 8 }}
      containers:
        - name: {{ .Chart.Name }}
          securityContext:
            {{- toYaml .Values.securityContext | nindent 12 }}
          image: "{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}"
          imagePullPolicy: {{ .Values.image.pullPolicy }}
          ports:
            - name: http
              containerPort: {{ .Values.service.targetPort }}
              protocol: TCP
          env:
            - name: SPRING_CONFIG_ADDITIONAL_LOCATION
              value: "file:/app/config/application.yml"
            - name: JWT_SECRET_KEY
              valueFrom:
                secretKeyRef:
                  name: {{ include "sql-explorer.fullname" . }}-secrets
                  key: jwt-secret
            - name: LDAP_MANAGER_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: {{ include "sql-explorer.fullname" . }}-secrets
                  key: ldap-password
            {{- if .Values.database.url }}
            - name: SPRING_DATASOURCE_URL
              value: {{ .Values.database.url | quote }}
            {{- end }}
            {{- if .Values.database.username }}
            - name: SPRING_DATASOURCE_USERNAME
              value: {{ .Values.database.username | quote }}
            {{- end }}
            {{- if .Values.secrets.databasePassword }}
            - name: SPRING_DATASOURCE_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: {{ include "sql-explorer.fullname" . }}-secrets
                  key: database-password
            {{- end }}
            {{- if $external }}
            # Sessions and token revocations in the shared database (DefaultSessionStore, L2 JDBC)
            - name: HADOOP_SECURITY_SESSIONSTORE_TYPE
              value: "jdbc"
            {{- end }}
            {{- with .Values.extraEnv }}
            {{- toYaml . | nindent 12 }}
            {{- end }}
          {{- with .Values.envFrom }}
          envFrom:
            {{- toYaml . | nindent 12 }}
          {{- end }}
          livenessProbe:
            {{- toYaml .Values.livenessProbe | nindent 12 }}
          readinessProbe:
            {{- toYaml .Values.readinessProbe | nindent 12 }}
          resources:
            {{- toYaml .Values.resources | nindent 12 }}
          volumeMounts:
            - name: app-config
              mountPath: /app/config/application.yml
              subPath: application.yml
              readOnly: true
            {{- if .Values.kerberos.enabled }}
            - name: app-config
              mountPath: /etc/krb5.conf
              subPath: krb5.conf
              readOnly: true
            {{- end }}
            {{- if .Values.customLdapCaCert }}
            - name: app-config
              mountPath: /etc/ssl/certs/ldap-ca.crt
              subPath: ldap-ca.crt
              readOnly: true
            {{- end }}
            {{- if .Values.secrets.kerberosKeytabBase64 }}
            - name: keytab-volume
              mountPath: /etc/security/keytabs
              readOnly: true
            {{- end }}
            {{- if .Values.persistence.enabled }}
            - name: data-volume
              mountPath: {{ .Values.persistence.mountPath | default "/app/data" }}
            {{- end }}
      volumes:
        - name: app-config
          configMap:
            name: {{ include "sql-explorer.fullname" . }}-config
        {{- if .Values.secrets.kerberosKeytabBase64 }}
        - name: keytab-volume
          secret:
            secretName: {{ include "sql-explorer.fullname" . }}-secrets
            items:
              - key: sql-explorer.keytab
                path: sql-explorer.keytab
                mode: 0400
        {{- end }}
        {{- if .Values.persistence.enabled }}
        - name: data-volume
          persistentVolumeClaim:
            claimName: {{ include "sql-explorer.fullname" . }}-data
        {{- end }}
      {{- with .Values.nodeSelector }}
      nodeSelector:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.affinity }}
      affinity:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.tolerations }}
      tolerations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
```

- [ ] **Step 7: Добавить egress на порт БД**

В `helm/charts/sql-explorer/templates/networkpolicy.yaml` перед последней строкой `{{- end }}` вставьте:

```yaml
    {{- if eq (include "sql-explorer.databaseMode" .) "external" }}
    # External database from database.url: port from the URL, 5432 when absent
    - to: []
      ports:
        - protocol: TCP
          port: {{ include "sql-explorer.databasePort" . }}
    {{- end }}
```

- [ ] **Step 8: Переписать `values.yaml`**

Строки 1–3 (комментарий над `replicaCount`) вместе с `replicaCount: 1` замените на:

```yaml
# Количество реплик. Больше одной реплики (или autoscaling.enabled: true) — только с внешней БД
# в database.url, иначе helm template/install завершается ошибкой: сессии и отзывы JWT-токенов
# (hadoop.security.session-store) реплики делят только через общую БД. Порядок перехода —
# docs/production-database.md.
replicaCount: 1
```

Строку 99 `# Персистентное хранилище (используется при локальной SQLite БД)` замените на:

```yaml
# Том /app/data. Встроенная H2 из JAR работает в памяти и том не использует.
# При replicaCount > 1 том запрещен (ошибка рендеринга): состояние хранит внешняя БД.
```

Строки 107–208 (от `# Конфигурация приложения` до пустой строки перед `# Секреты (могут передаваться ...`) — секцию `config` целиком — замените на:

```yaml
# База данных сервиса (spring.datasource). Пустой url — встроенная H2 из application.yml в JAR
# (jdbc:h2:mem:sqlexplorer, данные теряются при перезапуске пода), только replicaCount: 1. Внешний PostgreSQL:
# url "jdbc:postgresql://<host>:5432/<database>". Чарт передает url в SPRING_DATASOURCE_URL,
# включает hadoop.security.session-store.type=jdbc (переменная HADOOP_SECURITY_SESSIONSTORE_TYPE)
# и добавляет в NetworkPolicy egress на порт из url (5432, если порт не указан).
# URL без префикса jdbc: (sqlite:///..., postgresql://...) — ошибка рендеринга.
database:
  url: ""
  username: ""
  # Пароль — secrets.databasePassword (переменная SPRING_DATASOURCE_PASSWORD)

# Spring Boot-конфигурация сервиса (ключи application.yml). Чарт кладет секцию в ConfigMap
# <fullname>-config как application.yml, монтирует в /app/config/application.yml и передает путь
# в SPRING_CONFIG_ADDITIONAL_LOCATION: заданные здесь ключи перекрывают application.yml из JAR.
# JWT-секрет и пароль LDAP сюда не пишите: они приходят из Secret <fullname>-secrets через
# JWT_SECRET_KEY и LDAP_MANAGER_PASSWORD (плейсхолдеры в application.yml из JAR).
# Прежняя секция config (формат Python-сервиса) — ошибка рендеринга.
application:
  hadoop:
    security:
      auth:
        mode: ldap
      ldap:
        enabled: true
        url: "ldaps://ad.example.com:636"
        manager-dn: "cn=svc_sql_explorer,ou=services,dc=example,dc=com"
        user-search-base: "ou=users,dc=example,dc=com"
        user-search-filter: "(&(objectClass=user)(sAMAccountName={0}))"
      cors:
        allowed-origins:
          - "https://sql-explorer.example.com"
      cookie:
        secure: true
  # Кластеры Trino/Hive — список sql.clusters (ключи SqlProperties, пример в
  # docs/sql-admin-guide.md, раздел 2, шаг 4). Список целиком заменяет sql.clusters из JAR.
  # sql:
  #   clusters:
  #     - id: "trino-prod"
  #       name: "Trino Production Cluster"
  #       type: "trino"
  #       host: "trino-coordinator.analytics.svc.cluster.local"
  #       port: 8443

# Дополнительные переменные окружения контейнера: ключи по правилам relaxed binding
# (например, HADOOP_SECURITY_COOKIE_SECURE) или секреты из собственных Secret через secretKeyRef
extraEnv: []
envFrom: []
```

- [ ] **Step 9: Проверить чарт helm-ом**

```bash
helm lint helm/charts/sql-explorer
helm lint helm/charts/sql-explorer -f helm/charts/sql-explorer/ci/postgres-ha-values.yaml
helm template t helm/charts/sql-explorer -f helm/charts/sql-explorer/ci/postgres-ha-values.yaml \
  | grep -E 'replicas:|name: (SPRING_|HADOOP_SECURITY_SESSIONSTORE_TYPE)|port: 5432'
helm template t helm/charts/sql-explorer --set replicaCount=2 2>&1 | head -1
```

Expected: оба `lint` — `1 chart(s) linted, 0 chart(s) failed`; `grep` печатает `port: 5432`, `replicas: 2`, `SPRING_CONFIG_ADDITIONAL_LOCATION`, `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD`, `HADOOP_SECURITY_SESSIONSTORE_TYPE`; последняя команда — `Error: execution error at (sql-explorer/templates/deployment.yaml:1:4): replicaCount=2 (autoscaling.enabled=false) needs an external database: ...`.

- [ ] **Step 10: Запустить тест и убедиться, что он проходит**

Команда из шага 3. Expected: `Tests run: 5, Failures: 0, Errors: 0, Skipped: 0`, `BUILD SUCCESS`.

- [ ] **Step 11: Обновить README чарта**

`helm/charts/sql-explorer/README.md`, строка 14:

```markdown
- Хранение состояния: встроенная H2 из JAR (в памяти пода, одна реплика) или внешний PostgreSQL в `database.url` (несколько реплик, общие сессии и отзывы токенов).
```

Пример `custom-values.yaml` в разделе «2. Установка с Kerberos Keytab и внешним PostgreSQL» (строки 31–89, весь блок `yaml`) замените на:

```yaml
replicaCount: 2

image:
  repository: registry.company.local/analytics/sql-explorer
  tag: "0.1.0"

ingress:
  enabled: true
  hosts:
    - host: sql-explorer.company.local
      paths:
        - path: /
          pathType: Prefix

database:
  url: "jdbc:postgresql://postgres.analytics.svc:5432/sql_explorer"
  username: "sql_explorer"

secrets:
  jwtSecret: "<jwt_secret>"
  ldapBindPassword: "<ldap_password>"
  databasePassword: "<db_password>"
  # base64 -w 0 /path/to/sql-explorer.keytab
  kerberosKeytabBase64: "<keytab_base64>"

application:
  hadoop:
    security:
      auth:
        mode: hybrid
      cors:
        allowed-origins:
          - "https://sql-explorer.company.local"
      cookie:
        secure: true
      ldap:
        enabled: true
        url: "ldaps://dc.company.local:636"
        manager-dn: "cn=svc_sql_explorer,ou=services,dc=company,dc=local"
        user-search-base: "ou=users,dc=company,dc=local"
        user-search-filter: "(sAMAccountName={0})"
        group-search-base: "ou=groups,dc=company,dc=local"
      kerberos:
        enabled: true
        keytab: "/etc/security/keytabs/sql-explorer.keytab"
        service-principal: "HTTP/sql-explorer.company.local@COMPANY.LOCAL"
  sql:
    clusters:
      - id: "trino-prod"
        name: "Trino Production Cluster"
        type: "trino"
        host: "trino-coordinator.company.local"
        port: 8080
        catalog: "hive"
        schema: "default"

kerberos:
  enabled: true
  krb5Conf: |
    [libdefaults]
        default_realm = COMPANY.LOCAL
        dns_lookup_realm = false
        dns_lookup_kdc = true
        ticket_lifetime = 24h
        renew_lifetime = 7d
        forwardable = true

    [realms]
        COMPANY.LOCAL = {
            kdc = kdc.company.local:88
            admin_server = kdc.company.local:749
        }

    [domain_realm]
        .company.local = COMPANY.LOCAL
        company.local = COMPANY.LOCAL
```

Сразу после этого блока (перед «Установите чарт:») вставьте:

````markdown
Плейсхолдеры: `<jwt_secret>` — случайная строка не короче 32 символов (`openssl rand -hex 32`), `<ldap_password>` — пароль учетной записи из `manager-dn`, `<db_password>` — пароль пользователя PostgreSQL `sql_explorer` (подготовка базы — [docs/production-database.md](../../../docs/production-database.md), раздел 1), `<keytab_base64>` — вывод `base64 -w 0` для keytab.

### Параметры конфигурации сервиса

| Параметр | По умолчанию | Что делает | Когда менять |
|---|---|---|---|
| `application` | `hadoop.security`: `auth.mode: ldap`, LDAP `ldaps://ad.example.com:636`, `cookie.secure: true` | Spring Boot-конфигурация. Чарт кладет ее в ConfigMap `<fullname>-config` (ключ `application.yml`), монтирует в `/app/config/application.yml` и задает `SPRING_CONFIG_ADDITIONAL_LOCATION=file:/app/config/application.yml`. Ключи перекрывают `application.yml` из JAR; списки (`sql.clusters`) заменяются целиком | Всегда: LDAP, Kerberos SPNEGO, `sql.clusters` |
| `database.url` | `""` | JDBC URL → `SPRING_DATASOURCE_URL`. Пусто — встроенная H2 в памяти пода (`jdbc:h2:mem:sqlexplorer`) | Для `replicaCount` > 1 или `autoscaling.enabled: true`: `jdbc:postgresql://<host>:<port>/<database>` |
| `database.username` | `""` | → `SPRING_DATASOURCE_USERNAME` | Вместе с `database.url` |
| `secrets.jwtSecret` | публичная строка из `values.yaml` | Secret `<fullname>-secrets`, ключ `jwt-secret` → `JWT_SECRET_KEY` | Всегда: случайная строка не короче 32 символов |
| `secrets.ldapBindPassword` | публичная строка из `values.yaml` | ключ `ldap-password` → `LDAP_MANAGER_PASSWORD` (`hadoop.security.ldap.manager-password`) | При `auth.mode` `ldap` или `hybrid` |
| `secrets.databasePassword` | `""` | ключ `database-password` → `SPRING_DATASOURCE_PASSWORD` | Вместе с `database.url` |
| `extraEnv`, `envFrom` | `[]` | Дополнительные переменные контейнера | Ключи по правилам relaxed binding, секреты из своих Secret |

`jwt.secret-key` и `ldap.manager-password` в `application` не указывайте: значение из файла перекроет плейсхолдеры `${JWT_SECRET_KEY:}` и `${LDAP_MANAGER_PASSWORD:}` из JAR, и секрет окажется в ConfigMap.

Если `database.url` указывает на внешнюю БД (любой JDBC URL, кроме SQLite и встроенной H2 `jdbc:h2:file:`/`jdbc:h2:mem:`), чарт дополнительно задает `HADOOP_SECURITY_SESSIONSTORE_TYPE=jdbc` (сессии и отозванные токены в таблицах `active_sessions` и `revoked_tokens` общей БД) и добавляет в NetworkPolicy egress на порт из URL (5432, если порт не указан).

`helm template` / `helm upgrade` останавливаются с ошибкой:

| Сообщение начинается с | Причина | Что сделать |
|---|---|---|
| `values: "config" is the format of the former Python service` | В values осталась секция `config` | Перенесите ключи в `application` (имена — как в `application.yml`), URL БД — в `database.url` |
| `replicaCount=2 (autoscaling.enabled=false) needs an external database` | Несколько реплик без `database.url` или на встроенной БД | Задайте `database.url: jdbc:postgresql://...` |
| `... with persistence.enabled=true` | Несколько реплик и PVC | `persistence.enabled: false` |
| `database.url="..." is not a JDBC URL` | URL в формате SQLAlchemy (`postgresql://`, `sqlite:///`) | Префикс `jdbc:` |
````

Раздел «### 3. Несколько реплик и отзыв токенов» (строки 143–144) замените на:

```markdown
### 3. Несколько реплик и отзыв токенов
При `replicaCount` 2 и больше задайте `database.url` с внешним PostgreSQL и `persistence.enabled: false`, иначе рендеринг остановится с ошибкой. Чарт включает `hadoop.security.session-store.type=jdbc`: сессии и отозванные JWT-токены хранятся в таблицах `active_sessions` и `revoked_tokens` общей БД (L1 — кэш Caffeine в памяти пода, L2 — PostgreSQL). После выхода пользователя (`POST /api/v1/auth/logout`) токен отклоняют все реплики: проверка отзыва при промахе L1 идет в L2.
```

- [ ] **Step 12: Обновить руководство администратора**

В `docs/sql-admin-guide.md`, раздел 4.1, «Шаг 2: Параметры `custom-values.yaml`»: абзац «**Внимание:** чарт `helm/charts/sql-explorer` не передает ...», следующий за ним блок `yaml` и абзац «Плейсхолдеры: ...» (строки 400–450) замените на:

````markdown
Чарт передает сервису Spring-конфигурацию из секции `application`: рендерит ее в ConfigMap `<fullname>-config` (ключ `application.yml`), монтирует в `/app/config/application.yml` и задает `SPRING_CONFIG_ADDITIONAL_LOCATION=file:/app/config/application.yml`. Ключи те же, что в `application.yml` на шаге 4 раздела 2. JWT-секрет и пароль LDAP чарт берет из `secrets.*` и передает в `JWT_SECRET_KEY` и `LDAP_MANAGER_PASSWORD`; в `application` их не пишите. Полный список параметров и ошибок рендеринга — в [README чарта](../helm/charts/sql-explorer/README.md).

```yaml
# Две реплики: сессии и отзывы токенов общие через PostgreSQL. Без database.url
# и с persistence.enabled: true helm upgrade остановится с ошибкой.
replicaCount: 2

image:
  repository: ghcr.io/company/hadoop-explorer/sql
  tag: "1.0.0"
  pullPolicy: IfNotPresent

imagePullSecrets:
  - name: ghcr-secret

service:
  type: ClusterIP
  port: 80
  targetPort: 8003

ingress:
  enabled: true
  className: "nginx"
  annotations:
    cert-manager.io/cluster-issuer: "letsencrypt-corp"
    nginx.ingress.kubernetes.io/proxy-read-timeout: "600"
    nginx.ingress.kubernetes.io/proxy-send-timeout: "600"
  hosts:
    - host: sql.company.local
      paths:
        - path: /
          pathType: Prefix
  tls:
    - secretName: sql-tls-cert
      hosts:
        - sql.company.local

resources:
  limits:
    cpu: "2"
    memory: "3Gi"
  requests:
    cpu: "500m"
    memory: "1Gi"

database:
  url: "jdbc:postgresql://postgres-ha.database.svc.cluster.local:5432/sql_explorer"
  username: "sql_explorer"

persistence:
  enabled: false

# Попадают в Secret <fullname>-secrets. Keytab и krb5.conf передаются через
# --set / --set-file на шаге 3 и монтируются в /etc/security/keytabs/sql-explorer.keytab
# и /etc/krb5.conf.
secrets:
  jwtSecret: "<jwt_secret>"
  ldapBindPassword: "<ldap_password>"
  databasePassword: "<db_password>"

kerberos:
  enabled: true

application:
  hadoop:
    security:
      auth:
        mode: ldap
        admin-groups: ["hadoop-admins"]
        writer-groups: ["data-engineers"]
      cors:
        allowed-origins:
          - "https://sql.company.local"
      cookie:
        secure: true
      ldap:
        enabled: true
        url: "ldaps://ldap.company.local:636"
        manager-dn: "cn=svc_sql,ou=services,dc=company,dc=local"
        user-search-base: "ou=users,dc=company,dc=local"
        user-search-filter: "(sAMAccountName={0})"
        group-search-base: "ou=groups,dc=company,dc=local"
        group-search-filter: "(member={0})"
      kerberos:
        enabled: true
        keytab: "/etc/security/keytabs/sql-explorer.keytab"
        service-principal: "HTTP/sql.company.local@COMPANY.LOCAL"
  sql:
    clusters:
      - id: "trino-prod"
        name: "Trino Production Cluster"
        type: "trino"
        host: "trino-coordinator.company.local"
        port: 8080
        catalog: "hive"
        schema: "default"
        impersonation:
          enabled: true
          method: "header"
```

Плейсхолдеры: `<jwt_secret>` — например, вывод `openssl rand -hex 32`; `<ldap_password>` — пароль учетной записи из `manager-dn`; `<db_password>` — пароль пользователя `sql_explorer` в PostgreSQL (подготовка базы — [docs/production-database.md](production-database.md), раздел 1).

Проверка после шага 3: `kubectl exec -n hadoop-explorer deploy/sql-explorer -- cat /app/config/application.yml` выводит секцию `application`, а `kubectl exec -n hadoop-explorer deploy/sql-explorer -- printenv SPRING_CONFIG_ADDITIONAL_LOCATION` — `file:/app/config/application.yml`.
````

- [ ] **Step 13: Commit (только по команде пользователя)**

```bash
git add backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/HelmChartSpringConfigTest.java \
  helm/charts/sql-explorer docs/sql-admin-guide.md
git commit -m "fix(helm): deliver Spring configuration and database settings in the sql-explorer chart"
```

---

### Task 3: чарт `spark-explorer`

**Files:**
- Create: `helm/charts/spark-explorer/ci/postgres-ha-values.yaml`
- Modify: `backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/HelmChartSpringConfigTest.java` (пять строк `@ValueSource`)
- Modify: `helm/charts/spark-explorer/templates/_helpers.tpl` (дописать в конец), `templates/networkpolicy.yaml` (перед последней строкой)
- Modify (полная замена): `helm/charts/spark-explorer/templates/configmap.yaml`, `templates/deployment.yaml`
- Modify: `helm/charts/spark-explorer/values.yaml:1-3,97,105-177`, `.helmignore`, `README.md:13,30-89,142-143`, `docs/spark-admin-guide.md:415-465`

**Interfaces:**
- Consumes: `HelmChartSpringConfigTest` из задачи 2 (`@ValueSource(strings = {"sql"})` в пяти тестах); пустой `driver-class-name` в `backend/spark/src/main/resources/application.yml` из задачи 1.
- Produces: `@ValueSource(strings = {"sql", "spark"})`; шаблоны `"spark-explorer.databaseMode"`, `"spark-explorer.databasePort"`, `"spark-explorer.validateValues"`.

- [ ] **Step 1: Создать значения для HA-рендеринга**

`helm/charts/spark-explorer/ci/postgres-ha-values.yaml`:

```yaml
# Two replicas on an external PostgreSQL. Rendered by `make helm-lint` and by
# HelmChartSpringConfigTest (backend/common-security-starter), which binds the result the way
# Spring Boot does at startup. Not packaged into the chart (.helmignore: ci/).
replicaCount: 2

database:
  url: "jdbc:postgresql://postgres.ci.svc:5432/explorer"
  username: "explorer"

# The state lives in PostgreSQL; a ReadWriteOnce PVC cannot be mounted by pods on several nodes
persistence:
  enabled: false

secrets:
  jwtSecret: "ci-jwt-secret-that-is-at-least-32-characters-long"
  ldapBindPassword: "ci-ldap-password"
  databasePassword: "ci-db-password"
```

В `helm/charts/spark-explorer/.helmignore` добавьте последней строкой `ci/`.

- [ ] **Step 2: Включить spark-explorer в тест**

В `HelmChartSpringConfigTest.java` замените все пять вхождений `@ValueSource(strings = {"sql"})` на:

```java
    @ValueSource(strings = {"sql", "spark"})
```

- [ ] **Step 3: Запустить тест и убедиться, что он падает**

```bash
export JAVA_HOME="$(make -s check-jdk21 | sed -n 's/^Java 21: //p')"
mvn -B test -f backend/common-security-starter/pom.xml -Dtest=HelmChartSpringConfigTest
```

Expected: `BUILD FAILURE`, `Tests run: 10`; пять случаев `[sql-explorer]` проходят, пять `[spark-explorer]` падают (`expected: <2> but was: <1>`, `ConfigMap t-spark-explorer-config has no application.yml key`, `expected: not equal but was: <0>`).

- [ ] **Step 4: Добавить шаблоны проверки значений**

Допишите в конец `helm/charts/spark-explorer/templates/_helpers.tpl`:

```yaml
{{/*
Database mode derived from .Values.database.url:
  "embedded" - empty URL, SQLite or embedded H2 (file/mem): one pod only, the data is not shared;
  "external" - any other JDBC URL (PostgreSQL, H2 server mode): shared by every pod.
A URL without the "jdbc:" prefix (the SQLAlchemy form of the former Python services, such as
sqlite:///... or postgresql://...) fails rendering: Spring Boot cannot use it.
*/}}
{{- define "spark-explorer.databaseMode" -}}
{{- $url := .Values.database.url | default "" | lower -}}
{{- if eq $url "" -}}
embedded
{{- else if not (hasPrefix "jdbc:" $url) -}}
{{- fail (printf "database.url=%q is not a JDBC URL; expected jdbc:postgresql://<host>:<port>/<database>" .Values.database.url) -}}
{{- else -}}
{{- $u := trimPrefix "jdbc:" $url -}}
{{- if or (hasPrefix "sqlite:" $u) (and (hasPrefix "h2:" $u) (not (hasPrefix "h2:tcp:" $u)) (not (hasPrefix "h2:ssl:" $u))) -}}
embedded
{{- else -}}
external
{{- end -}}
{{- end -}}
{{- end }}

{{/*
TCP port of the external database: the ":<port>/" part of database.url, 5432 when absent.
*/}}
{{- define "spark-explorer.databasePort" -}}
{{- $port := regexFind ":[0-9]+/" (.Values.database.url | default "") | trimAll ":/" -}}
{{- $port | default "5432" -}}
{{- end }}

{{/*
Fails rendering on values the Java service cannot run with:
  - the legacy "config" section (Python service format, ignored by Spring Boot);
  - several pods (replicaCount > 1 or autoscaling) on an embedded database: sessions and token
    revocations live in hadoop.security.session-store, which is shared only through an external
    spring.datasource;
  - several pods with persistence.enabled: one ReadWriteOnce PVC cannot be attached on several nodes.
*/}}
{{- define "spark-explorer.validateValues" -}}
{{- if hasKey .Values "config" -}}
{{- fail "values: \"config\" is the format of the former Python service and is ignored by the Java service; move Spring Boot keys to \"application\" and the database URL to \"database.url\" (see the chart README)" -}}
{{- end -}}
{{- $multi := or .Values.autoscaling.enabled (gt (.Values.replicaCount | int) 1) -}}
{{- if and $multi (eq (include "spark-explorer.databaseMode" .) "embedded") -}}
{{- fail (printf "replicaCount=%v (autoscaling.enabled=%v) needs an external database: set database.url to jdbc:postgresql://<host>:<port>/<database>, otherwise every pod keeps its own sessions and token revocations" .Values.replicaCount .Values.autoscaling.enabled) -}}
{{- end -}}
{{- if and $multi .Values.persistence.enabled -}}
{{- fail (printf "replicaCount=%v (autoscaling.enabled=%v) with persistence.enabled=true: every pod would mount the same PersistentVolumeClaim, and a ReadWriteOnce volume cannot be attached on several nodes; set persistence.enabled=false, the external database keeps the state" .Values.replicaCount .Values.autoscaling.enabled) -}}
{{- end -}}
{{- end }}
```

- [ ] **Step 5: Заменить ConfigMap**

`helm/charts/spark-explorer/templates/configmap.yaml` целиком:

```yaml
{{- include "spark-explorer.validateValues" . -}}
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ include "spark-explorer.fullname" . }}-config
  labels:
    {{- include "spark-explorer.labels" . | nindent 4 }}
data:
  # Spring Boot configuration: .Values.application as is. The Deployment mounts it at
  # /app/config/application.yml and passes the path in SPRING_CONFIG_ADDITIONAL_LOCATION, so it
  # overrides the application.yml packaged in the JAR key by key.
  application.yml: |
    {{- toYaml (.Values.application | default dict) | nindent 4 }}

  {{- if .Values.kerberos.enabled }}
  krb5.conf: |
    {{- .Values.kerberos.krb5Conf | nindent 4 }}
  {{- end }}

  {{- if .Values.customLdapCaCert }}
  ldap-ca.crt: |
    {{- .Values.customLdapCaCert | nindent 4 }}
  {{- end }}
```

- [ ] **Step 6: Заменить Deployment**

`helm/charts/spark-explorer/templates/deployment.yaml` целиком:

```yaml
{{- include "spark-explorer.validateValues" . -}}
{{- $external := eq (include "spark-explorer.databaseMode" .) "external" -}}
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ include "spark-explorer.fullname" . }}
  labels:
    {{- include "spark-explorer.labels" . | nindent 4 }}
spec:
  {{- if not .Values.autoscaling.enabled }}
  replicas: {{ .Values.replicaCount }}
  {{- end }}
  selector:
    matchLabels:
      {{- include "spark-explorer.selectorLabels" . | nindent 6 }}
  template:
    metadata:
      annotations:
        checksum/config: {{ include (print $.Template.BasePath "/configmap.yaml") . | sha256sum }}
        checksum/secret: {{ include (print $.Template.BasePath "/secret.yaml") . | sha256sum }}
        {{- with .Values.podAnnotations }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      labels:
        {{- include "spark-explorer.selectorLabels" . | nindent 8 }}
    spec:
      {{- with .Values.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      serviceAccountName: {{ include "spark-explorer.serviceAccountName" . }}
      securityContext:
        {{- toYaml .Values.podSecurityContext | nindent 8 }}
      containers:
        - name: {{ .Chart.Name }}
          securityContext:
            {{- toYaml .Values.securityContext | nindent 12 }}
          image: "{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}"
          imagePullPolicy: {{ .Values.image.pullPolicy }}
          ports:
            - name: http
              containerPort: {{ .Values.service.targetPort }}
              protocol: TCP
          env:
            - name: SPRING_CONFIG_ADDITIONAL_LOCATION
              value: "file:/app/config/application.yml"
            - name: JWT_SECRET_KEY
              valueFrom:
                secretKeyRef:
                  name: {{ include "spark-explorer.fullname" . }}-secrets
                  key: jwt-secret
            - name: LDAP_MANAGER_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: {{ include "spark-explorer.fullname" . }}-secrets
                  key: ldap-password
            {{- if .Values.database.url }}
            - name: SPRING_DATASOURCE_URL
              value: {{ .Values.database.url | quote }}
            {{- end }}
            {{- if .Values.database.username }}
            - name: SPRING_DATASOURCE_USERNAME
              value: {{ .Values.database.username | quote }}
            {{- end }}
            {{- if .Values.secrets.databasePassword }}
            - name: SPRING_DATASOURCE_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: {{ include "spark-explorer.fullname" . }}-secrets
                  key: database-password
            {{- end }}
            {{- if $external }}
            # Sessions and token revocations in the shared database (DefaultSessionStore, L2 JDBC)
            - name: HADOOP_SECURITY_SESSIONSTORE_TYPE
              value: "jdbc"
            {{- end }}
            {{- with .Values.extraEnv }}
            {{- toYaml . | nindent 12 }}
            {{- end }}
          {{- with .Values.envFrom }}
          envFrom:
            {{- toYaml . | nindent 12 }}
          {{- end }}
          livenessProbe:
            {{- toYaml .Values.livenessProbe | nindent 12 }}
          readinessProbe:
            {{- toYaml .Values.readinessProbe | nindent 12 }}
          resources:
            {{- toYaml .Values.resources | nindent 12 }}
          volumeMounts:
            - name: app-config
              mountPath: /app/config/application.yml
              subPath: application.yml
              readOnly: true
            {{- if .Values.kerberos.enabled }}
            - name: app-config
              mountPath: /etc/krb5.conf
              subPath: krb5.conf
              readOnly: true
            {{- end }}
            {{- if .Values.customLdapCaCert }}
            - name: app-config
              mountPath: /etc/ssl/certs/ldap-ca.crt
              subPath: ldap-ca.crt
              readOnly: true
            {{- end }}
            {{- if .Values.secrets.kerberosKeytabBase64 }}
            - name: keytab-volume
              mountPath: /etc/security/keytabs
              readOnly: true
            {{- end }}
            {{- if .Values.persistence.enabled }}
            - name: data-volume
              mountPath: {{ .Values.persistence.mountPath | default "/app/data" }}
            {{- end }}
      volumes:
        - name: app-config
          configMap:
            name: {{ include "spark-explorer.fullname" . }}-config
        {{- if .Values.secrets.kerberosKeytabBase64 }}
        - name: keytab-volume
          secret:
            secretName: {{ include "spark-explorer.fullname" . }}-secrets
            items:
              - key: spark-explorer.keytab
                path: spark-explorer.keytab
                mode: 0400
        {{- end }}
        {{- if .Values.persistence.enabled }}
        - name: data-volume
          persistentVolumeClaim:
            claimName: {{ include "spark-explorer.fullname" . }}-data
        {{- end }}
      {{- with .Values.nodeSelector }}
      nodeSelector:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.affinity }}
      affinity:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.tolerations }}
      tolerations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
```

- [ ] **Step 7: Добавить egress на порт БД**

В `helm/charts/spark-explorer/templates/networkpolicy.yaml` перед последней строкой `{{- end }}`:

```yaml
    {{- if eq (include "spark-explorer.databaseMode" .) "external" }}
    # External database from database.url: port from the URL, 5432 when absent
    - to: []
      ports:
        - protocol: TCP
          port: {{ include "spark-explorer.databasePort" . }}
    {{- end }}
```

- [ ] **Step 8: Переписать `values.yaml`**

Строки 1–4 (комментарий и `replicaCount: 1`) замените на:

```yaml
# Количество реплик. Больше одной реплики (или autoscaling.enabled: true) — только с внешней БД
# в database.url, иначе helm template/install завершается ошибкой: сессии и отзывы JWT-токенов
# (hadoop.security.session-store) реплики делят только через общую БД. Порядок перехода —
# docs/production-database.md.
replicaCount: 1
```

Строку 97 `# Персистентное хранилище (используется при локальной SQLite БД)` замените на:

```yaml
# Том /app/data. Встроенная H2 из JAR работает в памяти и том не использует.
# При replicaCount > 1 том запрещен (ошибка рендеринга): состояние хранит внешняя БД.
```

Строки 105–177 (от `# Конфигурация приложения` до пустой строки перед `# Секреты`) замените на:

```yaml
# База данных сервиса (spring.datasource). Пустой url — встроенная H2 из application.yml в JAR
# (jdbc:h2:mem:sparkexplorer, данные теряются при перезапуске пода), только replicaCount: 1. Внешний PostgreSQL:
# url "jdbc:postgresql://<host>:5432/<database>". Чарт передает url в SPRING_DATASOURCE_URL,
# включает hadoop.security.session-store.type=jdbc (переменная HADOOP_SECURITY_SESSIONSTORE_TYPE)
# и добавляет в NetworkPolicy egress на порт из url (5432, если порт не указан).
# URL без префикса jdbc: (sqlite:///..., postgresql://...) — ошибка рендеринга.
database:
  url: ""
  username: ""
  # Пароль — secrets.databasePassword (переменная SPRING_DATASOURCE_PASSWORD)

# Spring Boot-конфигурация сервиса (ключи application.yml). Чарт кладет секцию в ConfigMap
# <fullname>-config как application.yml, монтирует в /app/config/application.yml и передает путь
# в SPRING_CONFIG_ADDITIONAL_LOCATION: заданные здесь ключи перекрывают application.yml из JAR.
# JWT-секрет и пароль LDAP сюда не пишите: они приходят из Secret <fullname>-secrets через
# JWT_SECRET_KEY и LDAP_MANAGER_PASSWORD (плейсхолдеры в application.yml из JAR).
# Прежняя секция config (формат Python-сервиса) — ошибка рендеринга.
application:
  hadoop:
    security:
      auth:
        mode: ldap
      ldap:
        enabled: true
        url: "ldaps://ad.example.com:636"
        manager-dn: "cn=svc_spark_explorer,ou=services,dc=example,dc=com"
        user-search-base: "ou=users,dc=example,dc=com"
        user-search-filter: "(&(objectClass=user)(sAMAccountName={0}))"
      cors:
        allowed-origins:
          - "https://spark-explorer.example.com"
      cookie:
        secure: true
  # Кластеры Livy — список spark.clusters (ключи SparkProperties, пример в
  # docs/spark-admin-guide.md, раздел 2, шаг 4). Список целиком заменяет spark.clusters из JAR.
  # spark:
  #   clusters:
  #     - id: "prod-analytics"
  #       name: "Production Analytics (Livy)"
  #       type: "livy"
  #       livy-url: "http://livy-prod.example.com:8998"

# Дополнительные переменные окружения контейнера: ключи по правилам relaxed binding
# (например, HADOOP_SECURITY_COOKIE_SECURE) или секреты из собственных Secret через secretKeyRef
extraEnv: []
envFrom: []
```

- [ ] **Step 9: Проверить чарт helm-ом**

```bash
helm lint helm/charts/spark-explorer
helm lint helm/charts/spark-explorer -f helm/charts/spark-explorer/ci/postgres-ha-values.yaml
helm template t helm/charts/spark-explorer -f helm/charts/spark-explorer/ci/postgres-ha-values.yaml \
  | grep -E 'replicas:|name: (SPRING_|HADOOP_SECURITY_SESSIONSTORE_TYPE)|port: 5432'
```

Expected: `0 chart(s) failed` дважды; `grep` печатает `port: 5432`, `replicas: 2` и пять переменных `SPRING_CONFIG_ADDITIONAL_LOCATION`, `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD`, `HADOOP_SECURITY_SESSIONSTORE_TYPE`.

- [ ] **Step 10: Запустить тест и убедиться, что он проходит**

Команда из шага 3. Expected: `Tests run: 10, Failures: 0, Errors: 0, Skipped: 0`.

- [ ] **Step 11: Обновить README чарта**

`helm/charts/spark-explorer/README.md`, строка 13:

```markdown
- Хранение сессий и рабочих пространств: встроенная H2 из JAR (в памяти пода, одна реплика) или внешний PostgreSQL в `database.url` (несколько реплик, общие сессии и отзывы токенов).
```

Блок `yaml` в разделе «2. Установка с Kerberos keytab и внешним PostgreSQL» (строки 30–89) замените на:

```yaml
replicaCount: 2

image:
  repository: registry.company.local/analytics/spark-explorer
  tag: "0.1.0"

ingress:
  enabled: true
  hosts:
    - host: spark-explorer.company.local
      paths:
        - path: /
          pathType: Prefix

database:
  url: "jdbc:postgresql://postgres.analytics.svc:5432/spark_explorer"
  username: "spark_explorer"

secrets:
  jwtSecret: "<jwt_secret>"
  ldapBindPassword: "<ldap_password>"
  databasePassword: "<db_password>"
  # base64 -w 0 /path/to/spark-explorer.keytab
  kerberosKeytabBase64: "<keytab_base64>"

application:
  hadoop:
    security:
      auth:
        mode: hybrid
      cors:
        allowed-origins:
          - "https://spark-explorer.company.local"
      cookie:
        secure: true
      ldap:
        enabled: true
        url: "ldaps://dc.company.local:636"
        manager-dn: "cn=svc_spark_explorer,ou=services,dc=company,dc=local"
        user-search-base: "ou=users,dc=company,dc=local"
        user-search-filter: "(sAMAccountName={0})"
        group-search-base: "ou=groups,dc=company,dc=local"
      kerberos:
        enabled: true
        keytab: "/etc/security/keytabs/spark-explorer.keytab"
        service-principal: "HTTP/spark-explorer.company.local@COMPANY.LOCAL"
  spark:
    clusters:
      - id: "prod-analytics"
        name: "Production Analytics (Livy)"
        type: "livy"
        livy-url: "http://livy.company.local:8998"
        yarn-queues:
          - "root.analytics"
        default-queue: "root.analytics"

kerberos:
  enabled: true
  krb5Conf: |
    [libdefaults]
        default_realm = COMPANY.LOCAL
        dns_lookup_realm = false
        dns_lookup_kdc = true
        ticket_lifetime = 24h
        renew_lifetime = 7d
        forwardable = true

    [realms]
        COMPANY.LOCAL = {
            kdc = kdc.company.local:88
            admin_server = kdc.company.local:749
        }

    [domain_realm]
        .company.local = COMPANY.LOCAL
        company.local = COMPANY.LOCAL
```

После блока (перед «Установите чарт с этим файлом:») вставьте:

````markdown
Плейсхолдеры: `<jwt_secret>` — случайная строка не короче 32 символов (`openssl rand -hex 32`), `<ldap_password>` — пароль учетной записи из `manager-dn`, `<db_password>` — пароль пользователя PostgreSQL `spark_explorer` (подготовка базы — [docs/production-database.md](../../../docs/production-database.md), раздел 1), `<keytab_base64>` — вывод `base64 -w 0` для keytab.

### Параметры конфигурации сервиса

| Параметр | По умолчанию | Что делает | Когда менять |
|---|---|---|---|
| `application` | `hadoop.security`: `auth.mode: ldap`, LDAP `ldaps://ad.example.com:636`, `cookie.secure: true` | Spring Boot-конфигурация. Чарт кладет ее в ConfigMap `<fullname>-config` (ключ `application.yml`), монтирует в `/app/config/application.yml` и задает `SPRING_CONFIG_ADDITIONAL_LOCATION=file:/app/config/application.yml`. Ключи перекрывают `application.yml` из JAR; списки (`spark.clusters`) заменяются целиком | Всегда: LDAP, Kerberos SPNEGO, `spark.clusters` |
| `database.url` | `""` | JDBC URL → `SPRING_DATASOURCE_URL`. Пусто — встроенная H2 в памяти пода (`jdbc:h2:mem:sparkexplorer`) | Для `replicaCount` > 1 или `autoscaling.enabled: true`: `jdbc:postgresql://<host>:<port>/<database>` |
| `database.username` | `""` | → `SPRING_DATASOURCE_USERNAME` | Вместе с `database.url` |
| `secrets.jwtSecret` | публичная строка из `values.yaml` | Secret `<fullname>-secrets`, ключ `jwt-secret` → `JWT_SECRET_KEY` | Всегда: случайная строка не короче 32 символов |
| `secrets.ldapBindPassword` | публичная строка из `values.yaml` | ключ `ldap-password` → `LDAP_MANAGER_PASSWORD` (`hadoop.security.ldap.manager-password`) | При `auth.mode` `ldap` или `hybrid` |
| `secrets.databasePassword` | `""` | ключ `database-password` → `SPRING_DATASOURCE_PASSWORD` | Вместе с `database.url` |
| `extraEnv`, `envFrom` | `[]` | Дополнительные переменные контейнера | Ключи по правилам relaxed binding, секреты из своих Secret |

`jwt.secret-key` и `ldap.manager-password` в `application` не указывайте: значение из файла перекроет плейсхолдеры `${JWT_SECRET_KEY:}` и `${LDAP_MANAGER_PASSWORD:}` из JAR, и секрет окажется в ConfigMap.

Если `database.url` указывает на внешнюю БД (любой JDBC URL, кроме SQLite и встроенной H2 `jdbc:h2:file:`/`jdbc:h2:mem:`), чарт дополнительно задает `HADOOP_SECURITY_SESSIONSTORE_TYPE=jdbc` и добавляет в NetworkPolicy egress на порт из URL (5432, если порт не указан).

`helm template` / `helm upgrade` останавливаются с ошибкой:

| Сообщение начинается с | Причина | Что сделать |
|---|---|---|
| `values: "config" is the format of the former Python service` | В values осталась секция `config` | Перенесите ключи в `application`, URL БД — в `database.url` |
| `replicaCount=2 (autoscaling.enabled=false) needs an external database` | Несколько реплик без внешней БД | Задайте `database.url: jdbc:postgresql://...` |
| `... with persistence.enabled=true` | Несколько реплик и PVC | `persistence.enabled: false` |
| `database.url="..." is not a JDBC URL` | URL в формате SQLAlchemy | Префикс `jdbc:` |
````

Раздел «### 3. Несколько реплик и отзыв токенов» (строки 142–143) замените на:

```markdown
### 3. Несколько реплик и отзыв токенов
При `replicaCount` 2 и больше задайте `database.url` с внешним PostgreSQL и `persistence.enabled: false`, иначе рендеринг остановится с ошибкой. Драйвер PostgreSQL входит в JAR. Чарт включает `hadoop.security.session-store.type=jdbc`: сессии и отозванные JWT-токены хранятся в таблицах `active_sessions` и `revoked_tokens` общей БД (L1 — кэш Caffeine в памяти пода, L2 — PostgreSQL). После выхода пользователя (`POST /api/v1/auth/logout`) токен отклоняют все реплики.
```

- [ ] **Step 12: Обновить руководство администратора**

В `docs/spark-admin-guide.md`, раздел 4.1, «Шаг 2: Параметры `custom-values.yaml`»: абзац «**Внимание:** чарт `helm/charts/spark-explorer` не передает ...», блок `yaml` и абзац «Плейсхолдеры: ...» (строки 417–467) замените на:

````markdown
Чарт передает сервису Spring-конфигурацию из секции `application`: рендерит ее в ConfigMap `<fullname>-config` (ключ `application.yml`), монтирует в `/app/config/application.yml` и задает `SPRING_CONFIG_ADDITIONAL_LOCATION=file:/app/config/application.yml`. Ключи те же, что в `application.yml` на шаге 4 раздела 2. JWT-секрет и пароль LDAP чарт берет из `secrets.*` и передает в `JWT_SECRET_KEY` и `LDAP_MANAGER_PASSWORD`; в `application` их не пишите. Полный список параметров и ошибок рендеринга — в [README чарта](../helm/charts/spark-explorer/README.md).

```yaml
# Две реплики: сессии и отзывы токенов общие через PostgreSQL. Без database.url
# и с persistence.enabled: true helm upgrade остановится с ошибкой.
replicaCount: 2

image:
  repository: ghcr.io/company/hadoop-explorer/spark
  tag: "1.0.0"
  pullPolicy: IfNotPresent

imagePullSecrets:
  - name: ghcr-secret

service:
  type: ClusterIP
  port: 80
  targetPort: 8004

ingress:
  enabled: true
  className: "nginx"
  annotations:
    cert-manager.io/cluster-issuer: "letsencrypt-corp"
    nginx.ingress.kubernetes.io/proxy-read-timeout: "300"
    nginx.ingress.kubernetes.io/proxy-send-timeout: "300"
  hosts:
    - host: spark.company.local
      paths:
        - path: /
          pathType: Prefix
  tls:
    - secretName: spark-tls-cert
      hosts:
        - spark.company.local

resources:
  limits:
    cpu: "2"
    memory: "3Gi"
  requests:
    cpu: "500m"
    memory: "1Gi"

database:
  url: "jdbc:postgresql://postgres-ha.database.svc.cluster.local:5432/spark_explorer"
  username: "spark_explorer"

persistence:
  enabled: false

# Попадают в Secret <fullname>-secrets. Keytab и krb5.conf передаются через
# --set / --set-file на шаге 3 и монтируются в /etc/security/keytabs/spark-explorer.keytab
# и /etc/krb5.conf.
secrets:
  jwtSecret: "<jwt_secret>"
  ldapBindPassword: "<ldap_password>"
  databasePassword: "<db_password>"

kerberos:
  enabled: true

application:
  hadoop:
    security:
      auth:
        mode: ldap
      cors:
        allowed-origins:
          - "https://spark.company.local"
      cookie:
        secure: true
      ldap:
        enabled: true
        url: "ldaps://ldap.company.local:636"
        manager-dn: "cn=svc_spark,ou=services,dc=company,dc=local"
        user-search-base: "ou=users,dc=company,dc=local"
        user-search-filter: "(sAMAccountName={0})"
      kerberos:
        enabled: true
        keytab: "/etc/security/keytabs/spark-explorer.keytab"
        service-principal: "HTTP/spark.company.local@COMPANY.LOCAL"
  spark:
    clusters:
      - id: "prod-analytics"
        name: "Production Analytics (Livy)"
        type: "livy"
        livy-url: "http://livy.company.local:8998"
        yarn-queues:
          - "root.analytics"
        default-queue: "root.analytics"
```

Плейсхолдеры: `<jwt_secret>` — например, вывод `openssl rand -hex 32`; `<ldap_password>` — пароль учетной записи из `manager-dn`; `<db_password>` — пароль пользователя `spark_explorer` в PostgreSQL (подготовка базы — [docs/production-database.md](production-database.md), раздел 1).

Проверка после шага 3: `kubectl exec -n hadoop-explorer deploy/spark-explorer -- cat /app/config/application.yml` выводит секцию `application`.
````

- [ ] **Step 13: Commit (только по команде пользователя)**

```bash
git add backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/HelmChartSpringConfigTest.java \
  helm/charts/spark-explorer docs/spark-admin-guide.md
git commit -m "fix(helm): deliver Spring configuration and database settings in the spark-explorer chart"
```

---

### Task 4: чарт `hdfs-explorer` (включая `HDFS_SECRET_KEY` → `JWT_SECRET_KEY`)

**Files:**
- Create: `helm/charts/hdfs-explorer/ci/postgres-ha-values.yaml`
- Modify: `backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/HelmChartSpringConfigTest.java` (пять строк `@ValueSource`)
- Modify: `helm/charts/hdfs-explorer/templates/_helpers.tpl` (дописать), `templates/networkpolicy.yaml` (перед последней строкой)
- Modify (полная замена): `helm/charts/hdfs-explorer/templates/configmap.yaml`, `templates/deployment.yaml`
- Modify: `helm/charts/hdfs-explorer/values.yaml:1-4,93-165,204`, `.helmignore`, `README.md:13,57-111,124`, `docs/hdfs-admin-guide.md:391-516`

**Interfaces:**
- Consumes: `@ValueSource(strings = {"sql", "spark"})` из задачи 3; пустой `driver-class-name` в `backend/hdfs/src/main/resources/application.yml`.
- Produces: `@ValueSource(strings = {"hdfs", "sql", "spark"})`; шаблоны `"hdfs-explorer.*"`. В `hdfs-explorer.validateValues` дополнительно `fail` на верхнеуровневый `clusters` (формат Python-сервиса).

Сейчас `deployment.yaml:61` передает `HDFS_SECRET_KEY`, а `backend/hdfs/src/main/resources/application.yml:36` читает `JWT_SECRET_KEY`: вне mock-режима `SecurityConfigurationValidator` останавливает сервис с `hadoop.security.jwt.secret-key is not set`. Тест `haValuesBindAsSpringConfiguration` ловит это утверждением `assertEquals("ci-jwt-secret-...", security.getJwt().getSecretKey())`.

- [ ] **Step 1: Создать значения для HA-рендеринга**

`helm/charts/hdfs-explorer/ci/postgres-ha-values.yaml`:

```yaml
# Two replicas on an external PostgreSQL. Rendered by `make helm-lint` and by
# HelmChartSpringConfigTest (backend/common-security-starter), which binds the result the way
# Spring Boot does at startup. Not packaged into the chart (.helmignore: ci/).
replicaCount: 2

database:
  url: "jdbc:postgresql://postgres.ci.svc:5432/explorer"
  username: "explorer"

# The state lives in PostgreSQL; a ReadWriteOnce PVC cannot be mounted by pods on several nodes
persistence:
  enabled: false

secrets:
  jwtSecret: "ci-jwt-secret-that-is-at-least-32-characters-long"
  ldapBindPassword: "ci-ldap-password"
  databasePassword: "ci-db-password"
```

В `helm/charts/hdfs-explorer/.helmignore` добавьте последней строкой `ci/`.

- [ ] **Step 2: Включить hdfs-explorer в тест**

В `HelmChartSpringConfigTest.java` замените все пять вхождений `@ValueSource(strings = {"sql", "spark"})` на:

```java
    @ValueSource(strings = {"hdfs", "sql", "spark"})
```

- [ ] **Step 3: Запустить тест и убедиться, что он падает**

```bash
export JAVA_HOME="$(make -s check-jdk21 | sed -n 's/^Java 21: //p')"
mvn -B test -f backend/common-security-starter/pom.xml -Dtest=HelmChartSpringConfigTest
```

Expected: `BUILD FAILURE`, `Tests run: 15`; падают пять случаев `[hdfs-explorer]` (`expected: <2> but was: <1>`, `ConfigMap t-hdfs-explorer-config has no application.yml key`, `expected: not equal but was: <0>`), остальные проходят.

- [ ] **Step 4: Добавить шаблоны проверки значений**

Допишите в конец `helm/charts/hdfs-explorer/templates/_helpers.tpl`:

```yaml
{{/*
Database mode derived from .Values.database.url:
  "embedded" - empty URL, SQLite or embedded H2 (file/mem): one pod only, the data is not shared;
  "external" - any other JDBC URL (PostgreSQL, H2 server mode): shared by every pod.
A URL without the "jdbc:" prefix (the SQLAlchemy form of the former Python services, such as
sqlite:///... or postgresql://...) fails rendering: Spring Boot cannot use it.
*/}}
{{- define "hdfs-explorer.databaseMode" -}}
{{- $url := .Values.database.url | default "" | lower -}}
{{- if eq $url "" -}}
embedded
{{- else if not (hasPrefix "jdbc:" $url) -}}
{{- fail (printf "database.url=%q is not a JDBC URL; expected jdbc:postgresql://<host>:<port>/<database>" .Values.database.url) -}}
{{- else -}}
{{- $u := trimPrefix "jdbc:" $url -}}
{{- if or (hasPrefix "sqlite:" $u) (and (hasPrefix "h2:" $u) (not (hasPrefix "h2:tcp:" $u)) (not (hasPrefix "h2:ssl:" $u))) -}}
embedded
{{- else -}}
external
{{- end -}}
{{- end -}}
{{- end }}

{{/*
TCP port of the external database: the ":<port>/" part of database.url, 5432 when absent.
*/}}
{{- define "hdfs-explorer.databasePort" -}}
{{- $port := regexFind ":[0-9]+/" (.Values.database.url | default "") | trimAll ":/" -}}
{{- $port | default "5432" -}}
{{- end }}

{{/*
Fails rendering on values the Java service cannot run with:
  - the legacy "config" and "clusters" sections (Python service format, ignored by Spring Boot);
  - several pods (replicaCount > 1 or autoscaling) on an embedded database: sessions and token
    revocations live in hadoop.security.session-store, which is shared only through an external
    spring.datasource;
  - several pods with persistence.enabled: one ReadWriteOnce PVC cannot be attached on several nodes.
*/}}
{{- define "hdfs-explorer.validateValues" -}}
{{- if hasKey .Values "config" -}}
{{- fail "values: \"config\" is the format of the former Python service and is ignored by the Java service; move Spring Boot keys to \"application\" and the database URL to \"database.url\" (see the chart README)" -}}
{{- end -}}
{{- if hasKey .Values "clusters" -}}
{{- fail "values: top-level \"clusters\" is the format of the former Python service; move the list to \"application.hadoop.hdfs.clusters\" with Spring keys (webhdfs-urls, auth-type, ...)" -}}
{{- end -}}
{{- $multi := or .Values.autoscaling.enabled (gt (.Values.replicaCount | int) 1) -}}
{{- if and $multi (eq (include "hdfs-explorer.databaseMode" .) "embedded") -}}
{{- fail (printf "replicaCount=%v (autoscaling.enabled=%v) needs an external database: set database.url to jdbc:postgresql://<host>:<port>/<database>, otherwise every pod keeps its own sessions and token revocations" .Values.replicaCount .Values.autoscaling.enabled) -}}
{{- end -}}
{{- if and $multi .Values.persistence.enabled -}}
{{- fail (printf "replicaCount=%v (autoscaling.enabled=%v) with persistence.enabled=true: every pod would mount the same PersistentVolumeClaim, and a ReadWriteOnce volume cannot be attached on several nodes; set persistence.enabled=false, the external database keeps the state" .Values.replicaCount .Values.autoscaling.enabled) -}}
{{- end -}}
{{- end }}
```

- [ ] **Step 5: Заменить ConfigMap**

`helm/charts/hdfs-explorer/templates/configmap.yaml` целиком (ключ `clusters.yaml` убран: список кластеров теперь в `application.hadoop.hdfs.clusters`):

```yaml
{{- include "hdfs-explorer.validateValues" . -}}
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ include "hdfs-explorer.fullname" . }}-config
  labels:
    {{- include "hdfs-explorer.labels" . | nindent 4 }}
data:
  # Spring Boot configuration: .Values.application as is. The Deployment mounts it at
  # /app/config/application.yml and passes the path in SPRING_CONFIG_ADDITIONAL_LOCATION, so it
  # overrides the application.yml packaged in the JAR key by key.
  application.yml: |
    {{- toYaml (.Values.application | default dict) | nindent 4 }}

  {{- if .Values.kerberos.enabled }}
  krb5.conf: |
    {{- .Values.kerberos.krb5Conf | nindent 4 }}
  {{- end }}

  {{- if .Values.customLdapCaCert }}
  ldap-ca.crt: |
    {{- .Values.customLdapCaCert | nindent 4 }}
  {{- end }}
```

- [ ] **Step 6: Заменить Deployment**

`helm/charts/hdfs-explorer/templates/deployment.yaml` целиком:

```yaml
{{- include "hdfs-explorer.validateValues" . -}}
{{- $external := eq (include "hdfs-explorer.databaseMode" .) "external" -}}
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ include "hdfs-explorer.fullname" . }}
  labels:
    {{- include "hdfs-explorer.labels" . | nindent 4 }}
spec:
  {{- if not .Values.autoscaling.enabled }}
  replicas: {{ .Values.replicaCount }}
  {{- end }}
  selector:
    matchLabels:
      {{- include "hdfs-explorer.selectorLabels" . | nindent 6 }}
  template:
    metadata:
      annotations:
        checksum/config: {{ include (print $.Template.BasePath "/configmap.yaml") . | sha256sum }}
        checksum/secret: {{ include (print $.Template.BasePath "/secret.yaml") . | sha256sum }}
        {{- with .Values.podAnnotations }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      labels:
        {{- include "hdfs-explorer.selectorLabels" . | nindent 8 }}
    spec:
      {{- with .Values.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      serviceAccountName: {{ include "hdfs-explorer.serviceAccountName" . }}
      securityContext:
        {{- toYaml .Values.podSecurityContext | nindent 8 }}
      containers:
        - name: {{ .Chart.Name }}
          securityContext:
            {{- toYaml .Values.securityContext | nindent 12 }}
          image: "{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}"
          imagePullPolicy: {{ .Values.image.pullPolicy }}
          ports:
            - name: http
              containerPort: 8000
              protocol: TCP
          env:
            - name: SPRING_CONFIG_ADDITIONAL_LOCATION
              value: "file:/app/config/application.yml"
            - name: JWT_SECRET_KEY
              valueFrom:
                secretKeyRef:
                  name: {{ include "hdfs-explorer.fullname" . }}-secrets
                  key: jwt-secret
            - name: LDAP_MANAGER_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: {{ include "hdfs-explorer.fullname" . }}-secrets
                  key: ldap-password
            {{- if .Values.database.url }}
            - name: SPRING_DATASOURCE_URL
              value: {{ .Values.database.url | quote }}
            {{- end }}
            {{- if .Values.database.username }}
            - name: SPRING_DATASOURCE_USERNAME
              value: {{ .Values.database.username | quote }}
            {{- end }}
            {{- if .Values.secrets.databasePassword }}
            - name: SPRING_DATASOURCE_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: {{ include "hdfs-explorer.fullname" . }}-secrets
                  key: database-password
            {{- end }}
            {{- if $external }}
            # Sessions and token revocations in the shared database (DefaultSessionStore, L2 JDBC)
            - name: HADOOP_SECURITY_SESSIONSTORE_TYPE
              value: "jdbc"
            {{- end }}
            {{- with .Values.extraEnv }}
            {{- toYaml . | nindent 12 }}
            {{- end }}
          {{- with .Values.envFrom }}
          envFrom:
            {{- toYaml . | nindent 12 }}
          {{- end }}
          livenessProbe:
            {{- toYaml .Values.livenessProbe | nindent 12 }}
          readinessProbe:
            {{- toYaml .Values.readinessProbe | nindent 12 }}
          resources:
            {{- toYaml .Values.resources | nindent 12 }}
          volumeMounts:
            - name: app-config
              mountPath: /app/config/application.yml
              subPath: application.yml
              readOnly: true
            {{- if .Values.kerberos.enabled }}
            - name: app-config
              mountPath: /etc/krb5.conf
              subPath: krb5.conf
            {{- end }}
            {{- if .Values.customLdapCaCert }}
            - name: app-config
              mountPath: /etc/ssl/certs/ldap-ca.crt
              subPath: ldap-ca.crt
            {{- end }}
            {{- if .Values.secrets.kerberosKeytabBase64 }}
            - name: keytab-volume
              mountPath: /etc/security/keytabs
              readOnly: true
            {{- end }}
            {{- if .Values.persistence.enabled }}
            - name: data-volume
              mountPath: /app/data
            {{- end }}
            - name: tmp-volume
              mountPath: /tmp
      volumes:
        {{- if .Values.persistence.enabled }}
        - name: data-volume
          persistentVolumeClaim:
            claimName: {{ include "hdfs-explorer.fullname" . }}-data
        {{- end }}
        - name: tmp-volume
          emptyDir: {}
        - name: app-config
          configMap:
            name: {{ include "hdfs-explorer.fullname" . }}-config
        {{- if .Values.secrets.kerberosKeytabBase64 }}
        - name: keytab-volume
          secret:
            secretName: {{ include "hdfs-explorer.fullname" . }}-secrets
            items:
              - key: hdfs-explorer.keytab
                path: hdfs-explorer.keytab
                mode: 0400
        {{- end }}
      {{- with .Values.nodeSelector }}
      nodeSelector:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.affinity }}
      affinity:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.tolerations }}
      tolerations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
```

- [ ] **Step 7: Добавить egress на порт БД**

В `helm/charts/hdfs-explorer/templates/networkpolicy.yaml` перед последней строкой `{{- end }}` (после блока `customRules`):

```yaml
    {{- if eq (include "hdfs-explorer.databaseMode" .) "external" }}
    # External database from database.url: port from the URL, 5432 when absent
    - to: []
      ports:
        - protocol: TCP
          port: {{ include "hdfs-explorer.databasePort" . }}
    {{- end }}
```

- [ ] **Step 8: Переписать `values.yaml`**

Строки 1–4 (комментарий и `replicaCount: 1`) замените на:

```yaml
# Количество реплик. Больше одной реплики (или autoscaling.enabled: true) — только с внешней БД
# в database.url, иначе helm template/install завершается ошибкой: сессии и отзывы JWT-токенов
# (hadoop.security.session-store) реплики делят только через общую БД. Порядок перехода —
# docs/production-database.md.
replicaCount: 1
```

Строки 93–165 (от `# Конфигурация приложения` до пустой строки перед `# Секретные значения ...`, то есть секции `config` и `clusters`) замените на:

```yaml
# База данных сервиса (spring.datasource). Пустой url — встроенная H2 из application.yml в JAR
# (jdbc:h2:mem:hdfs, данные теряются при перезапуске пода), только replicaCount: 1. Внешний PostgreSQL:
# url "jdbc:postgresql://<host>:5432/<database>". Чарт передает url в SPRING_DATASOURCE_URL,
# включает hadoop.security.session-store.type=jdbc (переменная HADOOP_SECURITY_SESSIONSTORE_TYPE)
# и добавляет в NetworkPolicy egress на порт из url (5432, если порт не указан).
# URL без префикса jdbc: (sqlite:///..., postgresql://...) — ошибка рендеринга.
database:
  url: ""
  username: ""
  # Пароль — secrets.databasePassword (переменная SPRING_DATASOURCE_PASSWORD)

# Spring Boot-конфигурация сервиса (ключи application.yml). Чарт кладет секцию в ConfigMap
# <fullname>-config как application.yml, монтирует в /app/config/application.yml и передает путь
# в SPRING_CONFIG_ADDITIONAL_LOCATION: заданные здесь ключи перекрывают application.yml из JAR.
# JWT-секрет и пароль LDAP сюда не пишите: они приходят из Secret <fullname>-secrets через
# JWT_SECRET_KEY и LDAP_MANAGER_PASSWORD (плейсхолдеры в application.yml из JAR).
# Прежняя секция config (формат Python-сервиса) — ошибка рендеринга.
application:
  hadoop:
    security:
      auth:
        mode: ldap
      ldap:
        enabled: true
        url: "ldaps://ad.example.com:636"
        manager-dn: "cn=svc-hdfs-explorer,ou=Service Accounts,dc=example,dc=com"
        user-search-base: "ou=Users,dc=example,dc=com"
        user-search-filter: "(&(objectClass=user)(sAMAccountName={0}))"
      cors:
        allowed-origins:
          - "https://hdfs-explorer.example.com"
      cookie:
        secure: true
    # Кластеры HDFS — список hadoop.hdfs.clusters (ключи HdfsProperties, пример в
    # docs/hdfs-admin-guide.md, раздел 2, шаг 4). Список целиком заменяет hadoop.hdfs.clusters из JAR.
    # hdfs:
    #   clusters:
    #     - id: "prod-datalake"
    #       name: "Production DataLake"
    #       webhdfs-urls:
    #         - "http://nn01.prod.example.com:9870/webhdfs/v1"
    #       auth-type: "kerberos"
    #       service-principal: "hdfs-explorer/hdfs-explorer.prod.example.com@EXAMPLE.COM"
    #       keytab-path: "/etc/security/keytabs/hdfs-explorer.keytab"

# Дополнительные переменные окружения контейнера: ключи по правилам relaxed binding
# (например, HADOOP_SECURITY_COOKIE_SECURE) или секреты из собственных Secret через secretKeyRef
extraEnv: []
envFrom: []
```

Строку 204 `# Хранилище для персистентной базы данных токенов и rate limits (SQLite)` замените на:

```yaml
# Том /app/data. Встроенная H2 из JAR работает в памяти и том не использует.
# При replicaCount > 1 том запрещен (ошибка рендеринга): задайте persistence.enabled: false.
```

- [ ] **Step 9: Проверить чарт helm-ом**

```bash
helm lint helm/charts/hdfs-explorer
helm lint helm/charts/hdfs-explorer -f helm/charts/hdfs-explorer/ci/postgres-ha-values.yaml
helm template t helm/charts/hdfs-explorer | grep -E 'name: (JWT_SECRET_KEY|HDFS_)'
helm template t helm/charts/hdfs-explorer --set 'clusters[0].id=x' 2>&1 | head -1
```

Expected: `0 chart(s) failed` дважды; третья команда печатает только `- name: JWT_SECRET_KEY` (ни одной `HDFS_*`); четвертая — `Error: execution error at (hdfs-explorer/templates/deployment.yaml:1:4): values: top-level "clusters" is the format of the former Python service; ...`.

- [ ] **Step 10: Запустить тест и убедиться, что он проходит**

Команда из шага 3. Expected: `Tests run: 15, Failures: 0, Errors: 0, Skipped: 0`.

- [ ] **Step 11: Обновить README чарта**

`helm/charts/hdfs-explorer/README.md`, строка 13 (пункт «Хранилище: ...») замените на:

```markdown
- Хранилище: встроенная H2 из JAR (в памяти пода, одна реплика) или внешний PostgreSQL в `database.url` (несколько реплик, общие сессии и отзывы токенов). Несколько реплик (`replicaCount` > 1 или `autoscaling.enabled: true`) без внешней БД или с `persistence.enabled: true` останавливают `helm template` с ошибкой.
```

В разделе «Вариант А: параметры в values» замените блоки `config:` и `clusters:` (строки 63–86) на:

```yaml
replicaCount: 2

database:
  url: "jdbc:postgresql://postgres.hdfs-system.svc:5432/hdfs_explorer"
  username: "hdfs_explorer"

persistence:
  enabled: false

application:
  hadoop:
    security:
      auth:
        mode: ldap
      cors:
        allowed-origins:
          - "https://hdfs.corp.example.com"
      cookie:
        secure: true
      ldap:
        enabled: true
        url: "ldaps://dc01.corp.example.com:636"
        manager-dn: "cn=svc-hdfs,ou=Services,dc=corp,dc=example,dc=com"
        user-search-base: "ou=Users,dc=corp,dc=example,dc=com"
        user-search-filter: "(sAMAccountName={0})"
        group-search-base: "ou=Groups,dc=corp,dc=example,dc=com"
    hdfs:
      clusters:
        - id: "prod-cluster"
          name: "Production DataLake"
          webhdfs-urls:
            - "http://nn01.corp.example.com:9870/webhdfs/v1"
            - "http://nn02.corp.example.com:9870/webhdfs/v1"
          auth-type: "kerberos"
          service-principal: "hdfs-explorer/hdfs.corp.example.com@CORP.EXAMPLE.COM"
          keytab-path: "/etc/security/keytabs/hdfs-explorer.keytab"
          mock-storage: false
          acl:
            allowed-groups:
              - "data-platform"
              - "analysts"
            read-only-groups:
              - "analysts"
```

В том же блоке строку `  kerberosKeytabBase64: "ВСТАВИТЬ_СЮДА_KEYTAB_B64"` замените на `  kerberosKeytabBase64: "<keytab_base64>"  # base64 -w 0 hdfs-explorer.keytab`, а значения `jwtSecret`, `ldapBindPassword`, `databasePassword` — на `"<jwt_secret>"`, `"<ldap_password>"`, `"<db_password>"`.

Раздел «Вариант Б: существующий Secret ...» (строки 99–111) замените на:

```markdown
### Секрет и переменные окружения
Чарт сам создает Secret `<fullname>-secrets` из `secrets.*` и передает сервису `JWT_SECRET_KEY` (ключ `jwt-secret`), `LDAP_MANAGER_PASSWORD` (`ldap-password`) и `SPRING_DATASOURCE_PASSWORD` (`database-password`, если задан). Параметра `existingSecret` в чарте нет: Secret с именем `<fullname>-secrets`, созданный вручную, остановит `helm install` ошибкой о существующем ресурсе. Секреты из External Secrets / Vault передавайте под своими именами через `extraEnv` (`valueFrom.secretKeyRef`).

Spring-конфигурация сервиса — секция `application`: чарт кладет ее в ConfigMap `<fullname>-config` (ключ `application.yml`), монтирует в `/app/config/application.yml` и задает `SPRING_CONFIG_ADDITIONAL_LOCATION=file:/app/config/application.yml`. При внешней БД чарт задает `HADOOP_SECURITY_SESSIONSTORE_TYPE=jdbc` и egress NetworkPolicy на порт из `database.url` (5432 без порта). Секции `config` и `clusters` прежнего формата останавливают рендеринг: перенесите ключи в `application` (`hadoop.security.*`, `hadoop.hdfs.clusters`).
```

Последнее предложение раздела «CA-сертификат для LDAPS» (строка 124) замените на:

```markdown
Чарт смонтирует его в `/etc/ssl/certs/ldap-ca.crt`. Сервис этот файл сам не читает: ключа с путем к CA-сертификату LDAP в `hadoop.security.ldap` нет.
```

- [ ] **Step 12: Обновить руководство администратора**

В `docs/hdfs-admin-guide.md`, раздел 4.1, замените «Шаг 1», «Шаг 2» и «Шаг 3» (строки 391–516, до `---` перед «## 5») на:

````markdown
#### Шаг 1: секреты Kubernetes
Чарт сам создает Secret `<fullname>-secrets` (при имени релиза `hdfs-explorer` — `hdfs-explorer-secrets`) из `secrets.*`: JWT-секрет, пароль LDAP, пароль БД и keytab. Не создавайте Secret с таким именем вручную: `helm install` остановится с ошибкой о существующем ресурсе.

```bash
kubectl create namespace hadoop-explorer

# Секрет для скачивания образов из GHCR
kubectl create secret docker-registry ghcr-secret \
  --namespace hadoop-explorer \
  --docker-server=ghcr.io \
  --docker-username="<github-username>" \
  --docker-password="<github-token-with-read:packages>"
```

#### Шаг 2: параметры `custom-values.yaml`
Чарт передает сервису Spring-конфигурацию из секции `application`: рендерит ее в ConfigMap `<fullname>-config` (ключ `application.yml`), монтирует в `/app/config/application.yml` и задает `SPRING_CONFIG_ADDITIONAL_LOCATION=file:/app/config/application.yml`. Ключи те же, что в `application.yml` на шаге 4 раздела 2. JWT-секрет и пароль LDAP чарт передает в `JWT_SECRET_KEY` и `LDAP_MANAGER_PASSWORD`; в `application` их не пишите. Список параметров и ошибок рендеринга — в [README чарта](../helm/charts/hdfs-explorer/README.md).

```yaml
# Две реплики: сессии и отзывы токенов общие через PostgreSQL. Без database.url
# и с persistence.enabled: true helm upgrade остановится с ошибкой.
replicaCount: 2

image:
  repository: ghcr.io/company/hadoop-explorer/hdfs
  tag: "1.0.0"
  pullPolicy: IfNotPresent

imagePullSecrets:
  - name: ghcr-secret

ingress:
  enabled: true
  className: "nginx"
  annotations:
    cert-manager.io/cluster-issuer: "letsencrypt-corp"
    nginx.ingress.kubernetes.io/proxy-body-size: "1024m" # Для загрузки больших файлов
    nginx.ingress.kubernetes.io/proxy-read-timeout: "300"
    nginx.ingress.kubernetes.io/proxy-send-timeout: "300"
  hosts:
    - host: hdfs.company.local
      paths:
        - path: /
          pathType: Prefix
  tls:
    - secretName: hdfs-tls-cert
      hosts:
        - hdfs.company.local

resources:
  limits:
    cpu: "2"
    memory: "2Gi"
  requests:
    cpu: "500m"
    memory: "512Mi"

database:
  url: "jdbc:postgresql://postgres-ha.database.svc.cluster.local:5432/hdfs_explorer"
  username: "hdfs_explorer"

persistence:
  enabled: false

# Keytab (secrets.kerberosKeytabBase64) и krb5.conf (kerberos.krb5Conf) передаются на шаге 3
# и монтируются в /etc/security/keytabs/hdfs-explorer.keytab и /etc/krb5.conf.
secrets:
  jwtSecret: "<jwt_secret>"
  ldapBindPassword: "<ldap_password>"
  databasePassword: "<db_password>"

kerberos:
  enabled: true

application:
  hadoop:
    security:
      auth:
        mode: ldap
      cors:
        allowed-origins:
          - "https://hdfs.company.local"
      cookie:
        secure: true
      ldap:
        enabled: true
        url: "ldaps://ldap.company.local:636"
        manager-dn: "cn=svc_hdfs,ou=services,dc=company,dc=local"
        user-search-base: "ou=users,dc=company,dc=local"
        user-search-filter: "(sAMAccountName={0})"
    hdfs:
      clusters:
        - id: "prod-hdfs"
          name: "Production Cluster"
          hdfs-rpc-urls:
            - "hdfs://nn01.hadoop.company.local:8020"
            - "hdfs://nn02.hadoop.company.local:8020"
          webhdfs-urls:
            - "http://nn01.hadoop.company.local:9870/webhdfs/v1"
          auth-type: "kerberos"
          service-principal: "hdfs/hdfs.company.local@COMPANY.LOCAL"
          keytab-path: "/etc/security/keytabs/hdfs-explorer.keytab"
          mock-storage: false

podDisruptionBudget:
  minAvailable: 1
```

Плейсхолдеры: `<jwt_secret>` — например, вывод `openssl rand -hex 32`; `<ldap_password>` — пароль учетной записи из `manager-dn`; `<db_password>` — пароль пользователя `hdfs_explorer` в PostgreSQL (подготовка базы — [docs/production-database.md](production-database.md), раздел 1).

#### Шаг 3: установка через Helm
```bash
helm upgrade --install hdfs-explorer ./helm/charts/hdfs-explorer \
  --namespace hadoop-explorer \
  -f custom-values.yaml \
  --set-file kerberos.krb5Conf=/etc/krb5.conf \
  --set secrets.kerberosKeytabBase64="$(base64 < /etc/security/keytabs/hdfs-explorer.keytab | tr -d '\n')"

kubectl get pods -n hadoop-explorer -l app.kubernetes.io/name=hdfs-explorer
```

Под в `CrashLoopBackOff` с `hadoop.security.jwt.secret-key is not set` в `kubectl logs` означает, что `JWT_SECRET_KEY` не дошел до контейнера: проверьте `kubectl exec -n hadoop-explorer deploy/hdfs-explorer -- printenv JWT_SECRET_KEY`.
````

- [ ] **Step 13: Commit (только по команде пользователя)**

```bash
git add backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/HelmChartSpringConfigTest.java \
  helm/charts/hdfs-explorer docs/hdfs-admin-guide.md
git commit -m "fix(helm): pass JWT_SECRET_KEY and Spring configuration in the hdfs-explorer chart"
```

---

### Task 5: чарт `yarn-explorer`

**Files:**
- Create: `helm/charts/yarn-explorer/ci/postgres-ha-values.yaml`
- Modify: `backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/HelmChartSpringConfigTest.java` (пять строк `@ValueSource`)
- Modify: `helm/charts/yarn-explorer/templates/_helpers.tpl` (дописать), `templates/networkpolicy.yaml` (перед последней строкой)
- Modify (полная замена): `helm/charts/yarn-explorer/templates/configmap-app.yaml`, `templates/deployment.yaml`
- Modify: `helm/charts/yarn-explorer/values.yaml:1-4,39-54,106,113,161-273`, `.helmignore`, `README.md:11,114-225`, `docs/yarn-admin-guide.md:465-556`

**Interfaces:**
- Consumes: `@ValueSource(strings = {"hdfs", "sql", "spark"})` из задачи 4; `driverClassName: ${YARN_DB_DRIVER:}` из задачи 1.
- Produces: `@ValueSource(strings = {"yarn", "hdfs", "sql", "spark"})`; шаблоны `"yarn-explorer.*"`. `configmap-krb5.yaml` не меняется; тест выбирает ConfigMap по суффиксу имени `-config`.

- [ ] **Step 1: Создать значения для HA-рендеринга**

`helm/charts/yarn-explorer/ci/postgres-ha-values.yaml`:

```yaml
# Two replicas on an external PostgreSQL. Rendered by `make helm-lint` and by
# HelmChartSpringConfigTest (backend/common-security-starter), which binds the result the way
# Spring Boot does at startup. Not packaged into the chart (.helmignore: ci/).
replicaCount: 2

database:
  url: "jdbc:postgresql://postgres.ci.svc:5432/explorer"
  username: "explorer"

# The state lives in PostgreSQL; a ReadWriteOnce PVC cannot be mounted by pods on several nodes
persistence:
  enabled: false

secrets:
  jwtSecret: "ci-jwt-secret-that-is-at-least-32-characters-long"
  ldapBindPassword: "ci-ldap-password"
  databasePassword: "ci-db-password"
```

В `helm/charts/yarn-explorer/.helmignore` добавьте последней строкой `ci/`.

- [ ] **Step 2: Включить yarn-explorer в тест**

В `HelmChartSpringConfigTest.java` замените все пять вхождений `@ValueSource(strings = {"hdfs", "sql", "spark"})` на:

```java
    @ValueSource(strings = {"yarn", "hdfs", "sql", "spark"})
```

- [ ] **Step 3: Запустить тест и убедиться, что он падает**

```bash
export JAVA_HOME="$(make -s check-jdk21 | sed -n 's/^Java 21: //p')"
mvn -B test -f backend/common-security-starter/pom.xml -Dtest=HelmChartSpringConfigTest
```

Expected: `BUILD FAILURE`, `Tests run: 20`; падают пять случаев `[yarn-explorer]` (`expected: <2> but was: <1>`, `ConfigMap t-yarn-explorer-config has no application.yml key` — текущий ключ называется `config.yaml`, `expected: not equal but was: <0>`).

- [ ] **Step 4: Добавить шаблоны проверки значений**

Допишите в конец `helm/charts/yarn-explorer/templates/_helpers.tpl`:

```yaml
{{/*
Database mode derived from .Values.database.url:
  "embedded" - empty URL, SQLite or embedded H2 (file/mem): one pod only, the data is not shared;
  "external" - any other JDBC URL (PostgreSQL, H2 server mode): shared by every pod.
A URL without the "jdbc:" prefix (the SQLAlchemy form of the former Python services, such as
sqlite:///... or postgresql://...) fails rendering: Spring Boot cannot use it.
*/}}
{{- define "yarn-explorer.databaseMode" -}}
{{- $url := .Values.database.url | default "" | lower -}}
{{- if eq $url "" -}}
embedded
{{- else if not (hasPrefix "jdbc:" $url) -}}
{{- fail (printf "database.url=%q is not a JDBC URL; expected jdbc:postgresql://<host>:<port>/<database>" .Values.database.url) -}}
{{- else -}}
{{- $u := trimPrefix "jdbc:" $url -}}
{{- if or (hasPrefix "sqlite:" $u) (and (hasPrefix "h2:" $u) (not (hasPrefix "h2:tcp:" $u)) (not (hasPrefix "h2:ssl:" $u))) -}}
embedded
{{- else -}}
external
{{- end -}}
{{- end -}}
{{- end }}

{{/*
TCP port of the external database: the ":<port>/" part of database.url, 5432 when absent.
*/}}
{{- define "yarn-explorer.databasePort" -}}
{{- $port := regexFind ":[0-9]+/" (.Values.database.url | default "") | trimAll ":/" -}}
{{- $port | default "5432" -}}
{{- end }}

{{/*
Fails rendering on values the Java service cannot run with:
  - the legacy "config" section (Python service format, ignored by Spring Boot);
  - several pods (replicaCount > 1 or autoscaling) on an embedded database: sessions and token
    revocations live in hadoop.security.session-store, which is shared only through an external
    spring.datasource;
  - several pods with persistence.enabled: one ReadWriteOnce PVC cannot be attached on several nodes.
*/}}
{{- define "yarn-explorer.validateValues" -}}
{{- if hasKey .Values "config" -}}
{{- fail "values: \"config\" is the format of the former Python service and is ignored by the Java service; move Spring Boot keys to \"application\" and the database URL to \"database.url\" (see the chart README)" -}}
{{- end -}}
{{- $multi := or .Values.autoscaling.enabled (gt (.Values.replicaCount | int) 1) -}}
{{- if and $multi (eq (include "yarn-explorer.databaseMode" .) "embedded") -}}
{{- fail (printf "replicaCount=%v (autoscaling.enabled=%v) needs an external database: set database.url to jdbc:postgresql://<host>:<port>/<database>, otherwise every pod keeps its own sessions and token revocations" .Values.replicaCount .Values.autoscaling.enabled) -}}
{{- end -}}
{{- if and $multi .Values.persistence.enabled -}}
{{- fail (printf "replicaCount=%v (autoscaling.enabled=%v) with persistence.enabled=true: every pod would mount the same PersistentVolumeClaim, and a ReadWriteOnce volume cannot be attached on several nodes; set persistence.enabled=false, the external database keeps the state" .Values.replicaCount .Values.autoscaling.enabled) -}}
{{- end -}}
{{- end }}
```

- [ ] **Step 5: Заменить ConfigMap**

`helm/charts/yarn-explorer/templates/configmap-app.yaml` целиком:

```yaml
{{- include "yarn-explorer.validateValues" . -}}
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ include "yarn-explorer.fullname" . }}-config
  labels:
    {{- include "yarn-explorer.labels" . | nindent 4 }}
data:
  # Spring Boot configuration: .Values.application as is. The Deployment mounts it at
  # /app/config/application.yml and passes the path in SPRING_CONFIG_ADDITIONAL_LOCATION, so it
  # overrides the application.yml packaged in the JAR key by key.
  application.yml: |
    {{- toYaml (.Values.application | default dict) | nindent 4 }}
```

- [ ] **Step 6: Заменить Deployment**

`helm/charts/yarn-explorer/templates/deployment.yaml` целиком (`strategy: Recreate` сохранена: при встроенной H2 под и PVC ReadWriteOnce два пода одновременно не поднимутся):

```yaml
{{- include "yarn-explorer.validateValues" . -}}
{{- $external := eq (include "yarn-explorer.databaseMode" .) "external" -}}
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ include "yarn-explorer.fullname" . }}
  labels:
    {{- include "yarn-explorer.labels" . | nindent 4 }}
spec:
  replicas: {{ .Values.replicaCount }}
  selector:
    matchLabels:
      {{- include "yarn-explorer.selectorLabels" . | nindent 6 }}
  strategy:
    type: Recreate
  template:
    metadata:
      annotations:
        checksum/config: {{ include (print $.Template.BasePath "/configmap-app.yaml") . | sha256sum }}
        {{- if .Values.kerberos.enabled }}
        checksum/krb5: {{ include (print $.Template.BasePath "/configmap-krb5.yaml") . | sha256sum }}
        {{- end }}
        {{- with .Values.podAnnotations }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      labels:
        {{- include "yarn-explorer.selectorLabels" . | nindent 8 }}
        {{- with .Values.podLabels }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
    spec:
      {{- with .Values.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      serviceAccountName: {{ include "yarn-explorer.serviceAccountName" . }}
      securityContext:
        {{- toYaml .Values.podSecurityContext | nindent 8 }}
      containers:
        - name: {{ .Chart.Name }}
          securityContext:
            {{- toYaml .Values.securityContext | nindent 12 }}
          image: "{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}"
          imagePullPolicy: {{ .Values.image.pullPolicy }}
          ports:
            - name: http
              containerPort: 8000
              protocol: TCP
          env:
            - name: SPRING_CONFIG_ADDITIONAL_LOCATION
              value: "file:/app/config/application.yml"
            - name: JWT_SECRET_KEY
              valueFrom:
                secretKeyRef:
                  name: {{ include "yarn-explorer.fullname" . }}-secrets
                  key: jwt-secret
            - name: LDAP_MANAGER_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: {{ include "yarn-explorer.fullname" . }}-secrets
                  key: ldap-password
            {{- if .Values.database.url }}
            - name: SPRING_DATASOURCE_URL
              value: {{ .Values.database.url | quote }}
            {{- end }}
            {{- if .Values.database.username }}
            - name: SPRING_DATASOURCE_USERNAME
              value: {{ .Values.database.username | quote }}
            {{- end }}
            {{- if .Values.secrets.databasePassword }}
            - name: SPRING_DATASOURCE_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: {{ include "yarn-explorer.fullname" . }}-secrets
                  key: database-password
            {{- end }}
            {{- if $external }}
            # Sessions and token revocations in the shared database (DefaultSessionStore, L2 JDBC)
            - name: HADOOP_SECURITY_SESSIONSTORE_TYPE
              value: "jdbc"
            {{- end }}
            {{- if .Values.kerberos.enabled }}
            - name: KRB5_CONFIG
              value: "/etc/krb5.conf"
            {{- end }}
            {{- with .Values.extraEnv }}
            {{- toYaml . | nindent 12 }}
            {{- end }}
          {{- with .Values.envFrom }}
          envFrom:
            {{- toYaml . | nindent 12 }}
          {{- end }}
          {{- with .Values.livenessProbe }}
          livenessProbe:
            {{- toYaml . | nindent 12 }}
          {{- end }}
          {{- with .Values.readinessProbe }}
          readinessProbe:
            {{- toYaml . | nindent 12 }}
          {{- end }}
          resources:
            {{- toYaml .Values.resources | nindent 12 }}
          volumeMounts:
            - name: config-volume
              mountPath: /app/config/application.yml
              subPath: application.yml
              readOnly: true
            - name: data-volume
              mountPath: {{ .Values.persistence.mountPath }}
            {{- if .Values.kerberos.enabled }}
            - name: krb5-volume
              mountPath: /etc/krb5.conf
              subPath: krb5.conf
              readOnly: true
            - name: keytab-volume
              mountPath: {{ .Values.kerberos.keytab.mountPath }}
              readOnly: true
            {{- end }}
      volumes:
        - name: config-volume
          configMap:
            name: {{ include "yarn-explorer.fullname" . }}-config
        - name: data-volume
          {{- if .Values.persistence.enabled }}
          persistentVolumeClaim:
            claimName: {{ if .Values.persistence.existingClaim }}{{ .Values.persistence.existingClaim }}{{ else }}{{ include "yarn-explorer.fullname" . }}-data{{ end }}
          {{- else }}
          emptyDir: {}
          {{- end }}
        {{- if .Values.kerberos.enabled }}
        - name: krb5-volume
          configMap:
            name: {{ include "yarn-explorer.fullname" . }}-krb5
        - name: keytab-volume
          secret:
            secretName: {{ if .Values.kerberos.keytab.existingSecret }}{{ .Values.kerberos.keytab.existingSecret }}{{ else }}{{ include "yarn-explorer.fullname" . }}-secrets{{ end }}
            defaultMode: 0400
        {{- end }}
      {{- with .Values.nodeSelector }}
      nodeSelector:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.affinity }}
      affinity:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with .Values.tolerations }}
      tolerations:
        {{- toYaml . | nindent 8 }}
      {{- end }}
```

- [ ] **Step 7: Добавить egress на порт БД**

В `helm/charts/yarn-explorer/templates/networkpolicy.yaml` перед последней строкой `{{- end }}`:

```yaml
    {{- if eq (include "yarn-explorer.databaseMode" .) "external" }}
    # External database from database.url: port from the URL, 5432 when absent
    - to: []
      ports:
        - protocol: TCP
          port: {{ include "yarn-explorer.databasePort" . }}
    {{- end }}
```

- [ ] **Step 8: Переписать `values.yaml`**

Строки 1–4 (комментарий и `replicaCount: 1`) замените на:

```yaml
# Количество реплик. Больше одной реплики (или autoscaling.enabled: true) — только с внешней БД
# в database.url, иначе helm template/install завершается ошибкой: сессии и отзывы JWT-токенов
# (hadoop.security.session-store) реплики делят только через общую БД. Порядок перехода —
# docs/production-database.md.
replicaCount: 1
```

Строки 39–54 (комментарий над `extraEnv`, `extraEnv: []` с закомментированным примером, `envFrom: []` с примером) замените на:

```yaml
# Дополнительные переменные окружения контейнера: ключи по правилам relaxed binding или секреты
# из собственных Secret через secretKeyRef (например, YARN_AWX_TOKEN). SPRING_CONFIG_ADDITIONAL_LOCATION,
# JWT_SECRET_KEY и LDAP_MANAGER_PASSWORD чарт задает сам.
extraEnv: []
envFrom: []
```

Строку 106 `# Автомасштабирование подов (требует PostgreSQL вместо локальной SQLite БД)` замените на:

```yaml
# Автомасштабирование: только с внешней БД в database.url и persistence.enabled: false.
# Манифест HorizontalPodAutoscaler чарт не создает: поле replicas остается из replicaCount.
```

Строку 113 `# Персистентное хранилище для SQLite базы данных заявок Change Requests (/app/data/yarn_explorer.db)` замените на:

```yaml
# Том /app/data для встроенной H2: файл /app/data/yarn_explorer.mv.db (заявки Change Requests).
# При replicaCount > 1 том запрещен (ошибка рендеринга): задайте database.url и persistence.enabled: false.
```

Строки 161–273 (от `# Конфигурация приложения YARN Queue Explorer ...` до пустой строки перед `# Настройка сетевых политик ...`) замените на:

```yaml
# База данных сервиса (spring.datasource). Пустой url — встроенная H2 из application.yml в JAR
# (jdbc:h2:file:./data/yarn_explorer, файл /app/data/yarn_explorer.mv.db на томе persistence),
# только replicaCount: 1. Внешний PostgreSQL:
# url "jdbc:postgresql://<host>:5432/<database>". Чарт передает url в SPRING_DATASOURCE_URL,
# включает hadoop.security.session-store.type=jdbc (переменная HADOOP_SECURITY_SESSIONSTORE_TYPE)
# и добавляет в NetworkPolicy egress на порт из url (5432, если порт не указан).
# URL без префикса jdbc: (sqlite:///..., postgresql://...) — ошибка рендеринга.
database:
  url: ""
  username: ""
  # Пароль — secrets.databasePassword (переменная SPRING_DATASOURCE_PASSWORD)

# Spring Boot-конфигурация сервиса (ключи application.yml). Чарт кладет секцию в ConfigMap
# <fullname>-config как application.yml, монтирует в /app/config/application.yml и передает путь
# в SPRING_CONFIG_ADDITIONAL_LOCATION: заданные здесь ключи перекрывают application.yml из JAR.
# JWT-секрет и пароль LDAP сюда не пишите: они приходят из Secret <fullname>-secrets через
# JWT_SECRET_KEY и LDAP_MANAGER_PASSWORD (плейсхолдеры в application.yml из JAR).
# Прежняя секция config (формат Python-сервиса) — ошибка рендеринга.
application:
  hadoop:
    security:
      auth:
        mode: ldap
      ldap:
        enabled: true
        url: "ldaps://ad.company.local:636"
        manager-dn: "cn=svc_yarn_explorer,ou=services,dc=company,dc=local"
        user-search-base: "ou=users,dc=company,dc=local"
        user-search-filter: "(&(objectClass=user)(sAMAccountName={0}))"
  # Кластеры YARN — список yarn.clusters (ключи YarnProperties, пример в
  # docs/yarn-admin-guide.md, раздел 2, шаг 4). Список целиком заменяет yarn.clusters из JAR.
  # yarn:
  #   clusters:
  #     - id: "prod-yarn"
  #       name: "Production Hadoop Cluster"
  #       resource-manager-urls:
  #         - "http://yarn-rm-1.company.local:8088"
  #         - "http://yarn-rm-2.company.local:8088"
```

- [ ] **Step 9: Проверить чарт helm-ом**

```bash
helm lint helm/charts/yarn-explorer
helm lint helm/charts/yarn-explorer -f helm/charts/yarn-explorer/ci/postgres-ha-values.yaml
helm lint helm/charts/yarn-explorer --set kerberos.enabled=true
helm template t helm/charts/yarn-explorer | grep -E 'name: (CONFIG_PATH|DATABASE_URL|DB_PATH|PYTHONUNBUFFERED|LDAP_BIND_PASSWORD)' | wc -l
```

Expected: три `lint` — `0 chart(s) failed`; последняя команда — `0`.

- [ ] **Step 10: Запустить тест и убедиться, что он проходит**

Команда из шага 3. Expected: `Tests run: 20, Failures: 0, Errors: 0, Skipped: 0`.

- [ ] **Step 11: Обновить README чарта**

`helm/charts/yarn-explorer/README.md`, строка 11 (пункт «Хранение заявок: ...»):

```markdown
- Хранение заявок: встроенная H2 из JAR в файле `/app/data/yarn_explorer.mv.db` на `PersistentVolumeClaim` (одна реплика) или внешний PostgreSQL в `database.url` (несколько реплик, общие сессии и отзывы токенов). Несколько реплик без внешней БД или с `persistence.enabled: true` останавливают `helm template` с ошибкой.
```

В таблицу «### Безопасность и переменные окружения» после строки `envFrom` добавьте:

```markdown
| `application` | `hadoop.security`: `auth.mode: ldap`, LDAP `ldaps://ad.company.local:636` | Spring Boot-конфигурация: ConfigMap `<fullname>-config` (ключ `application.yml`) → `/app/config/application.yml`, путь в `SPRING_CONFIG_ADDITIONAL_LOCATION` задает чарт |
| `database.url` / `database.username` | `""` | `SPRING_DATASOURCE_URL` / `SPRING_DATASOURCE_USERNAME`; пусто — встроенная H2. Внешняя БД включает `HADOOP_SECURITY_SESSIONSTORE_TYPE=jdbc` и egress на порт из URL |
| `secrets.jwtSecret` / `secrets.ldapBindPassword` / `secrets.databasePassword` | см. `values.yaml` | Secret `<fullname>-secrets` → `JWT_SECRET_KEY` / `LDAP_MANAGER_PASSWORD` / `SPRING_DATASOURCE_PASSWORD` |
```

В разделе «## Пример `custom-values.yaml` для production» абзац перед примером (строка 116) замените на:

```markdown
Секция `application` — Spring-конфигурация сервиса с теми же ключами, что `application.yml` (см. [руководство администратора](../../../docs/yarn-admin-guide.md), раздел 2, шаг 4). Чарт монтирует ее в `/app/config/application.yml` и сам задает `SPRING_CONFIG_ADDITIONAL_LOCATION`, `JWT_SECRET_KEY` и `LDAP_MANAGER_PASSWORD`. Секция `config` прежнего формата останавливает рендеринг с ошибкой `values: "config" is the format of the former Python service`.
```

В самом примере: удалите блок `extraEnv:` с переменными `SPRING_CONFIG_ADDITIONAL_LOCATION` и `LDAP_MANAGER_PASSWORD` и комментарий над `secrets:` о передаче `LDAP_MANAGER_PASSWORD`; замените ключ `config:` на `application:`; удалите строки `secret-key: "${JWT_SECRET_KEY}"` и `manager-password: "${LDAP_MANAGER_PASSWORD}"` внутри `application.hadoop.security`. Последний абзац «Плейсхолдеры: ...» замените на:

```markdown
Плейсхолдеры: `<jwt_secret>` — случайная строка не короче 32 символов (например, `openssl rand -hex 32`), `<ldap_password>` — пароль учетной записи из `manager-dn`. Для двух и более реплик добавьте `database.url: "jdbc:postgresql://<host>:5432/yarn_explorer"`, `database.username`, `secrets.databasePassword` и `persistence.enabled: false`.
```

- [ ] **Step 12: Обновить руководство администратора**

`docs/yarn-admin-guide.md`, шаг 2 раздела 4.1:

Абзац на строке 465 («Чарт монтирует секцию `config` как ...») замените на:

```markdown
Чарт передает сервису Spring-конфигурацию из секции `application`: рендерит ее в ConfigMap `<fullname>-config` (ключ `application.yml`), монтирует в `/app/config/application.yml` и задает `SPRING_CONFIG_ADDITIONAL_LOCATION=file:/app/config/application.yml`. Ключи те же, что в `application.yml` на шаге 4 раздела 2. `JWT_SECRET_KEY` и `LDAP_MANAGER_PASSWORD` чарт берет из `secrets.jwtSecret` и `secrets.ldapBindPassword`; в `application` их не пишите.
```

В примере `custom-values.yaml`:
- комментарий над `replicaCount: 1` (строки 468–469) замените на `# Одна реплика на встроенной H2 (/app/data/yarn_explorer.mv.db на PVC). Для двух и более: database.url (jdbc:postgresql://...), secrets.databasePassword и persistence.enabled: false.`;
- в `secrets:` добавьте строку `  ldapBindPassword: "<ldap_password>"`;
- из `extraEnv:` удалите элементы `SPRING_CONFIG_ADDITIONAL_LOCATION` и `LDAP_MANAGER_PASSWORD`, оставьте `YARN_AWX_TOKEN`;
- строку `config:` с комментарием `# Spring-конфигурация сервиса (ключи как в application.yml)` замените на `# Spring-конфигурация сервиса (ключи как в application.yml)` и `application:`;
- удалите строки `        secret-key: "${JWT_SECRET_KEY}"` (вместе с родительской `      jwt:`) и `        manager-password: "${LDAP_MANAGER_PASSWORD}"`.

Абзац «Плейсхолдер `<jwt_secret>` — ...» после примера замените на: ``Плейсхолдеры: `<jwt_secret>` — случайная строка, например вывод `openssl rand -hex 32`; `<ldap_password>` — пароль учетной записи из `manager-dn`.``

На шаге 1 этого раздела (строки 443–447): комментарий `# Пароль LDAP и токен AWX; сервис читает их из LDAP_MANAGER_PASSWORD и YARN_AWX_TOKEN` замените на `# Токен AWX; сервис читает его из YARN_AWX_TOKEN (пароль LDAP чарт берет из secrets.ldapBindPassword)` и удалите строку `  --from-literal=ldap-manager-password="SecretLdapPassword" \`.

- [ ] **Step 13: Commit (только по команде пользователя)**

```bash
git add backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/HelmChartSpringConfigTest.java \
  helm/charts/yarn-explorer docs/yarn-admin-guide.md
git commit -m "fix(helm): set SPRING_CONFIG_ADDITIONAL_LOCATION and database settings in the yarn-explorer chart"
```

---

### Task 6: umbrella-чарт, Makefile, CI и общая документация

**Files:**
- Modify: `helm/hadoop-explorer/charts/{hdfs,sql,yarn,spark}-explorer-0.1.0.tgz` (перепаковка), `helm/hadoop-explorer/Chart.lock` (если изменится)
- Modify: `Makefile:258-263`, `.github/workflows/ci.yml:34-35`
- Modify (полная замена): `docs/production-database.md`
- Modify: `docs/CONFIGURATION.md:209,995-1031,1034`, `docs/ARCHITECTURE.md:451`

**Interfaces:**
- Consumes: четыре чарта из задач 2–5, `ci/postgres-ha-values.yaml` в каждом.
- Produces: `make helm-lint` проверяет каждый чарт со значениями по умолчанию и с `ci/postgres-ha-values.yaml`; в CI `HelmChartSpringConfigTest` не может быть пропущен.

- [ ] **Step 1: Перепаковать подчарты umbrella-чарта**

```bash
helm dependency update helm/hadoop-explorer
tar -tzf helm/hadoop-explorer/charts/sql-explorer-0.1.0.tgz | grep -c '/ci/'
helm lint helm/hadoop-explorer
helm template t helm/hadoop-explorer | grep -c 'name: SPRING_CONFIG_ADDITIONAL_LOCATION'
helm template t helm/hadoop-explorer --set sql-explorer.replicaCount=2 2>&1 | head -1
```

Expected: `Saving 4 charts`; `0` (каталог `ci/` в архив не попал благодаря `.helmignore`); `1 chart(s) linted, 0 chart(s) failed`; `4`; `Error: execution error at (hadoop-explorer/charts/sql-explorer/templates/deployment.yaml:1:4): replicaCount=2 ... needs an external database`. `Chart.lock` при неизменных зависимостях может остаться прежним.

- [ ] **Step 2: Расширить `make helm-lint`**

В `Makefile` цель `helm-lint` замените на:

```makefile
helm-lint:
	helm lint helm/charts/hdfs-explorer
	helm lint helm/charts/hdfs-explorer -f helm/charts/hdfs-explorer/ci/postgres-ha-values.yaml
	helm lint helm/charts/spark-explorer
	helm lint helm/charts/spark-explorer -f helm/charts/spark-explorer/ci/postgres-ha-values.yaml
	helm lint helm/charts/sql-explorer
	helm lint helm/charts/sql-explorer -f helm/charts/sql-explorer/ci/postgres-ha-values.yaml
	helm lint helm/charts/yarn-explorer
	helm lint helm/charts/yarn-explorer -f helm/charts/yarn-explorer/ci/postgres-ha-values.yaml
	helm lint helm/hadoop-explorer
```

Run: `make helm-lint`. Expected: девять строк `1 chart(s) linted, 0 chart(s) failed`, код возврата 0.

- [ ] **Step 3: Добавить Helm в CI**

В `.github/workflows/ci.yml` шаг `Run unit tests` (строки 34–35) замените на:

```yaml
      - name: Set up Helm
        uses: azure/setup-helm@v4
        with:
          version: v3.16.4

      - name: Lint Helm charts
        run: make helm-lint

      - name: Run unit tests
        env:
          # HelmChartSpringConfigTest renders the charts; without helm it would be skipped
          HELM_REQUIRED: "true"
        run: mvn -B test
```

Проверка локально, что переменная работает: `HELM_REQUIRED=true PATH=/usr/bin:/bin mvn -B test -f backend/common-security-starter/pom.xml -Dtest=HelmChartSpringConfigTest` (с `JAVA_HOME` из Global Constraints) — `Failures: 20`, сообщение `helm is not on PATH, but HELM_REQUIRED=true`. Если `mvn` лежит вне `/usr/bin:/bin`, укажите его полным путем.

- [ ] **Step 4: Переписать `docs/production-database.md`**

Файл целиком:

````markdown
# Переход на PostgreSQL для нескольких реплик

Документ описывает перевод сервисов Hadoop Explorer (`yarn-explorer`, `hdfs-explorer`, `sql-explorer`, `spark-explorer`) со встроенной H2 на PostgreSQL. Нужен для `replicaCount` больше 1 и автомасштабирования. Требования: доступ к PostgreSQL с правом создавать базы, Helm 3 или новее, чарты из `helm/charts/` этого репозитория.

Без внешней БД каждый под хранит в памяти процесса сессии и отозванные JWT-токены (`hadoop.security.session-store.type: memory`), а YARN Explorer — заявки в файле H2 на томе пода. Выход пользователя на одной реплике тогда не действует на другой: токен остается рабочим до истечения срока.

## 1. Подготовка базы данных PostgreSQL

Создайте пользователя и по базе на каждый сервис:

```sql
CREATE USER hadoop_explorer WITH PASSWORD '<db_password>';

CREATE DATABASE yarn_explorer OWNER hadoop_explorer;
CREATE DATABASE hdfs_explorer OWNER hadoop_explorer;
CREATE DATABASE sql_explorer OWNER hadoop_explorer;
CREATE DATABASE spark_explorer OWNER hadoop_explorer;
```

`<db_password>` — пароль пользователя БД. Таблицы создают сами сервисы при старте: JPA-таблицы — Hibernate (`spring.jpa.hibernate.ddl-auto: update`), `active_sessions` и `revoked_tokens` — `DefaultSessionStore` (`CREATE TABLE IF NOT EXISTS`).

## 2. Конфигурация через Helm (Kubernetes)

Пример для `sql-explorer`; в остальных чартах параметры те же.

```yaml
replicaCount: 2

database:
  url: "jdbc:postgresql://postgres-cluster.database.svc.cluster.local:5432/sql_explorer"
  username: "hadoop_explorer"

secrets:
  databasePassword: "<db_password>"

# Состояние хранит PostgreSQL; один ReadWriteOnce PVC не подключается к подам на разных узлах
persistence:
  enabled: false

podDisruptionBudget:
  enabled: true
  maxUnavailable: 1
```

Что чарт делает с этими значениями:

| Значение | Результат в Deployment / NetworkPolicy |
|---|---|
| `database.url` | `SPRING_DATASOURCE_URL`; драйвер `org.postgresql.Driver` Spring Boot выбирает по URL, он входит в JAR |
| `database.username` | `SPRING_DATASOURCE_USERNAME` |
| `secrets.databasePassword` | Secret `<fullname>-secrets`, ключ `database-password` → `SPRING_DATASOURCE_PASSWORD` |
| внешняя БД в `database.url` | `HADOOP_SECURITY_SESSIONSTORE_TYPE=jdbc`; egress TCP на порт из URL (5432, если порт не указан) |

`helm template` и `helm upgrade` останавливаются с ошибкой, если `replicaCount` > 1 или `autoscaling.enabled: true`, а `database.url` пуст, указывает на SQLite или встроенную H2 (`jdbc:h2:file:`, `jdbc:h2:mem:`); если при нескольких репликах `persistence.enabled: true`; если URL без префикса `jdbc:`. Манифест HorizontalPodAutoscaler чарты не создают.

## 3. Настройка через переменные окружения (systemd, Docker)

| Переменная | Пример значения | Что задает |
|---|---|---|
| `SPRING_DATASOURCE_URL` | `jdbc:postgresql://pg.company.local:5432/sql_explorer` | `spring.datasource.url` |
| `SPRING_DATASOURCE_USERNAME` | `hadoop_explorer` | `spring.datasource.username` |
| `SPRING_DATASOURCE_PASSWORD` | `<db_password>` | `spring.datasource.password` |
| `HADOOP_SECURITY_SESSIONSTORE_TYPE` | `jdbc` | `hadoop.security.session-store.type`: сессии и отзывы токенов в общей БД |

```bash
docker run -d \
  -e SPRING_DATASOURCE_URL="jdbc:postgresql://postgres:5432/sql_explorer" \
  -e SPRING_DATASOURCE_USERNAME="hadoop_explorer" \
  -e SPRING_DATASOURCE_PASSWORD="<db_password>" \
  -e HADOOP_SECURITY_SESSIONSTORE_TYPE="jdbc" \
  -e JWT_SECRET_KEY="<jwt_secret>" \
  -p 8003:8003 \
  hadoop-explorer/sql:latest
```

`<jwt_secret>` — случайная строка не короче 32 символов, одинаковая на всех репликах.

## 4. Проверка

1. Таблицы созданы: `psql -h <host> -U hadoop_explorer -d sql_explorer -c '\dt'` выводит `active_sessions` и `revoked_tokens`.
2. Отзыв токена виден всем репликам: войдите через одну реплику (`POST /api/v1/auth/login`), выйдите (`POST /api/v1/auth/logout` с тем же токеном в `Authorization: Bearer`) и запросите `GET /api/v1/auth/me` с этим токеном через другую реплику — ответ `401`.
3. В логе пода есть `L2 SessionStore JDBC tables initialized successfully` и нет `Failed to save session to JDBC, falling back to in-memory`. Вторая строка означает, что запись в PostgreSQL не прошла и под хранит сессии у себя.
4. Readiness-проба чарта смотрит на `/actuator/health/readiness`, которая по умолчанию не проверяет PostgreSQL. Чтобы под выходил из Service при недоступной БД, добавьте в `application` ключ `management.endpoint.health.group.readiness.include: readinessState,db`; при сбое PostgreSQL из Service тогда выйдут все поды сразу.
````

- [ ] **Step 5: Обновить `docs/CONFIGURATION.md`**

В разделе 2.5 после абзаца «L2 включается, только если `session-store.type` не равен `memory` ...» (строка 209) добавьте абзац:

```markdown
Helm-чарты задают `HADOOP_SECURITY_SESSIONSTORE_TYPE=jdbc` сами, если `database.url` указывает на внешнюю БД. На встроенной H2 оставляйте `memory`: запрос `INSERT ... ON CONFLICT(token_hash) DO UPDATE` из `DefaultSessionStore` H2 2.2.224 не выполняет, сессия пишется в память процесса с сообщением `Failed to save session to JDBC, falling back to in-memory`.
```

В разделе 9 пример umbrella-values (блок `yaml` после первого абзаца) замените на:

```yaml
global:
  environment: "production"
  ingressDomain: "hadoop.company.local"

yarn-explorer:
  enabled: true
  replicaCount: 2
  database:
    url: "jdbc:postgresql://postgres-ha.database.svc.cluster.local:5432/yarn_explorer"
    username: "hadoop_explorer"
  persistence:
    enabled: false
  podDisruptionBudget:
    enabled: true
    maxUnavailable: 1
  secrets:
    jwtSecret: "<jwt_secret>"
    ldapBindPassword: "<ldap_password>"
    databasePassword: "<db_password>"
  application:
    hadoop:
      security:
        cookie:
          secure: true

hdfs-explorer:
  enabled: true
  secrets:
    jwtSecret: "<jwt_secret>"
    ldapBindPassword: "<ldap_password>"

sql-explorer:
  enabled: true

spark-explorer:
  enabled: true
```

Строку с плейсхолдерами после примера дополните: `` `<db_password>` — пароль пользователя PostgreSQL ([production-database.md](production-database.md), раздел 1).``

Абзац «**Внимание.** Секция `config` в `values.yaml` дочерних чартов ...» (строка 1031) замените на:

```markdown
Каждый дочерний чарт передает сервису Spring-конфигурацию из секции `application`: ConfigMap `<fullname>-config` с ключом `application.yml` монтируется в `/app/config/application.yml`, путь чарт задает в `SPRING_CONFIG_ADDITIONAL_LOCATION` (приоритет 2 в разделе 1). Из `secrets.*` чарт передает `JWT_SECRET_KEY`, `LDAP_MANAGER_PASSWORD` и `SPRING_DATASOURCE_PASSWORD`, из `database.*` — `SPRING_DATASOURCE_URL` и `SPRING_DATASOURCE_USERNAME`; `extraEnv` и `envFrom` есть во всех четырех чартах. Секция `config` прежнего формата Python-сервисов останавливает `helm template` ошибкой `values: "config" is the format of the former Python service`. Несколько реплик требуют `database.url` с внешней БД и `persistence.enabled: false`. Таблицы параметров — в README чартов (`helm/charts/*/README.md`).
```

Пункт 1 раздела 9.1 (строка 1034) замените на:

```markdown
1. База данных. При `replicaCount > 1` задайте в чарте `database.url: jdbc:postgresql://...` и `persistence.enabled: false`, иначе рендеринг остановится с ошибкой. Встроенная H2 — только для одной реплики. Порядок перехода — в [docs/production-database.md](production-database.md).
```

- [ ] **Step 6: Обновить `docs/ARCHITECTURE.md`**

Пункт на строке 451 («Параметр `config.database.url` в `helm/charts/*/values.yaml` на выбор БД не влияет ...») замените на:

```markdown
- В Helm-чартах БД задает `database.url`: чарт передает его в `SPRING_DATASOURCE_URL` и при внешней БД включает `hadoop.security.session-store.type=jdbc`. Пустой `database.url` оставляет БД из `application.yml` в JAR (H2).
```

- [ ] **Step 7: Прогнать все проверки**

```bash
export JAVA_HOME="$(make -s check-jdk21 | sed -n 's/^Java 21: //p')"
make helm-lint
HELM_REQUIRED=true mvn -B test
```

Expected: `make helm-lint` без ошибок; `mvn` — `BUILD SUCCESS`, в отчете `HelmChartSpringConfigTest` — `Tests run: 20, Failures: 0, Errors: 0, Skipped: 0`.

- [ ] **Step 8: Commit (только по команде пользователя)**

```bash
git add helm/hadoop-explorer Makefile .github/workflows/ci.yml \
  docs/production-database.md docs/CONFIGURATION.md docs/ARCHITECTURE.md
git commit -m "ci(helm): lint charts with HA values, require helm for chart tests, repackage umbrella"
```

---

### Task 7: длинные текстовые колонки SQL и Spark Explorer на PostgreSQL

**Files:**
- Modify: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/model/QueryHistory.java:3,26-27,45-46,49-50`
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/model/SparkExecutionHistory.java:3,26-27,39-40,43-44,47-48`
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/model/SparkSessionRecord.java:3,53-54,57-58,61-62,65-66`
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/model/SparkUserWorkspace.java:3,14-15`
- Create: `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/model/PostgresTextColumnsTest.java`, `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/model/H2TextColumnsTest.java`
- Create: `backend/spark/src/test/java/org/apache/hadoop/explorer/spark/model/PostgresTextColumnsTest.java`, `backend/spark/src/test/java/org/apache/hadoop/explorer/spark/model/H2TextColumnsTest.java`
- Modify: `.github/workflows/ci.yml` (сервис PostgreSQL и переменные для `mvn test`)
- Modify: `docs/production-database.md` (раздел 1), `docs/ARCHITECTURE.md` (раздел 8.1)

**Interfaces:**
- Consumes: драйвер PostgreSQL на runtime classpath и пустой `driver-class-name` из задачи 1; шаг CI `Run unit tests` в виде из задачи 6 (с `HELM_REQUIRED`).
- Produces: в 12 полях `@Lob` заменен на `@Column(..., length = Length.LONG32)`; переменные `TEST_POSTGRES_URL`, `TEST_POSTGRES_USER`, `TEST_POSTGRES_PASSWORD` включают тесты на PostgreSQL. Задача 9 проверяет колонки на запущенном JAR.

Выбор типа проверен прототипом на Hibernate 6.5.3.Final (версия из `spring-boot-dependencies` 3.3.4) с H2 2.2.224 и PostgreSQL 16, вставкой 1 МБ и чтением запросом вне транзакции:

| Маппинг `String` | H2 | PostgreSQL | Результат |
|---|---|---|---|
| `@Lob` (сейчас) | `CHARACTER LARGE OBJECT` | `oid` | PostgreSQL: чтение вне транзакции — `HibernateException: Unable to access lob stream`; удаление строки оставляет Large Object в `pg_largeobject` |
| `@JdbcTypeCode(SqlTypes.LONGVARCHAR)` | `CHARACTER VARYING(32600)` | — | H2: вставка 1 МБ падает, `Value too long for column` |
| `@JdbcTypeCode(SqlTypes.LONG32VARCHAR)` | `CHARACTER LARGE OBJECT` | `text` | PostgreSQL: вставка `null` падает, `Unable to bind parameter #1 - null [Неизвестное значение Types.]` |
| `@Column(columnDefinition = "text")` | `CHARACTER VARYING` | `text` | работает, но на H2 тип колонки отличается от прежнего |
| `@Column(length = Length.LONG32)` | `CHARACTER LARGE OBJECT` | `text` | работает, включая `null`; на H2 тип тот же, что давал `@Lob` |

Выбран `@Column(length = Length.LONG32)` (`org.hibernate.Length.LONG32`). Существующие базы H2 (`jdbc:h2:file:...` из руководств, `ddl-auto: update`) уже содержат колонки `CHARACTER LARGE OBJECT`; `update` типы колонок не меняет, а новый маппинг дает тот же тип, поэтому миграция для H2 не нужна — это проверяет `H2TextColumnsTest`. Баз PostgreSQL с колонками `oid` нет: до задачи 1 драйвера PostgreSQL в JAR не было.

Testcontainers в проекте не используется (в `pom.xml` модулей нет зависимости), поэтому тест на PostgreSQL подключается к уже запущенной базе по `TEST_POSTGRES_URL`: локально — контейнер Docker, в CI — service container. Без переменной тест пропускается через `@EnabledIfEnvironmentVariable`.

- [ ] **Step 1: Запустить PostgreSQL для тестов**

```bash
docker run -d --name explorer-test-pg -e POSTGRES_USER=explorer -e POSTGRES_PASSWORD=explorer \
  -e POSTGRES_DB=explorer -p 55433:5432 postgres:16-alpine
until docker exec explorer-test-pg pg_isready -U explorer >/dev/null 2>&1; do sleep 1; done; echo ready
export TEST_POSTGRES_URL=jdbc:postgresql://localhost:55433/explorer TEST_POSTGRES_USER=explorer TEST_POSTGRES_PASSWORD=explorer
```

Expected: `ready`.

- [ ] **Step 2: Написать тесты (4 файла)**

`backend/sql/src/test/java/org/apache/hadoop/explorer/sql/model/PostgresTextColumnsTest.java`:

```java
package org.apache.hadoop.explorer.sql.model;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import org.apache.hadoop.explorer.sql.repository.QueryHistoryRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Long text columns on PostgreSQL. Runs only when TEST_POSTGRES_URL points to a database the test
 * may recreate tables in (ddl-auto=create-drop); CI provides one as a service container.
 */
@SpringBootTest
@EnabledIfEnvironmentVariable(named = "TEST_POSTGRES_URL", matches = "jdbc:postgresql:.+")
@DisplayName("Длинные текстовые колонки SQL Explorer на PostgreSQL")
class PostgresTextColumnsTest {

    @DynamicPropertySource
    static void postgres(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> System.getenv("TEST_POSTGRES_URL"));
        registry.add("spring.datasource.username", () -> System.getenv().getOrDefault("TEST_POSTGRES_USER", "explorer"));
        registry.add("spring.datasource.password", () -> System.getenv().getOrDefault("TEST_POSTGRES_PASSWORD", "explorer"));
        registry.add("spring.jpa.hibernate.ddl-auto", () -> "create-drop");
    }

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private EntityManagerFactory entityManagerFactory;

    @Autowired
    private QueryHistoryRepository repository;

    @Test
    @DisplayName("query_history: текстовые колонки имеют тип text, а не oid (Large Object)")
    void longTextColumnsAreText() {
        for (String column : new String[] {"query_text", "error_message", "columns_json"}) {
            assertEquals("text", columnType("query_history", column), "query_history." + column);
        }
    }

    @Test
    @DisplayName("Текст в 1 МБ читается запросом вне транзакции")
    void longTextIsReadableOutsideTransaction() {
        String text = "select 1 -- " + "x".repeat(1_000_000);
        QueryHistory history = new QueryHistory();
        history.setId(UUID.randomUUID().toString());
        history.setUsername("analyst");
        history.setClusterId("trino-prod");
        history.setClusterName("Trino Production Analytics");
        history.setEngineType("trino");
        history.setQueryText(text);
        repository.save(history);

        // No transaction: with @Lob Hibernate maps the column to oid and fails here with
        // "Unable to access lob stream"
        EntityManager entityManager = entityManagerFactory.createEntityManager();
        try {
            String read = entityManager
                    .createQuery("select q.queryText from QueryHistory q where q.id = :id", String.class)
                    .setParameter("id", history.getId())
                    .getSingleResult();
            assertEquals(text, read);
        } finally {
            entityManager.close();
        }
    }

    private String columnType(String table, String column) {
        return jdbcTemplate.queryForObject(
                "select data_type from information_schema.columns where table_name = ? and column_name = ?",
                String.class, table, column);
    }
}
```

`backend/sql/src/test/java/org/apache/hadoop/explorer/sql/model/H2TextColumnsTest.java`:

```java
package org.apache.hadoop.explorer.sql.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Existing H2 databases (jdbc:h2:file:..., ddl-auto: update) were created with @Lob, i.e. CLOB
 * columns. Hibernate update does not change column types, so the mapping must keep producing CLOB
 * on H2.
 */
@SpringBootTest
@DisplayName("Длинные текстовые колонки SQL Explorer на H2 совместимы с прежней схемой")
class H2TextColumnsTest {

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    @DisplayName("query_history: текстовые колонки остаются CHARACTER LARGE OBJECT")
    void longTextColumnsStayClob() {
        for (String column : new String[] {"QUERY_TEXT", "ERROR_MESSAGE", "COLUMNS_JSON"}) {
            assertEquals("CHARACTER LARGE OBJECT", jdbcTemplate.queryForObject(
                    "select data_type from information_schema.columns where table_name = 'QUERY_HISTORY' and column_name = ?",
                    String.class, column), "QUERY_HISTORY." + column);
        }
    }
}
```

`backend/spark/src/test/java/org/apache/hadoop/explorer/spark/model/PostgresTextColumnsTest.java`:

```java
package org.apache.hadoop.explorer.spark.model;

import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import org.apache.hadoop.explorer.spark.repository.SparkExecutionHistoryRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Long text columns on PostgreSQL. Runs only when TEST_POSTGRES_URL points to a database the test
 * may recreate tables in (ddl-auto=create-drop); CI provides one as a service container.
 */
@SpringBootTest
@EnabledIfEnvironmentVariable(named = "TEST_POSTGRES_URL", matches = "jdbc:postgresql:.+")
@DisplayName("Длинные текстовые колонки Spark Explorer на PostgreSQL")
class PostgresTextColumnsTest {

    private static final String[][] TEXT_COLUMNS = {
            {"spark_execution_history", "code"},
            {"spark_execution_history", "error_message"},
            {"spark_execution_history", "columns_json"},
            {"spark_execution_history", "logs"},
            {"spark_sessions", "packages_json"},
            {"spark_sessions", "jars_json"},
            {"spark_sessions", "py_files_json"},
            {"spark_sessions", "spark_conf_json"},
            {"spark_user_workspaces", "state_json"},
    };

    @DynamicPropertySource
    static void postgres(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", () -> System.getenv("TEST_POSTGRES_URL"));
        registry.add("spring.datasource.username", () -> System.getenv().getOrDefault("TEST_POSTGRES_USER", "explorer"));
        registry.add("spring.datasource.password", () -> System.getenv().getOrDefault("TEST_POSTGRES_PASSWORD", "explorer"));
        registry.add("spring.jpa.hibernate.ddl-auto", () -> "create-drop");
    }

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private EntityManagerFactory entityManagerFactory;

    @Autowired
    private SparkExecutionHistoryRepository repository;

    @Test
    @DisplayName("Текстовые колонки имеют тип text, а не oid (Large Object)")
    void longTextColumnsAreText() {
        for (String[] column : TEXT_COLUMNS) {
            assertEquals("text", jdbcTemplate.queryForObject(
                    "select data_type from information_schema.columns where table_name = ? and column_name = ?",
                    String.class, column[0], column[1]), column[0] + "." + column[1]);
        }
    }

    @Test
    @DisplayName("Код в 1 МБ читается запросом вне транзакции, пустые текстовые поля сохраняются")
    void longTextIsReadableOutsideTransaction() {
        String code = "print(1)\n# " + "x".repeat(1_000_000);
        SparkExecutionHistory history = new SparkExecutionHistory();
        history.setId(UUID.randomUUID().toString());
        history.setSessionId("session-1");
        history.setUsername("analyst");
        history.setClusterId("prod-analytics");
        history.setCode(code);
        // errorMessage, columnsJson and logs stay null: null binding of the text type is covered too
        repository.save(history);

        EntityManager entityManager = entityManagerFactory.createEntityManager();
        try {
            String read = entityManager
                    .createQuery("select h.code from SparkExecutionHistory h where h.id = :id", String.class)
                    .setParameter("id", history.getId())
                    .getSingleResult();
            assertEquals(code, read);
        } finally {
            entityManager.close();
        }
    }
}
```

`backend/spark/src/test/java/org/apache/hadoop/explorer/spark/model/H2TextColumnsTest.java`:

```java
package org.apache.hadoop.explorer.spark.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Existing H2 databases (jdbc:h2:file:..., ddl-auto: update) were created with @Lob, i.e. CLOB
 * columns. Hibernate update does not change column types, so the mapping must keep producing CLOB
 * on H2.
 */
@SpringBootTest
@DisplayName("Длинные текстовые колонки Spark Explorer на H2 совместимы с прежней схемой")
class H2TextColumnsTest {

    private static final String[][] TEXT_COLUMNS = {
            {"SPARK_EXECUTION_HISTORY", "CODE"},
            {"SPARK_EXECUTION_HISTORY", "ERROR_MESSAGE"},
            {"SPARK_EXECUTION_HISTORY", "COLUMNS_JSON"},
            {"SPARK_EXECUTION_HISTORY", "LOGS"},
            {"SPARK_SESSIONS", "PACKAGES_JSON"},
            {"SPARK_SESSIONS", "JARS_JSON"},
            {"SPARK_SESSIONS", "PY_FILES_JSON"},
            {"SPARK_SESSIONS", "SPARK_CONF_JSON"},
            {"SPARK_USER_WORKSPACES", "STATE_JSON"},
    };

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    @DisplayName("Текстовые колонки остаются CHARACTER LARGE OBJECT")
    void longTextColumnsStayClob() {
        for (String[] column : TEXT_COLUMNS) {
            assertEquals("CHARACTER LARGE OBJECT", jdbcTemplate.queryForObject(
                    "select data_type from information_schema.columns where table_name = ? and column_name = ?",
                    String.class, column[0], column[1]), column[0] + "." + column[1]);
        }
    }
}
```

`H2TextColumnsTest` проходит и до, и после изменения: он фиксирует совместимость с существующими базами H2. Красный тест — `PostgresTextColumnsTest`.

- [ ] **Step 3: Запустить тесты и убедиться, что PostgreSQL-тесты падают**

```bash
export JAVA_HOME="$(make -s check-jdk21 | sed -n 's/^Java 21: //p')"
mvn -B --fail-at-end test -pl backend/sql,backend/spark -am \
  -Dtest='PostgresTextColumnsTest,H2TextColumnsTest' -Dsurefire.failIfNoSpecifiedTests=false
```

Expected: `BUILD FAILURE`; в каждом модуле `H2TextColumnsTest` — `Tests run: 1, Failures: 0`, `PostgresTextColumnsTest` — `Tests run: 2, Failures: 1, Errors: 1`: `query_history.query_text ==> expected: <text> but was: <oid>` (в spark — `spark_execution_history.code`) и `HibernateException: Unable to access lob stream`. Если `PostgresTextColumnsTest` не запустился (`Tests run: 0` или skipped), переменные из шага 1 не экспортированы в этот shell.

- [ ] **Step 4: Заменить `@Lob` в SQL Explorer**

`backend/sql/src/main/java/org/apache/hadoop/explorer/sql/model/QueryHistory.java`: после `import jakarta.persistence.*;` добавьте `import org.hibernate.Length;`, затем замените три пары строк:

```java
    @Lob
    @Column(name = "query_text", nullable = false)
```
→
```java
    // Length.LONG32: text on PostgreSQL, CLOB on H2 (the type @Lob created there). @Lob maps to oid
    // on PostgreSQL, which needs a transaction to read and leaves orphaned large objects behind.
    @Column(name = "query_text", length = Length.LONG32, nullable = false)
```

```java
    @Lob
    @Column(name = "error_message")
```
→
```java
    @Column(name = "error_message", length = Length.LONG32)
```

```java
    @Lob
    @Column(name = "columns_json")
```
→
```java
    @Column(name = "columns_json", length = Length.LONG32)
```

- [ ] **Step 5: Заменить `@Lob` в Spark Explorer**

В каждом из трех файлов после `import jakarta.persistence.*;` добавьте `import org.hibernate.Length;`.

`SparkExecutionHistory.java`:

```java
    @Lob
    @Column(name = "code", nullable = false)
```
→
```java
    // Length.LONG32: text on PostgreSQL, CLOB on H2 (the type @Lob created there). @Lob maps to oid
    // on PostgreSQL, which needs a transaction to read and leaves orphaned large objects behind.
    @Column(name = "code", length = Length.LONG32, nullable = false)
```

и по тому же правилу без комментария: `@Lob` + `@Column(name = "error_message")` → `@Column(name = "error_message", length = Length.LONG32)`; `@Lob` + `@Column(name = "columns_json")` → `@Column(name = "columns_json", length = Length.LONG32)`; `@Lob` + `@Column(name = "logs")` → `@Column(name = "logs", length = Length.LONG32)`.

`SparkSessionRecord.java`: `@Lob` + `@Column(name = "packages_json")` → `@Column(name = "packages_json", length = Length.LONG32)`; то же для `jars_json`, `py_files_json`, `spark_conf_json`.

`SparkUserWorkspace.java`: `@Lob` + `@Column(name = "state_json", nullable = false)` → `@Column(name = "state_json", length = Length.LONG32, nullable = false)`.

Проверка: `grep -rn "@Lob" backend/sql/src/main backend/spark/src/main` ничего не выводит.

- [ ] **Step 6: Запустить тесты и убедиться, что они проходят**

Команда из шага 3. Expected: `BUILD SUCCESS`; в каждом модуле `PostgresTextColumnsTest` — `Tests run: 2, Failures: 0, Errors: 0`, `H2TextColumnsTest` — `Tests run: 1, Failures: 0`. Затем полные наборы тестов модулей:

```bash
mvn -B test -pl backend/sql,backend/spark -am
```

Expected: `BUILD SUCCESS` (`SqlIntegrationTest`, `SparkIntegrationTest` проходят на H2).

- [ ] **Step 7: Запускать PostgreSQL-тесты в CI**

В `.github/workflows/ci.yml` в задание `build` после строки `runs-on: ubuntu-latest` добавьте:

```yaml
    # PostgreSQL for PostgresTextColumnsTest (backend/sql, backend/spark); the tests are skipped
    # without TEST_POSTGRES_URL
    services:
      postgres:
        image: postgres:16-alpine
        env:
          POSTGRES_USER: explorer
          POSTGRES_PASSWORD: explorer
          POSTGRES_DB: explorer
        ports:
          - 5432:5432
        options: >-
          --health-cmd "pg_isready -U explorer"
          --health-interval 5s
          --health-timeout 5s
          --health-retries 10
```

Шаг `Run unit tests` (в виде из задачи 6) замените на:

```yaml
      - name: Run unit tests
        env:
          # HelmChartSpringConfigTest renders the charts; without helm it would be skipped
          HELM_REQUIRED: "true"
          TEST_POSTGRES_URL: jdbc:postgresql://localhost:5432/explorer
          TEST_POSTGRES_USER: explorer
          TEST_POSTGRES_PASSWORD: explorer
        run: mvn -B test
```

Модули sql и spark используют одну базу с `ddl-auto=create-drop`, но разные таблицы; реактор запускает их последовательно.

- [ ] **Step 8: Обновить документацию**

`docs/production-database.md`, раздел 1: после предложения «Таблицы создают сами сервисы при старте: ...» добавьте:

```markdown
Длинные тексты (текст запросов, код, логи, JSON-поля SQL и Spark Explorer) хранятся в колонках `text`. Large Object (`oid`) сервисы не используют, поэтому `vacuumlo` и права на `pg_largeobject` не нужны.
```

`docs/ARCHITECTURE.md`, раздел 8.1: после пункта о `ddl-auto: update` добавьте:

```markdown
- Длинные строковые поля сущностей SQL и Spark Explorer объявлены как `@Column(length = Length.LONG32)`, а не `@Lob`: Hibernate 6.5 создает для них `text` в PostgreSQL и `CHARACTER LARGE OBJECT` в H2 (тот же тип, что давал `@Lob`, поэтому существующие файлы H2 подходят без миграции). `@Lob` в PostgreSQL дает `oid`: чтение вне транзакции падает с `Unable to access lob stream`.
```

- [ ] **Step 9: Остановить контейнер**

```bash
docker rm -f explorer-test-pg
```

- [ ] **Step 10: Commit (только по команде пользователя)**

```bash
git add backend/sql/src/main/java/org/apache/hadoop/explorer/sql/model/QueryHistory.java \
  backend/spark/src/main/java/org/apache/hadoop/explorer/spark/model/SparkExecutionHistory.java \
  backend/spark/src/main/java/org/apache/hadoop/explorer/spark/model/SparkSessionRecord.java \
  backend/spark/src/main/java/org/apache/hadoop/explorer/spark/model/SparkUserWorkspace.java \
  backend/sql/src/test/java/org/apache/hadoop/explorer/sql/model \
  backend/spark/src/test/java/org/apache/hadoop/explorer/spark/model \
  .github/workflows/ci.yml docs/production-database.md docs/ARCHITECTURE.md
git commit -m "fix(db): store long texts as text instead of large objects on PostgreSQL"
```

---

### Task 8: обязательный JWT-секрет в чартах и отказ от опубликованных секретов в сервисе

**Files:**
- Modify: `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/config/SecurityConfigurationValidator.java:24,59-61`
- Modify: `backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/SecurityConfigurationValidatorTest.java`
- Modify (полная замена): `backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/HelmChartSpringConfigTest.java`
- Modify: `helm/charts/{sql,spark,hdfs,yarn}-explorer/templates/_helpers.tpl`, `templates/deployment.yaml`, `values.yaml` (секция `secrets`)
- Modify (полная замена): `helm/charts/{sql,spark,hdfs,yarn}-explorer/templates/secret.yaml`
- Modify: `helm/hadoop-explorer/charts/*.tgz`, `Makefile` (цель `helm-lint`)
- Modify: `helm/charts/*/README.md`, `README.md:358-373`, `docs/CONFIGURATION.md` (раздел 1, IMPORTANT-блок; раздел 9)

**Interfaces:**
- Consumes: `"<chart>.validateValues"` из задач 2–5 (последний блок — проверка `persistence.enabled`), `HelmChartSpringConfigTest` с `@ValueSource(strings = {"yarn", "hdfs", "sql", "spark"})` из задачи 5, `make helm-lint` из задачи 6.
- Produces: `SecurityConfigurationValidator.PUBLISHED_SECRET_KEYS` (`public static final Set<String>`); шаблон `"<chart>.secretName"`; параметр `secrets.existingSecret` во всех чартах; у `secrets.jwtSecret` нет значения по умолчанию.

Сейчас значения по умолчанию `secrets.jwtSecret` (`replace-with-a-very-long-random-string-in-production`, `yarn-explorer-super-secret-key-change-in-production-random-hash`) длиннее 32 символов и проходят `SecurityConfigurationValidator`: установка без `--set secrets.jwtSecret` поднимает сервис с публичным ключом подписи, и любой читатель репозитория подделает токен. Защита в два слоя: чарт не рендерится без собственного секрета, а сервис вне debug отказывается стартовать с любым секретом, опубликованным в репозитории. «Dev» в терминах валидатора — `hadoop.security.debug: true`: так включены профили `mock` и демо-стенды `demo/*/application-demo.yml` (в sql и spark — с `auth.mode: hybrid`), поэтому они продолжают работать со своими секретами.

- [ ] **Step 1: Написать падающие тесты валидатора**

В `SecurityConfigurationValidatorTest.java` к импортам добавьте:

```java
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
```

и перед тестом `ldapAndUnknownModes` (`@DisplayName("Режим ldap требует ...")`) вставьте:

```java
    @Test
    @DisplayName("Опубликованные в репозитории JWT-секреты отклоняются вне debug")
    void publishedSecretsAreRejectedOutsideDebug() {
        // chart default before secrets.jwtSecret became required, and the sql mock-profile secret
        for (String published : List.of("replace-with-a-very-long-random-string-in-production",
                "sql-explorer-super-secret-jwt-token-key-32-chars-min!")) {
            IllegalStateException error = assertThrows(IllegalStateException.class, () -> SecurityConfigurationValidator.validate(bind(Map.of(
                    "hadoop.security.auth.mode", "kerberos",
                    "hadoop.security.jwt.secret-key", published))));
            assertTrue(error.getMessage().contains("published"), error.getMessage());
        }
    }

    @Test
    @DisplayName("Демо-стенды (debug=true) запускаются со своими опубликованными секретами")
    void publishedSecretsAreAllowedInDebug() {
        // demo/sql/application-demo.yml: hybrid mode with debug: true
        assertDoesNotThrow(() -> SecurityConfigurationValidator.validate(bind(Map.of(
                "hadoop.security.auth.mode", "hybrid",
                "hadoop.security.debug", "true",
                "hadoop.security.jwt.secret-key", "demo-jwt-secret-key-change-in-production-only-min-32-chars!"))));
    }

    @Test
    @DisplayName("Каждый JWT-секрет из mock-профилей, демо-стендов и тестовых ресурсов есть в списке опубликованных")
    void everySecretCommittedToTheRepositoryIsListed() throws IOException {
        // Surefire runs with backend/common-security-starter as working directory
        Path root = Path.of("../..").toAbsolutePath().normalize();
        Pattern secretKey = Pattern.compile("secret-key:\\s*\"([^\"$]+)\"");
        List<String> files = List.of(
                "backend/yarn/src/main/resources/application-mock.yml",
                "backend/hdfs/src/main/resources/application-mock.yml",
                "backend/sql/src/main/resources/application-mock.yml",
                "backend/spark/src/main/resources/application-mock.yml",
                "backend/replicator/orchestrator/src/main/resources/application-mock.yml",
                "backend/yarn/src/test/resources/application.yml",
                "demo/yarn/application-demo.yml",
                "demo/hdfs/application-demo.yml",
                "demo/sql/application-demo.yml",
                "demo/spark/application-demo.yml");
        for (String file : files) {
            Matcher matcher = secretKey.matcher(Files.readString(root.resolve(file)));
            assertTrue(matcher.find(), "no secret-key literal in " + file);
            assertTrue(SecurityConfigurationValidator.PUBLISHED_SECRET_KEYS.contains(matcher.group(1)),
                    file + ": add \"" + matcher.group(1) + "\" to SecurityConfigurationValidator.PUBLISHED_SECRET_KEYS");
        }
    }

```

- [ ] **Step 2: Заменить тест рендеринга чартов**

`HelmChartSpringConfigTest.java` целиком (добавлены `CI_JWT_SECRET`, три теста секретов и методы `Rendered.secretRefName`, `Rendered.secretKeys`; тест значений по умолчанию теперь передает `--set secrets.jwtSecret`):

```java
package org.apache.hadoop.explorer.common;

import org.apache.hadoop.explorer.common.config.CommonSecurityProperties;
import org.apache.hadoop.explorer.common.config.SecurityConfigurationValidator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.FileSystemResource;
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Renders each service chart with helm and binds the result the way Spring Boot does at startup:
 * container env (secretKeyRef values taken from the rendered Secret) over the ConfigMap
 * application.yml over the application.yml packaged in the service JAR.
 *
 * <p>Needs the helm binary. Without it the tests are skipped, unless HELM_REQUIRED=true (set in CI),
 * which turns a missing helm into a failure.
 */
@DisplayName("Helm-чарты передают сервисам Spring-конфигурацию")
class HelmChartSpringConfigTest {

    // Surefire runs with the module directory (backend/common-security-starter) as working directory
    private static final Path REPO_ROOT = Path.of("../..").toAbsolutePath().normalize();
    private static final String CI_VALUES = "ci/postgres-ha-values.yaml";
    private static final String CONFIG_MOUNT_PATH = "/app/config/application.yml";
    // Same value as in ci/postgres-ha-values.yaml; secrets.jwtSecret has no default
    private static final String CI_JWT_SECRET = "ci-jwt-secret-that-is-at-least-32-characters-long";

    @ParameterizedTest(name = "{0}-explorer")
    @ValueSource(strings = {"yarn", "hdfs", "sql", "spark"})
    @DisplayName("ci/postgres-ha-values.yaml: Spring получает PostgreSQL, общий session-store и секреты")
    void haValuesBindAsSpringConfiguration(String service) throws Exception {
        Rendered rendered = render(service, "-f", chartDir(service).resolve(CI_VALUES).toString());

        assertEquals(2, rendered.replicas());
        assertEquals("file:" + CONFIG_MOUNT_PATH, rendered.env().get("SPRING_CONFIG_ADDITIONAL_LOCATION"));
        assertEquals("application.yml", rendered.configMapKeyMountedAt(CONFIG_MOUNT_PATH));
        assertTrue(rendered.egressPorts().contains(5432),
                "NetworkPolicy has no egress rule for the database port: " + rendered.egressPorts());

        Binder binder = springBinder(rendered, service);
        CommonSecurityProperties security = binder.bind("hadoop.security", CommonSecurityProperties.class).get();
        assertEquals("ldap", security.getAuth().getMode());
        assertEquals(CI_JWT_SECRET, security.getJwt().getSecretKey());
        assertEquals("ci-ldap-password", security.getLdap().getManagerPassword());
        assertEquals("jdbc", security.getSessionStore().getType());
        assertDoesNotThrow(() -> SecurityConfigurationValidator.validate(security));

        DataSourceProperties datasource = binder.bind("spring.datasource", DataSourceProperties.class).get();
        assertEquals("jdbc:postgresql://postgres.ci.svc:5432/explorer", datasource.getUrl());
        assertEquals("explorer", datasource.getUsername());
        assertEquals("ci-db-password", datasource.getPassword());
        assertEquals("org.postgresql.Driver", datasource.determineDriverClassName());
    }

    @ParameterizedTest(name = "{0}-explorer")
    @ValueSource(strings = {"yarn", "hdfs", "sql", "spark"})
    @DisplayName("Значения по умолчанию: одна реплика, встроенная БД, session-store в памяти")
    void defaultValuesKeepEmbeddedDatabase(String service) throws Exception {
        Rendered rendered = render(service, "--set", "secrets.jwtSecret=" + CI_JWT_SECRET);

        assertEquals(1, rendered.replicas());
        assertFalse(rendered.env().containsKey("SPRING_DATASOURCE_URL"));
        assertFalse(rendered.env().containsKey("HADOOP_SECURITY_SESSIONSTORE_TYPE"));

        CommonSecurityProperties security = springBinder(rendered, service)
                .bind("hadoop.security", CommonSecurityProperties.class).get();
        assertEquals("ldap", security.getAuth().getMode());
        assertEquals("memory", security.getSessionStore().getType());
    }

    @ParameterizedTest(name = "{0}-explorer")
    @ValueSource(strings = {"yarn", "hdfs", "sql", "spark"})
    @DisplayName("replicaCount > 1 без внешней БД не рендерится")
    void severalReplicasRequireExternalDatabase(String service) throws Exception {
        HelmResult result = helmTemplate(service, "--set", "replicaCount=2");

        assertNotEquals(0, result.exitCode());
        assertTrue(result.stderr().contains("needs an external database"), result.stderr());
    }

    @ParameterizedTest(name = "{0}-explorer")
    @ValueSource(strings = {"yarn", "hdfs", "sql", "spark"})
    @DisplayName("Секция config в формате Python-сервиса отклоняется")
    void legacyConfigSectionIsRejected(String service) throws Exception {
        HelmResult result = helmTemplate(service, "--set", "config.database.url=sqlite:///app/data/x.db");

        assertNotEquals(0, result.exitCode());
        assertTrue(result.stderr().contains("former Python service"), result.stderr());
    }

    @ParameterizedTest(name = "{0}-explorer")
    @ValueSource(strings = {"yarn", "hdfs", "sql", "spark"})
    @DisplayName("Несколько реплик с общим PVC не рендерятся")
    void severalReplicasRejectSharedVolume(String service) throws Exception {
        HelmResult result = helmTemplate(service,
                "-f", chartDir(service).resolve(CI_VALUES).toString(),
                "--set", "persistence.enabled=true");

        assertNotEquals(0, result.exitCode());
        assertTrue(result.stderr().contains("persistence.enabled=true"), result.stderr());
    }

    @ParameterizedTest(name = "{0}-explorer")
    @ValueSource(strings = {"yarn", "hdfs", "sql", "spark"})
    @DisplayName("Без secrets.jwtSecret и existingSecret чарт не рендерится")
    void jwtSecretIsRequired(String service) throws Exception {
        HelmResult result = helmTemplate(service);

        assertNotEquals(0, result.exitCode());
        assertTrue(result.stderr().contains("secrets.jwtSecret is required"), result.stderr());
    }

    @ParameterizedTest(name = "{0}-explorer")
    @ValueSource(strings = {"yarn", "hdfs", "sql", "spark"})
    @DisplayName("Значения jwtSecret по умолчанию из прежних версий чарта отклоняются")
    void publicDefaultJwtSecretIsRejected(String service) throws Exception {
        HelmResult result = helmTemplate(service,
                "--set", "secrets.jwtSecret=replace-with-a-very-long-random-string-in-production");

        assertNotEquals(0, result.exitCode());
        assertTrue(result.stderr().contains("public default"), result.stderr());
    }

    @ParameterizedTest(name = "{0}-explorer")
    @ValueSource(strings = {"yarn", "hdfs", "sql", "spark"})
    @DisplayName("secrets.existingSecret: секреты читаются из указанного Secret, чарт их не хранит")
    void existingSecretReplacesChartSecret(String service) throws Exception {
        Rendered rendered = render(service,
                "-f", chartDir(service).resolve(CI_VALUES).toString(),
                "--set", "secrets.existingSecret=explorer-credentials",
                "--set", "secrets.jwtSecret=",
                "--set", "secrets.databasePassword=");

        for (String variable : List.of("JWT_SECRET_KEY", "LDAP_MANAGER_PASSWORD", "SPRING_DATASOURCE_PASSWORD")) {
            assertEquals("explorer-credentials", rendered.secretRefName(variable), variable);
        }
        assertTrue(rendered.secretKeys().stream().noneMatch(key -> key.equals("jwt-secret")),
                "chart Secret still holds jwt-secret: " + rendered.secretKeys());
    }

    // --- helm --------------------------------------------------------------------------------

    private record HelmResult(int exitCode, String stdout, String stderr) {
    }

    private static Path chartDir(String service) {
        return REPO_ROOT.resolve("helm/charts/" + service + "-explorer");
    }

    private static Rendered render(String service, String... extraArgs) throws IOException, InterruptedException {
        HelmResult result = helmTemplate(service, extraArgs);
        assertEquals(0, result.exitCode(), "helm template failed: " + result.stderr());
        return Rendered.parse(result.stdout());
    }

    private static HelmResult helmTemplate(String service, String... extraArgs) throws IOException, InterruptedException {
        requireHelm();
        List<String> command = new ArrayList<>(List.of("helm", "template", "t", chartDir(service).toString()));
        command.addAll(List.of(extraArgs));
        Path stderr = Files.createTempFile("helm-template", ".err");
        try {
            Process process = new ProcessBuilder(command).redirectError(stderr.toFile()).start();
            String stdout = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            int exitCode = process.waitFor();
            return new HelmResult(exitCode, stdout, Files.readString(stderr));
        } finally {
            Files.deleteIfExists(stderr);
        }
    }

    private static void requireHelm() throws InterruptedException {
        boolean available;
        try {
            available = new ProcessBuilder("helm", "version", "--short")
                    .redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                    .start()
                    .waitFor() == 0;
        } catch (IOException e) {
            available = false;
        }
        if (!available && "true".equalsIgnoreCase(System.getenv("HELM_REQUIRED"))) {
            fail("helm is not on PATH, but HELM_REQUIRED=true");
        }
        assumeTrue(available, "helm is not on PATH; set HELM_REQUIRED=true to fail instead of skipping");
    }

    // --- Spring ------------------------------------------------------------------------------

    /**
     * Same precedence as the running service: OS environment, then the file from
     * SPRING_CONFIG_ADDITIONAL_LOCATION, then classpath:application.yml from the JAR. The service's
     * src/main copy is read from disk because test resources may shadow it (backend/yarn does).
     */
    private static Binder springBinder(Rendered rendered, String service) throws IOException {
        StandardEnvironment environment = new StandardEnvironment();
        MutablePropertySources sources = environment.getPropertySources();
        sources.replace(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                new SystemEnvironmentPropertySource(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME,
                        new HashMap<>(rendered.env())));
        YamlPropertySourceLoader loader = new YamlPropertySourceLoader();
        loader.load("chart application.yml",
                        new ByteArrayResource(rendered.applicationYml().getBytes(StandardCharsets.UTF_8)))
                .forEach(sources::addLast);
        loader.load("packaged application.yml",
                        new FileSystemResource(REPO_ROOT.resolve("backend/" + service + "/src/main/resources/application.yml")))
                .forEach(sources::addLast);
        return Binder.get(environment);
    }

    // --- rendered manifests ------------------------------------------------------------------

    private record Rendered(Map<String, List<Map<String, Object>>> byKind) {

        @SuppressWarnings("unchecked")
        static Rendered parse(String manifests) {
            Map<String, List<Map<String, Object>>> byKind = new HashMap<>();
            for (Object document : new Yaml().loadAll(manifests)) {
                if (document instanceof Map<?, ?> map && map.get("kind") != null) {
                    byKind.computeIfAbsent(String.valueOf(map.get("kind")), kind -> new ArrayList<>())
                            .add((Map<String, Object>) map);
                }
            }
            return new Rendered(byKind);
        }

        int replicas() {
            return (Integer) at(first("Deployment"), "spec", "replicas");
        }

        String applicationYml() {
            String yml = (String) at(configMap(), "data", "application.yml");
            assertNotNull(yml, "ConfigMap " + at(configMap(), "metadata", "name") + " has no application.yml key");
            return yml;
        }

        /** Container env with secretKeyRef values decoded from the rendered Secret. */
        Map<String, Object> env() {
            Map<String, Object> secretData = asMap(at(first("Secret"), "data"));
            Map<String, Object> env = new LinkedHashMap<>();
            for (Map<String, Object> variable : listOfMaps(container().get("env"))) {
                Object value = variable.get("value");
                if (value == null) {
                    String key = (String) at(variable, "valueFrom", "secretKeyRef", "key");
                    value = new String(Base64.getDecoder().decode((String) secretData.get(key)), StandardCharsets.UTF_8);
                }
                env.put((String) variable.get("name"), value);
            }
            return env;
        }

        /** Name of the Secret a container variable takes its value from (valueFrom.secretKeyRef). */
        String secretRefName(String variable) {
            for (Map<String, Object> entry : listOfMaps(container().get("env"))) {
                if (variable.equals(entry.get("name"))) {
                    return (String) at(entry, "valueFrom", "secretKeyRef", "name");
                }
            }
            throw new AssertionError("no env variable " + variable);
        }

        /** Keys of the chart's own Secret; empty when the chart renders no Secret. */
        List<String> secretKeys() {
            List<Map<String, Object>> secrets = byKind.getOrDefault("Secret", List.of());
            return secrets.isEmpty() ? List.of() : new ArrayList<>(asMap(at(secrets.get(0), "data")).keySet());
        }

        /** Key of the chart ConfigMap mounted (as subPath) at the given path, or null. */
        String configMapKeyMountedAt(String mountPath) {
            String configMapName = (String) at(configMap(), "metadata", "name");
            for (Map<String, Object> mount : listOfMaps(container().get("volumeMounts"))) {
                if (!mountPath.equals(mount.get("mountPath"))) {
                    continue;
                }
                for (Map<String, Object> volume : listOfMaps(podSpec().get("volumes"))) {
                    if (volume.get("name").equals(mount.get("name"))
                            && configMapName.equals(at(volume, "configMap", "name"))) {
                        return (String) mount.get("subPath");
                    }
                }
            }
            return null;
        }

        List<Integer> egressPorts() {
            List<Integer> ports = new ArrayList<>();
            for (Map<String, Object> rule : listOfMaps(at(first("NetworkPolicy"), "spec", "egress"))) {
                for (Map<String, Object> port : listOfMaps(rule.get("ports"))) {
                    ports.add(Integer.valueOf(String.valueOf(port.get("port"))));
                }
            }
            return ports;
        }

        private Map<String, Object> first(String kind) {
            List<Map<String, Object>> documents = byKind.getOrDefault(kind, List.of());
            assertFalse(documents.isEmpty(), "no " + kind + " in rendered manifests");
            return documents.get(0);
        }

        /** The application ConfigMap "<fullname>-config" (yarn-explorer also renders "<fullname>-krb5"). */
        private Map<String, Object> configMap() {
            return byKind.getOrDefault("ConfigMap", List.of()).stream()
                    .filter(map -> String.valueOf(at(map, "metadata", "name")).endsWith("-config"))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("no ConfigMap <fullname>-config in rendered manifests"));
        }

        private Map<String, Object> podSpec() {
            return asMap(at(first("Deployment"), "spec", "template", "spec"));
        }

        private Map<String, Object> container() {
            return listOfMaps(podSpec().get("containers")).get(0);
        }

        private static Object at(Map<String, Object> root, String... path) {
            Object node = root;
            for (String key : path) {
                assertTrue(node instanceof Map<?, ?>, "no '" + key + "' in rendered manifest");
                node = ((Map<?, ?>) node).get(key);
            }
            return node;
        }

        @SuppressWarnings("unchecked")
        private static Map<String, Object> asMap(Object node) {
            return node == null ? Map.of() : (Map<String, Object>) node;
        }

        @SuppressWarnings("unchecked")
        private static List<Map<String, Object>> listOfMaps(Object node) {
            return node == null ? List.of() : (List<Map<String, Object>>) node;
        }
    }
}
```

- [ ] **Step 3: Запустить тесты и убедиться, что они падают**

```bash
export JAVA_HOME="$(make -s check-jdk21 | sed -n 's/^Java 21: //p')"
mvn -B test -f backend/common-security-starter/pom.xml -Dtest='SecurityConfigurationValidatorTest,HelmChartSpringConfigTest'
```

Expected: `BUILD FAILURE`. Компиляция падает на `SecurityConfigurationValidator.PUBLISHED_SECRET_KEYS` (`cannot find symbol`) — это первая красная стадия. Чтобы увидеть красные тесты чартов отдельно, временно закомментируйте `everySecretCommittedToTheRepositoryIsListed` и `publishedSecretsAreRejectedOutsideDebug`: `HelmChartSpringConfigTest` дает `Tests run: 32, Failures: 12` (`jwtSecretIsRequired`, `publicDefaultJwtSecretIsRejected` — `expected: not equal but was: <0>`; `existingSecretReplacesChartSecret` — `JWT_SECRET_KEY ==> expected: <explorer-credentials> but was: <t-sql-explorer-secrets>`). Верните закомментированное перед шагом 4.

- [ ] **Step 4: Отклонять опубликованные секреты в сервисе**

В `SecurityConfigurationValidator.java` перед строкой `    private final CommonSecurityProperties properties;` вставьте:

```java
    /**
     * JWT secrets published in this repository: mock profiles, demo stands, test resources, defaults of
     * earlier chart versions and documentation examples. Anyone who has read the repository can forge
     * session tokens signed with them, so outside debug mode they are refused like the built-in default.
     */
    public static final Set<String> PUBLISHED_SECRET_KEYS = Set.of(
            // helm/charts/*/values.yaml before secrets.jwtSecret became required
            "replace-with-a-very-long-random-string-in-production",
            "yarn-explorer-super-secret-key-change-in-production-random-hash",
            // application-mock.yml of the services and test resources
            "hdfs-explorer-super-secret-jwt-token-key-32-chars-min!",
            "sql-explorer-super-secret-jwt-token-key-32-chars-min!",
            "spark-explorer-super-secret-jwt-token-key-32-chars-min!",
            "yarn-explorer-test-secret-key-at-least-32-characters",
            "replicator-orchestrator-secret-key-32-chars-minimum!",
            "test-secret-key-that-is-at-least-32-characters-long!",
            // demo/*/application-demo.yml
            "hdfs-explorer-demo-stand-super-secret-key-2026",
            "yarn-explorer-demo-stand-super-secret-key-2026",
            "spark-explorer-demo-secret-jwt-key-32chars-min-safe!",
            "demo-jwt-secret-key-change-in-production-only-min-32-chars!",
            // examples in docs/ and chart READMEs
            "SuperSecretLongRandomKeyForProductionJWTToken12345",
            "e8b23c91d4e7a8f1029384756cba0192e8b23c91d4e7a8f1029384756cba0192",
            "9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3e2f1a0b9c8d7e6f5a4b3c2d1e0f9a8b",
            "SecureJwtTokenSecretMin32CharsLength",
            "Min32CharSecretKeyForHdfsExplorerJwt",
            "Min32CharSecretKeyForReplicatorTokens",
            "CHANGE_TO_SUPER_SECURE_KEY_AT_LEAST_32_CHARS",
            "CHANGE_TO_SUPER_SECURE_RANDOM_KEY_MIN_32_CHARS",
            "your-production-secret-key-at-least-32-chars-long",
            "production-super-secret-key-min-32-chars!");

```

Список собран `git grep` по `secret-key:`, `jwtSecret:`, `JWT_SECRET_KEY=`, `jwt-secret-key` в `backend/`, `demo/`, `helm/`, `docs/`, `README.md` (значения от 20 символов). Сразу после проверки длины

```java
        if (secret.length() < 32) {
            throw new IllegalStateException("hadoop.security.jwt.secret-key must be at least 32 characters long");
        }
```

добавьте:

```java
        if (!properties.isDebug() && PUBLISHED_SECRET_KEYS.contains(secret)) {
            throw new IllegalStateException("hadoop.security.jwt.secret-key is a value published in the Hadoop Explorer "
                    + "repository (mock profile, demo stand, chart default or documentation example) and lets anyone "
                    + "forge session tokens. Generate a new one, for example with: openssl rand -hex 32");
        }
```

- [ ] **Step 5: Требовать секрет в чартах**

В `helm/charts/<chart>/templates/_helpers.tpl` каждого из четырех чартов (`<chart>` — `sql-explorer`, `spark-explorer`, `hdfs-explorer`, `yarn-explorer`) внутри `define "<chart>.validateValues"` после блока

```yaml
{{- if and $multi .Values.persistence.enabled -}}
{{- fail (printf "replicaCount=%v (autoscaling.enabled=%v) with persistence.enabled=true: every pod would mount the same PersistentVolumeClaim, and a ReadWriteOnce volume cannot be attached on several nodes; set persistence.enabled=false, the external database keeps the state" .Values.replicaCount .Values.autoscaling.enabled) -}}
{{- end -}}
```

вставьте (текст одинаков во всех чартах):

```yaml
{{- if not .Values.secrets.existingSecret -}}
{{- $jwt := .Values.secrets.jwtSecret | default "" -}}
{{- if eq $jwt "" -}}
{{- fail "secrets.jwtSecret is required: a random string of at least 32 characters (openssl rand -hex 32), or secrets.existingSecret naming a Secret with the key jwt-secret" -}}
{{- end -}}
{{- if lt (len $jwt) 32 -}}
{{- fail (printf "secrets.jwtSecret is %d characters long; the service refuses secrets shorter than 32 characters" (len $jwt)) -}}
{{- end -}}
{{- if has $jwt (list "replace-with-a-very-long-random-string-in-production" "yarn-explorer-super-secret-key-change-in-production-random-hash") -}}
{{- fail "secrets.jwtSecret is the public default of an earlier chart version; generate a new one (openssl rand -hex 32)" -}}
{{- end -}}
{{- end -}}
```

Проверка секрета стоит последней, чтобы сообщения о `config`, репликах и PVC приходили раньше. В комментарии над `define` строку `  - several pods with persistence.enabled: one ReadWriteOnce PVC cannot be attached on several nodes.` замените на:

```text
  - several pods with persistence.enabled: one ReadWriteOnce PVC cannot be attached on several nodes;
  - no secrets.jwtSecret (and no secrets.existingSecret), one shorter than 32 characters or a
    public default of an earlier chart version.
```

В конец каждого `_helpers.tpl` добавьте шаблон имени Secret. `sql-explorer`:

```yaml
{{/*
Secret with the keys jwt-secret, ldap-password and database-password: secrets.existingSecret when
set, otherwise the chart's own <fullname>-secrets.
*/}}
{{- define "sql-explorer.secretName" -}}
{{- .Values.secrets.existingSecret | default (printf "%s-secrets" (include "sql-explorer.fullname" .)) -}}
{{- end }}
```

`spark-explorer`:

```yaml
{{/*
Secret with the keys jwt-secret, ldap-password and database-password: secrets.existingSecret when
set, otherwise the chart's own <fullname>-secrets.
*/}}
{{- define "spark-explorer.secretName" -}}
{{- .Values.secrets.existingSecret | default (printf "%s-secrets" (include "spark-explorer.fullname" .)) -}}
{{- end }}
```

`hdfs-explorer`:

```yaml
{{/*
Secret with the keys jwt-secret, ldap-password and database-password: secrets.existingSecret when
set, otherwise the chart's own <fullname>-secrets.
*/}}
{{- define "hdfs-explorer.secretName" -}}
{{- .Values.secrets.existingSecret | default (printf "%s-secrets" (include "hdfs-explorer.fullname" .)) -}}
{{- end }}
```

`yarn-explorer`:

```yaml
{{/*
Secret with the keys jwt-secret, ldap-password and database-password: secrets.existingSecret when
set, otherwise the chart's own <fullname>-secrets.
*/}}
{{- define "yarn-explorer.secretName" -}}
{{- .Values.secrets.existingSecret | default (printf "%s-secrets" (include "yarn-explorer.fullname" .)) -}}
{{- end }}
```

- [ ] **Step 6: Читать секреты из `secretName` в Deployment**

В `templates/deployment.yaml` каждого чарта:

1. Замените все три вхождения (в `secretKeyRef` переменных `JWT_SECRET_KEY`, `LDAP_MANAGER_PASSWORD`, `SPRING_DATASOURCE_PASSWORD`) строки `                  name: {{ include "<chart>.fullname" . }}-secrets` на `                  name: {{ include "<chart>.secretName" . }}`. Строку `secretName: {{ include "<chart>.fullname" . }}-secrets` в томе keytab не трогайте: keytab остается в Secret чарта.
2. После `                  key: ldap-password` добавьте:

```yaml
                  # secrets.existingSecret may omit the key (Kerberos-only setups)
                  optional: true
```

3. Условие `{{- if .Values.secrets.databasePassword }}` над `- name: SPRING_DATASOURCE_PASSWORD` замените на `{{- if or .Values.secrets.databasePassword (and .Values.secrets.existingSecret .Values.database.url) }}`, а после `                  key: database-password` добавьте `                  optional: true`.

- [ ] **Step 7: Заменить `secret.yaml`**

`helm/charts/sql-explorer/templates/secret.yaml`:

```yaml
{{- /* With secrets.existingSecret the credentials come from that Secret; the chart's own Secret is
       rendered only for the keytab then. */ -}}
{{- if or (not .Values.secrets.existingSecret) .Values.secrets.kerberosKeytabBase64 }}
apiVersion: v1
kind: Secret
metadata:
  name: {{ include "sql-explorer.fullname" . }}-secrets
  labels:
    {{- include "sql-explorer.labels" . | nindent 4 }}
type: Opaque
data:
  {{- if not .Values.secrets.existingSecret }}
  # Checked by sql-explorer.validateValues: present, at least 32 characters, not a published default
  jwt-secret: {{ .Values.secrets.jwtSecret | b64enc | quote }}
  ldap-password: {{ .Values.secrets.ldapBindPassword | default "" | b64enc | quote }}
  {{- if .Values.secrets.databasePassword }}
  database-password: {{ .Values.secrets.databasePassword | b64enc | quote }}
  {{- end }}
  {{- end }}
  {{- if .Values.secrets.kerberosKeytabBase64 }}
  sql-explorer.keytab: {{ .Values.secrets.kerberosKeytabBase64 | quote }}
  {{- end }}
{{- end }}
```

`helm/charts/spark-explorer/templates/secret.yaml`:

```yaml
{{- /* With secrets.existingSecret the credentials come from that Secret; the chart's own Secret is
       rendered only for the keytab then. */ -}}
{{- if or (not .Values.secrets.existingSecret) .Values.secrets.kerberosKeytabBase64 }}
apiVersion: v1
kind: Secret
metadata:
  name: {{ include "spark-explorer.fullname" . }}-secrets
  labels:
    {{- include "spark-explorer.labels" . | nindent 4 }}
type: Opaque
data:
  {{- if not .Values.secrets.existingSecret }}
  # Checked by spark-explorer.validateValues: present, at least 32 characters, not a published default
  jwt-secret: {{ .Values.secrets.jwtSecret | b64enc | quote }}
  ldap-password: {{ .Values.secrets.ldapBindPassword | default "" | b64enc | quote }}
  {{- if .Values.secrets.databasePassword }}
  database-password: {{ .Values.secrets.databasePassword | b64enc | quote }}
  {{- end }}
  {{- end }}
  {{- if .Values.secrets.kerberosKeytabBase64 }}
  spark-explorer.keytab: {{ .Values.secrets.kerberosKeytabBase64 | quote }}
  {{- end }}
{{- end }}
```

`helm/charts/hdfs-explorer/templates/secret.yaml`:

```yaml
{{- /* With secrets.existingSecret the credentials come from that Secret; the chart's own Secret is
       rendered only for the keytab then. */ -}}
{{- if or (not .Values.secrets.existingSecret) .Values.secrets.kerberosKeytabBase64 }}
apiVersion: v1
kind: Secret
metadata:
  name: {{ include "hdfs-explorer.fullname" . }}-secrets
  labels:
    {{- include "hdfs-explorer.labels" . | nindent 4 }}
type: Opaque
data:
  {{- if not .Values.secrets.existingSecret }}
  # Checked by hdfs-explorer.validateValues: present, at least 32 characters, not a published default
  jwt-secret: {{ .Values.secrets.jwtSecret | b64enc | quote }}
  ldap-password: {{ .Values.secrets.ldapBindPassword | default "" | b64enc | quote }}
  {{- if .Values.secrets.databasePassword }}
  database-password: {{ .Values.secrets.databasePassword | b64enc | quote }}
  {{- end }}
  {{- end }}
  {{- if .Values.secrets.kerberosKeytabBase64 }}
  hdfs-explorer.keytab: {{ .Values.secrets.kerberosKeytabBase64 | quote }}
  {{- end }}
{{- end }}
```

`helm/charts/yarn-explorer/templates/secret.yaml`:

```yaml
{{- /* With secrets.existingSecret the credentials come from that Secret; the chart's own Secret is
       rendered only for the keytab then. */ -}}
{{- $keytab := and .Values.kerberos.enabled .Values.kerberos.keytab.keytabBase64 -}}
{{- if or (not .Values.secrets.existingSecret) $keytab }}
apiVersion: v1
kind: Secret
metadata:
  name: {{ include "yarn-explorer.fullname" . }}-secrets
  labels:
    {{- include "yarn-explorer.labels" . | nindent 4 }}
type: Opaque
data:
  {{- if not .Values.secrets.existingSecret }}
  # Checked by yarn-explorer.validateValues: present, at least 32 characters, not a published default
  jwt-secret: {{ .Values.secrets.jwtSecret | b64enc | quote }}
  ldap-password: {{ .Values.secrets.ldapBindPassword | default "" | b64enc | quote }}
  {{- if .Values.secrets.databasePassword }}
  database-password: {{ .Values.secrets.databasePassword | b64enc | quote }}
  {{- end }}
  {{- end }}
  {{- if $keytab }}
  {{ .Values.kerberos.keytab.fileName | default "yarn-explorer.keytab" }}: {{ .Values.kerberos.keytab.keytabBase64 | quote }}
  {{- end }}
{{- end }}
```

- [ ] **Step 8: Убрать значение по умолчанию из `values.yaml`**

В секции `secrets` каждого `values.yaml` строку `  jwtSecret: "replace-with-a-very-long-random-string-in-production"` (в `yarn-explorer` — `  jwtSecret: "yarn-explorer-super-secret-key-change-in-production-random-hash"`) замените на:

```yaml
  # Обязателен: случайная строка не короче 32 символов (openssl rand -hex 32). Пустое значение,
  # более короткое или значение по умолчанию прежних версий чарта — ошибка helm template.
  jwtSecret: ""
  # Имя существующего Secret с ключом jwt-secret (и, если нужны, ldap-password, database-password),
  # например из External Secrets или Vault. Если задано, jwtSecret, ldapBindPassword и
  # databasePassword не используются, а чарт читает ключи из этого Secret.
  existingSecret: ""
```

- [ ] **Step 9: Передавать секрет в `make helm-lint` и перепаковать umbrella-чарт**

В `Makefile` перед целью `helm-lint` добавьте переменную и замените цель:

```makefile
# helm lint renders the templates, and secrets.jwtSecret has no default; lint-only value
HELM_LINT_JWT := lint-only-jwt-secret-at-least-32-characters

helm-lint:
	helm lint helm/charts/hdfs-explorer --set secrets.jwtSecret=$(HELM_LINT_JWT)
	helm lint helm/charts/hdfs-explorer -f helm/charts/hdfs-explorer/ci/postgres-ha-values.yaml
	helm lint helm/charts/spark-explorer --set secrets.jwtSecret=$(HELM_LINT_JWT)
	helm lint helm/charts/spark-explorer -f helm/charts/spark-explorer/ci/postgres-ha-values.yaml
	helm lint helm/charts/sql-explorer --set secrets.jwtSecret=$(HELM_LINT_JWT)
	helm lint helm/charts/sql-explorer -f helm/charts/sql-explorer/ci/postgres-ha-values.yaml
	helm lint helm/charts/yarn-explorer --set secrets.jwtSecret=$(HELM_LINT_JWT)
	helm lint helm/charts/yarn-explorer -f helm/charts/yarn-explorer/ci/postgres-ha-values.yaml
	helm lint helm/hadoop-explorer \
		--set hdfs-explorer.secrets.jwtSecret=$(HELM_LINT_JWT) \
		--set spark-explorer.secrets.jwtSecret=$(HELM_LINT_JWT) \
		--set sql-explorer.secrets.jwtSecret=$(HELM_LINT_JWT) \
		--set yarn-explorer.secrets.jwtSecret=$(HELM_LINT_JWT)
```

Затем:

```bash
helm dependency update helm/hadoop-explorer
make helm-lint
helm template t helm/charts/sql-explorer 2>&1 | head -1
```

Expected: `make helm-lint` — девять строк `0 chart(s) failed`; последняя команда — `Error: execution error at (sql-explorer/templates/deployment.yaml:1:4): secrets.jwtSecret is required: ...`.

- [ ] **Step 10: Запустить тесты и убедиться, что они проходят**

```bash
mvn -B test -f backend/common-security-starter/pom.xml
mvn -B test -pl backend/yarn,backend/hdfs,backend/sql,backend/spark,backend/replicator/orchestrator -am
```

Expected: оба `BUILD SUCCESS`; `SecurityConfigurationValidatorTest` — `Tests run: 9, Failures: 0`, `HelmChartSpringConfigTest` — `Tests run: 32, Failures: 0, Errors: 0, Skipped: 0`. Второй запуск подтверждает, что интеграционные тесты сервисов (профиль `mock`, `debug: true`) по-прежнему стартуют со своими секретами из списка.

- [ ] **Step 11: Обновить документацию**

Во всех четырех `helm/charts/*/README.md` в команде установки со значениями по умолчанию (`sql-explorer:24`, `spark-explorer:23`, `hdfs-explorer:26-28`, `yarn-explorer:26-29`) добавьте последней строкой `--set secrets.jwtSecret="$(openssl rand -hex 32)"` (с `\` в конце предыдущей строки), а в таблице параметров строку `secrets.jwtSecret` замените на:

```markdown
| `secrets.jwtSecret` | нет | Secret `<fullname>-secrets`, ключ `jwt-secret` → `JWT_SECRET_KEY`. Пустое значение, короче 32 символов или значение по умолчанию прежних версий чарта останавливают `helm template` | Всегда, если не задан `secrets.existingSecret`: `openssl rand -hex 32` |
| `secrets.existingSecret` | `""` | Имя существующего Secret с ключами `jwt-secret`, `ldap-password`, `database-password`; переменные `JWT_SECRET_KEY`, `LDAP_MANAGER_PASSWORD`, `SPRING_DATASOURCE_PASSWORD` читаются из него, `ldap-password` и `database-password` — с `optional: true` | Секреты из External Secrets, SealedSecrets, Vault |
```

(в `yarn-explorer/README.md` — строку `secrets.jwtSecret / ...` из задачи 5 замените на эти две строки, сократив третью колонку до `JWT_SECRET_KEY`).

`README.md` (корень), блок «То же через параметры командной строки» добавьте четыре строки перед последней:

```bash
  --set yarn-explorer.secrets.jwtSecret="$(openssl rand -hex 32)" \
  --set hdfs-explorer.secrets.jwtSecret="$(openssl rand -hex 32)" \
  --set sql-explorer.secrets.jwtSecret="$(openssl rand -hex 32)" \
  --set spark-explorer.secrets.jwtSecret="$(openssl rand -hex 32)" \
```

а в блоке «Вариант 2: отдельные чарты» каждую команду `helm install <svc>-explorer helm/charts/<svc>-explorer -n hadoop` дополните `--set secrets.jwtSecret="$(openssl rand -hex 32)"`.

`docs/CONFIGURATION.md`, блок `[!IMPORTANT]` раздела 1: добавьте строку

```markdown
> Вне debug (`hadoop.security.debug: false`) сервис также отказывается стартовать с любым JWT-секретом, опубликованным в репозитории (`SecurityConfigurationValidator.PUBLISHED_SECRET_KEYS`: значения из профилей `mock`, демо-стендов, прежних значений чартов и примеров документации), с сообщением `hadoop.security.jwt.secret-key is a value published in the Hadoop Explorer repository`.
```

В разделе 9 после абзаца о контракте чартов (задача 6) добавьте: ``У `secrets.jwtSecret` нет значения по умолчанию: без него (или без `secrets.existingSecret`) `helm template` завершается ошибкой `secrets.jwtSecret is required`.``

- [ ] **Step 12: Commit (только по команде пользователя)**

```bash
git add backend/common-security-starter/src helm Makefile README.md docs/CONFIGURATION.md
git commit -m "fix(security): require an explicit JWT secret in charts and refuse published secrets"
```

---

### Task 9: сквозная проверка двух экземпляров на PostgreSQL

**Files:** не меняются. Задача проверяет на запущенных JAR то, что задачи 1–8 проверяли тестами: драйвер загружается, таблицы создаются, длинные тексты лежат в колонках `text`, отзыв токена на одном экземпляре виден другому, опубликованный JWT-секрет вне debug не принимается.

**Interfaces:**
- Consumes: JAR SQL Explorer, собранный после задач 1, 7 и 8 (шаг 1 ниже пересобирает его); `HADOOP_SECURITY_SESSIONSTORE_TYPE` — та же переменная, что задает чарт; `SecurityConfigurationValidator.PUBLISHED_SECRET_KEYS` из задачи 8.
- Produces: ничего.

Нужен Docker (образ `postgres:16-alpine` скачивается при первом запуске).

- [ ] **Step 1: Пересобрать JAR и запустить PostgreSQL**

```bash
export JAVA_HOME="$(make -s check-jdk21 | sed -n 's/^Java 21: //p')"
mvn -B -q -DskipTests package -pl backend/sql -am
docker run -d --name explorer-pg -e POSTGRES_USER=explorer -e POSTGRES_PASSWORD=explorer \
  -e POSTGRES_DB=explorer -p 55432:5432 postgres:16-alpine
until docker exec explorer-pg pg_isready -U explorer >/dev/null 2>&1; do sleep 1; done; echo ready
```

Expected: `ready`.

- [ ] **Step 2: Запустить два экземпляра SQL Explorer на одной БД**

```bash
export JAVA_HOME="$(make -s check-jdk21 | sed -n 's/^Java 21: //p')"
for port in 18003 18013; do
  SERVER_PORT=$port SPRING_PROFILES_ACTIVE=mock \
  SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:55432/explorer \
  SPRING_DATASOURCE_USERNAME=explorer SPRING_DATASOURCE_PASSWORD=explorer \
  HADOOP_SECURITY_SESSIONSTORE_TYPE=jdbc \
  "$JAVA_HOME/bin/java" -jar backend/sql/target/sql-explorer-java-1.0.0.jar \
    > backend/sql/target/e2e-$port.log 2>&1 &
done
for port in 18003 18013; do
  until curl -sf localhost:$port/actuator/health/readiness >/dev/null; do sleep 2; done; echo "$port up"
done
grep -h "L2 SessionStore JDBC tables initialized successfully" backend/sql/target/e2e-*.log | wc -l
docker exec explorer-pg psql -U explorer -d explorer -c '\dt' | grep -E 'active_sessions|revoked_tokens'
```

Expected: `18003 up`, `18013 up`; `2`; две строки таблиц `active_sessions` и `revoked_tokens`. Колонки длинных текстов (задача 7):

```bash
docker exec explorer-pg psql -U explorer -d explorer -tAc \
  "select column_name || ':' || data_type from information_schema.columns where table_name = 'query_history' and column_name in ('query_text','error_message','columns_json') order by 1"
```

Expected:

```text
columns_json:text
error_message:text
query_text:text
``` Профиль `mock` нужен только для входа без LDAP. Если экземпляр не поднялся, смотрите `backend/sql/target/e2e-<port>.log`: `Cannot load driver class: org.postgresql.Driver` — JAR собран до задачи 1.

- [ ] **Step 3: Проверить, что отзыв токена виден второму экземпляру**

```bash
TOKEN=$(curl -s -X POST localhost:18003/api/v1/auth/login -H 'Content-Type: application/json' \
  -d '{"username":"analyst","password":"x"}' | sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p')
test -n "$TOKEN" && echo "token ok"
curl -s -o /dev/null -w 'B before logout: %{http_code}\n' localhost:18013/api/v1/auth/me -H "Authorization: Bearer $TOKEN"
curl -s -X POST localhost:18003/api/v1/auth/logout -H "Authorization: Bearer $TOKEN"; echo
curl -s -o /dev/null -w 'B after logout: %{http_code}\n' localhost:18013/api/v1/auth/me -H "Authorization: Bearer $TOKEN"
```

Expected:

```text
token ok
B before logout: 200
{"success":true,"message":"Сессия завершена"}
B after logout: 401
```

Порядок полей в JSON может отличаться. `B after logout: 200` означает, что второй экземпляр не видит `revoked_tokens`: проверьте `HADOOP_SECURITY_SESSIONSTORE_TYPE` и строку `Failed to revoke token in JDBC` в логе первого экземпляра.

- [ ] **Step 4: Контрольный прогон без общего session-store**

Остановите экземпляры (`pkill -f sql-explorer-java-1.0.0.jar`), повторите шаг 2 без строки `HADOOP_SECURITY_SESSIONSTORE_TYPE=jdbc` и шаг 3. Expected: `B after logout: 200` — так ведут себя реплики при `memory`; это подтверждает, что шаг 3 проверяет именно общий session-store.

- [ ] **Step 5: Проверить отказ от опубликованного JWT-секрета (задача 8)**

```bash
SERVER_PORT=18023 HADOOP_AUTH_MODE=kerberos \
JWT_SECRET_KEY=replace-with-a-very-long-random-string-in-production \
SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:55432/explorer \
SPRING_DATASOURCE_USERNAME=explorer SPRING_DATASOURCE_PASSWORD=explorer \
"$JAVA_HOME/bin/java" -jar backend/sql/target/sql-explorer-java-1.0.0.jar 2>&1 \
  | grep -m1 -o 'hadoop.security.jwt.secret-key is a value published in the Hadoop Explorer repository'
```

Expected: строка `hadoop.security.jwt.secret-key is a value published in the Hadoop Explorer repository`, процесс завершается сам (контекст Spring не поднимается). Без профиля `mock` значение `hadoop.security.debug` — `false` из упакованного `application.yml`.

- [ ] **Step 6: Убрать за собой**

```bash
pkill -f sql-explorer-java-1.0.0.jar
docker rm -f explorer-pg
rm -f backend/sql/target/e2e-*.log
```

---

## Self-Review

1. Покрытие требований.
   - Чарты `sql`, `spark`, `hdfs` рендерят Spring-конфигурацию, а не Python-формат: задачи 2–4 (секция `application`, `SPRING_CONFIG_ADDITIONAL_LOCATION`). `yarn-explorer` переведен на тот же подход без ручного `extraEnv`: задача 5. Umbrella: задача 6.
   - `HDFS_SECRET_KEY` → `JWT_SECRET_KEY`: задача 4, проверено тестом (`security.getJwt().getSecretKey()`) и `grep` в шаге 9.
   - Драйвер PostgreSQL в JAR: задача 1, шаги 3 и 7 (`BOOT-INF/lib/postgresql-42.7.4.jar`), плюс снятие явного `org.h2.Driver`, без которого драйвер не используется.
   - `replicas > 1` связан с внешней БД и `session-store=jdbc`: шаблон `validateValues` и `HADOOP_SECURITY_SESSIONSTORE_TYPE` в задачах 2–5, тесты `severalReplicasRequireExternalDatabase`, `haValuesBindAsSpringConfiguration`; на живых экземплярах — задача 9.
   - `@Lob` в сущностях SQL и Spark: задача 7 — тип выбран прототипом на Hibernate 6.5.3 (таблица в задаче), красный/зеленый `PostgresTextColumnsTest` на PostgreSQL 16, `H2TextColumnsTest` фиксирует совместимость существующих баз H2 при `ddl-auto: update`, тесты на PostgreSQL в CI через service container; на запущенном JAR — задача 9, шаг 2.
   - Публичные JWT-секреты: задача 8 — `fail` чарта без `secrets.jwtSecret`/`existingSecret`, с длиной меньше 32 и с прежними значениями по умолчанию (`HelmChartSpringConfigTest`, 12 новых случаев красные до изменения); `SecurityConfigurationValidator` отвергает `PUBLISHED_SECRET_KEYS` вне debug, тест сверяет список со всеми `secret-key:` из mock-профилей и демо-стендов; на запущенном JAR — задача 9, шаг 5.
   - Проверки из брифа: `helm lint` + `helm template` каждого чарта (шаг 9 задач 2–5, `make helm-lint` в задаче 6), тест, что ConfigMap парсится Spring-ом (`HelmChartSpringConfigTest` связывает его `Binder`-ом и прогоняет `SecurityConfigurationValidator`), сборка JAR и `BOOT-INF/lib` (задача 1, шаг 7).
2. Плейсхолдеры: в коде их нет; в документации плейсхолдеры `<jwt_secret>`, `<ldap_password>`, `<db_password>`, `<keytab_base64>`, `<host>`, `<database>` объясняются рядом с примером.
3. Согласованность имен: `HelmChartSpringConfigTest`, `PostgresDataSourceConfigTest`, `ci/postgres-ha-values.yaml`, шаблоны `<chart>.databaseMode` / `<chart>.databasePort` / `<chart>.validateValues`, переменные из таблицы контракта — одинаковы во всех задачах. Код шаблонов и тестов проверен прототипом на копии репозитория: `helm lint` всех чартов; `HelmChartSpringConfigTest` — 20 случаев после задачи 5 и 32 после задачи 8, зеленые на новых чартах и красные на прежних; `SecurityConfigurationValidatorTest` — 9 зеленых; `PostgresTextColumnsTest` sql и spark — красные с `@Lob` и зеленые с `Length.LONG32` на PostgreSQL 16 в Docker.
4. Порядок: задачи 7 и 8 стоят до сквозной проверки (задача 9), и она покрывает обе. Задача 8 меняет `HelmChartSpringConfigTest` целиком и `make helm-lint`, поэтому идет после задач 5 и 6.

## Известные проблемы вне плана

- `DefaultSessionStore` с `type: jdbc` на H2 2.2.224 не пишет сессии (`ON CONFLICT ... DO UPDATE`), поэтому для встроенной БД чарты оставляют `memory`.
- `secrets.ldapBindPassword` в чартах по-прежнему имеет публичные значения по умолчанию (`YourLdapServiceAccountPassword`, `ChangeMeServicePassword`); с неверным паролем сервис стартует, но вход через LDAP не проходит.
- Значение `jwtSecret` из `ci/postgres-ha-values.yaml` опубликовано, но в `PUBLISHED_SECRET_KEYS` не входит: `HelmChartSpringConfigTest` прогоняет с ним `SecurityConfigurationValidator`. Файл не попадает в пакет чарта (`.helmignore`).
- Упакованные `application.yml` содержат примеры кластеров с `mock-storage: true`; если в `application` не задать свой список, сервис покажет демо-данные.
- `helm/hadoop-explorer/charts/*.tgz` хранятся в git: после любой правки подчарта нужен `helm dependency update helm/hadoop-explorer`, CI устаревание архивов не ловит.
