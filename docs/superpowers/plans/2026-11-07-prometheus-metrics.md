# Prometheus Metrics for YARN, HDFS, SQL and Spark Explorer Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** сервисы YARN, HDFS, SQL и Spark Explorer отдают метрики Prometheus на `GET /actuator/prometheus`, Prometheus собирает их и метрики оркестратора Replicator (`/metrics` по scrape-токену), а дашборды Grafana и правила алертов строятся только на метриках, которые сервисы реально публикуют.

**Architecture:** каждый из четырех сервисов подключает `micrometer-registry-prometheus` и включает эндпоинт `prometheus` в своем `application.yml` — так же, как оркестратор Replicator (`backend/replicator/orchestrator/pom.xml:99-102`, `application.yml:11-24`). Общий `common-security-starter` меняет только правила доступа: `/actuator/health/**`, `/actuator/info`, `/actuator/prometheus` открыты, остальной `/actuator/**` требует ADMIN (как `ReplicatorOrchestratorApplication.java:63-73`). Бизнес-метрики считаются в коде каждого сервиса (декоратор клиента HDFS, счетчик переходов Change Request, таймеры SQL-запросов и Spark-инструкций, gauge активных Livy-сессий); HTTP golden signals дает стандартная метрика Micrometer `http_server_requests_seconds`, под ее имена переписываются дашборды и алерты.

**Tech Stack:** Java 21, Spring Boot 3.3.4 (Actuator, Micrometer 1.13, `io.micrometer.prometheusmetrics`), JUnit 5, MockMvc, Mockito, Prometheus 2.50, Grafana 10.4, Helm 3.

## Global Constraints

- Только JDK 21: перед первой задачей `make check-jdk21`; прямой `mvn` запускать с `JAVA_HOME=$JDK21`, где `JDK21=$HOME/Library/Java/JavaVirtualMachines/liberica-21.0.12.1` (на этой машине `mvn` по умолчанию берет JDK 26).
- Все команды выполняются из корня репозитория `/Users/mvmalykh/IdeaProjects/hadoop-explorer`. Тесты сервиса запускаются через корневой реактор с `-am`, чтобы подхватить измененный `common-security-starter` без `mvn install`: `JAVA_HOME=$JDK21 mvn -q test -pl backend/<service> -am -Dtest=<Class> -Dsurefire.failIfNoSpecifiedTests=false`.
- Изоляция сервисов: задача по сервису трогает только `backend/<service>`, `backend/common-security-starter` и общие файлы, перечисленные в задаче. Каталоги `data/`, `node_modules/`, `target/`, `dist/` не читать.
- Java-код исследовать через `./scripts/java-index-query.sh class|method|call <Name>`, файлы длиннее 100 строк читать фрагментами.
- Работа прямо в `main`, без feature-веток и worktree.
- Коммит в конце задачи — только по явной команде пользователя; в сообщении нет трейлеров `Co-Authored-By` и пометок Claude/Claude Code. Сообщения коммитов и комментарии в коде — на английском.
- Документация только на русском, без пар `*.ru.md`; стиль — `/Users/mvmalykh/.claude/tech-docs-style.md`. Документацию сервиса правят в той же задаче, где меняется его поведение.
- Имена метрик Micrometer задаются через точку (`hdfs.operations`), Prometheus-имя получается автоматически (`hdfs_operations_total`). У счетчиков байтов не задавать `baseUnit("bytes")`: Micrometer допишет `_bytes` и имя разойдется с дашбордом.
- Пользовательские имена, пути HDFS и тексты запросов в лейблы метрик не попадают: только идентификатор кластера, тип движка, операция, статус, шаблон URI.

---

## Решения, нужные от владельца

Задачи написаны по рекомендуемому варианту каждого решения. Если владелец выберет другой вариант, меняются указанные задачи.

### Р1. Где включать Prometheus-реестр: per-service или общая автоконфигурация в стартере

| Вариант | Как | Последствия |
|---|---|---|
| А (рекомендуется) | Зависимость `micrometer-registry-prometheus` и блок `management.*` в `pom.xml`/`application.yml` каждого сервиса; стартер меняет только правила доступа к `/actuator/**` | Повторяет схему оркестратора; стандартные свойства Spring Boot, без своего кода. Цена — четыре одинаковых блока YAML по ~15 строк. Оркестратор Replicator не затронут |
| Б | Зависимость в `common-security-starter/pom.xml`, `EnvironmentPostProcessor` в стартере выставляет `management.*` по умолчанию | Один источник настроек, но стартер начинает навязывать экспозицию Actuator всем потребителям, включая оркестратор со своим `application.yml`; порядок применения дефолтов из `EnvironmentPostProcessor` против `application.yml` сервиса нужно отдельно тестировать. Задачи 1–5 переписываются |

### Р2. Доступ к `/actuator/prometheus`

| Вариант | Последствия |
|---|---|
| А (рекомендуется) | Без аутентификации, как `/actuator/prometheus` у оркестратора (`OrchestratorIntegrationTest.actuatorEndpointsSegmentationSecurityTest`). Prometheus скрейпит без учетных данных. Ingress чартов (`path: /`, Prefix) проксирует и этот путь наружу: видны идентификаторы кластеров, шаблоны URI и объем трафика, но не пользователи и не пути HDFS. В документации — предупреждение и способ закрыть путь на Ingress |
| Б | Только ADMIN | Prometheus должен слать JWT: сервисных токенов в платформе нет, пользовательский живет `hadoop.security.jwt.expiration-minutes` (480 мин), т.е. скрейп ломается через 8 часов. Нужна отдельная разработка (сервисный токен или mTLS) — вне этого плана |
| В | Отдельный порт управления (`management.server.port`) | Ingress и Service его не публикуют, но readiness-проба `/actuator/health/readiness` переезжает на другой порт (правка всех `values.yaml`), а правила Spring Security для дочернего management-контекста надо проверять отдельно. Объем — отдельный план |

### Р3. Имена HTTP-метрик

| Вариант | Последствия |
|---|---|
| А (рекомендуется) | Стандартные имена Micrometer (`http_server_requests_seconds_count`, `_bucket`, `http_server_requests_active_seconds_active_count`, лейблы `uri`, `status`, `exception`); дашборды и алерты переписываются под них | Нулевой собственный код, совместимо с готовыми дашбордами Spring Boot |
| Б | Переименовать через `MeterFilter` в `http_requests_total`/`http_request_duration_seconds` | Дашборды почти не меняются, но появляется нестандартный слой; `http_requests_in_progress` все равно придется эмулировать |

### Р4. Панели и алерты без источника данных

`SimpleCircuitBreaker` и `RateLimiterService` из `common-security-starter` нигде не вызываются (`./scripts/java-index-query.sh call tryAcquire` и `call execute` по сервисам пусты), retry с backoff в сервисах нет (есть один повтор после failover RM в `NativeYarnClient.java:225`), очереди YARN сервис по расписанию не опрашивает.

| Вариант | Последствия |
|---|---|
| А (рекомендуется) | Удалить панели `hadoop_circuit_breaker_*`, `hadoop_retry_attempts_total`, `hadoop_rate_limit_blocks_total`, `yarn_queues_active_gauge` и алерты `HadoopCircuitBreakerOpen`, `HadoopCircuitBreakerHalfOpen`, `HadoopRateLimitSpike`. Входы и ошибки 5xx перевести на `http_server_requests_seconds_count` (`uri="/api/v1/auth/login"`, `exception`) |
| Б | Сначала встроить circuit breaker и rate limiter в сервисы, потом метрики | Меняет поведение сервисов при сбоях RM/NameNode/Livy — отдельная задача с собственным дизайном |

### Р5. Путь `/metrics`

Рекомендуется не добавлять алиас: Prometheus скрейпит `/actuator/prometheus`, `GET /metrics` у четырех сервисов остается 404. Альтернатива — контроллер-алиас, как `ReplicatorMetricsController`; он нужен только если внешние системы уже настроены на `/metrics`.

### Р6. Как Prometheus читает метрики Replicator

`GET /metrics` оркестратора требует аутентификации (`ReplicatorMetricsTest.testMetricsEndpointRequiresAuthentication`), поэтому задание `hadoop-replicator` в обеих копиях `prometheus.yml` получает 401.

| Вариант | Последствия |
|---|---|
| А (рекомендуется) | Отдельный scrape-токен `hadoop.replicator.metrics-scrape-token`: Prometheus шлет HTTP Basic `prometheus:<token>` (`basic_auth` + `password_file` есть в Prometheus 2.50), учетка действует только на `GET /metrics` и не дает ролей. Метрики `replicator_*`/`kafka_*` и все дашборды Replicator работают. Цена — новый секрет в окружении оркестратора и Prometheus (Task 8) |
| Б: перевести задание на `/actuator/prometheus` (публичный) | Там только реестр Micrometer: `replicator_*` и `kafka_*` выдает лишь `ReplicatorMetricsController` на `/metrics`. Пустыми станут 4 дашборда Replicator, 6 панелей обзора и все правила `Replication*`/`Kafka*` — их пришлось бы удалить |
| В: открыть `/metrics` анонимно | Откат намеренного усиления: опрос читает БД (`MetricsScrapeCostTest`), состав метрик раскрывает топологию ЦОД, имена задач и кластеров |
| Г: JWT пользователя в Prometheus | Токен истекает через 480 мин (`hadoop.security.jwt.expiration-minutes`), скрейп ломается без ротации |

---

## Карта файлов

| Файл | Задача | Что меняется |
|---|---|---|
| `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/autoconfigure/CommonSecurityAutoConfiguration.java` | 1 | Сегментация `/actuator/**` |
| `backend/common-security-starter/pom.xml`, `src/test/resources/application.properties`, `src/test/java/.../common/ActuatorAccessIntegrationTest.java` (новый) | 1 | Тест доступа к Actuator |
| `backend/hdfs/pom.xml`, `src/main/resources/application.yml` | 2 | Реестр Prometheus, экспозиция, лейбл `app` |
| `backend/hdfs/src/main/java/.../hdfs/client/MeteredHdfsClient.java` (новый) | 2 | `hdfs_operations_total`, `hdfs_bytes_transferred_total` |
| `backend/hdfs/src/main/java/.../hdfs/service/ClusterRegistry.java`, `FilePreviewService.java` | 2 | Обертка клиентов, распаковка для ORC/Parquet |
| `backend/hdfs/src/test/java/.../hdfs/client/MeteredHdfsClientTest.java` (новый), `HdfsIntegrationTest.java` | 2 | Тесты |
| `backend/yarn/pom.xml`, `src/main/resources/application.yml`, `src/test/resources/application.yml` | 3 | Реестр, экспозиция (тестовый YAML заменяет основной целиком) |
| `backend/yarn/src/main/java/.../yarn/service/ChangeRequestMetrics.java` (новый), `ChangeRequestService.java` | 3 | `yarn_change_requests_total` |
| `backend/yarn/src/test/java/.../yarn/service/ChangeRequestMetricsTest.java` (новый), `YarnIntegrationTest.java` | 3 | Тесты |
| `backend/sql/pom.xml`, `application.yml`, `service/SqlQueryMetrics.java` (новый), `service/QueryManagerService.java`, тесты | 4 | `sql_query_duration_seconds` |
| `backend/spark/pom.xml`, `application.yml`, `service/SparkMetrics.java` (новый), `service/SparkSessionManager.java`, `repository/SparkSessionRepository.java`, тесты | 5 | `spark_statement_duration_seconds`, `spark_sessions_active` |
| `monitoring/prometheus/*.yml`, `demo/monitoring/prometheus/*.yml`, `demo/monitoring/run-monitoring-smoke-tests.sh`, `demo/monitoring/README.md` | 6 | Путь скрейпа, порты, алерты |
| `monitoring/grafana/dashboards/{hadoop_explorer_overview,yarn_explorer_queues,spark_sql_explorer_analytics}.json` | 6 | Запросы под реальные метрики; `hdfs_explorer_operations.json` не меняется (имена совпадают) |
| `docs/CONFIGURATION.md` §10, `docs/admin-guide.md`, `docs/ARCHITECTURE.md`, `README.md` | 6 | Описание метрик и сбора |
| `helm/charts/*-explorer/{values.yaml,templates/deployment.yaml,templates/networkpolicy.yaml,templates/servicemonitor.yaml}`, `helm/hadoop-explorer/charts/*.tgz` | 7 | Аннотации, ServiceMonitor, доступ Prometheus через NetworkPolicy |
| `backend/replicator/orchestrator/.../security/MetricsScrapeAuthenticationFilter.java` (новый), `config/ReplicatorProperties.java`, `ReplicatorOrchestratorApplication.java`, `application.yml`, `application-test.yml`, `ReplicatorMetricsTest.java` | 8 | Scrape-токен для `GET /metrics` |
| `demo/replicator/docker-compose.yml`, задание `hadoop-replicator` и правила `Replication*`/`Kafka*` в обеих копиях `prometheus.yml`/`alert.rules.yml` | 8 | `basic_auth`, имена метрик и семантика алертов |
| `monitoring/grafana/dashboards/hadoop_replicator_{overview,hms_dr,agents}.json`, панель 506 `hadoop_explorer_overview.json` | 8 | Значения лейблов и имена метрик Micrometer |
| `docs/replicator-admin-guide.md` §5.1, `docs/CONFIGURATION.md` §10.1, §10.3 | 8 | Настройка скрейпа Replicator |

---

### Task 1: Сегментация Actuator в common-security-starter

**Files:**
- Modify: `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/autoconfigure/CommonSecurityAutoConfiguration.java:216-235`
- Modify: `backend/common-security-starter/pom.xml:124-128` (тестовые зависимости)
- Modify: `backend/common-security-starter/src/test/resources/application.properties`
- Create: `backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/ActuatorAccessIntegrationTest.java`

**Interfaces:**
- Consumes: ничего из других задач.
- Produces: правило безопасности для всех четырех сервисов — анонимный `GET /actuator/prometheus` и `/actuator/health/**` разрешены; любой другой `/actuator/**` без токена дает 401, с ролью READER/WRITER — 403, с ADMIN — 200. Задачи 2–5 полагаются на анонимный доступ к `/actuator/prometheus`.

- [ ] **Step 1: Проверить JDK 21**

Run: `make check-jdk21`
Expected: команда завершается без вывода «JDK 21 не найден».

- [ ] **Step 2: Добавить Actuator и реестр Prometheus в тестовый classpath стартера**

В `backend/common-security-starter/pom.xml` сразу после зависимости `spring-security-test` (блок со `<scope>test</scope>`, строки 124-128) вставить:

```xml
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-actuator</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>io.micrometer</groupId>
            <artifactId>micrometer-registry-prometheus</artifactId>
            <scope>test</scope>
        </dependency>
```

В конец `backend/common-security-starter/src/test/resources/application.properties` добавить:

```properties
management.endpoints.web.exposure.include=health,info,metrics,prometheus
management.prometheus.metrics.export.enabled=true
```

- [ ] **Step 3: Написать падающий тест**

Создать `backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/ActuatorAccessIntegrationTest.java`:

```java
package org.apache.hadoop.explorer.common;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.Cookie;
import org.apache.hadoop.explorer.common.model.LoginRequest;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(classes = TestApplication.class)
@AutoConfigureMockMvc
class ActuatorAccessIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    @DisplayName("Actuator: health и prometheus публичны, остальные эндпоинты только для ADMIN")
    void actuatorEndpointsAreSegmentedByRole() throws Exception {
        // Health is public; it may report 503 when an LDAP health indicator cannot reach a server
        mockMvc.perform(get("/actuator/health"))
            .andExpect(result -> {
                int code = result.getResponse().getStatus();
                assertTrue(code == 200 || code == 503, "Health endpoint must be public, got " + code);
            });

        mockMvc.perform(get("/actuator/prometheus"))
            .andExpect(status().isOk())
            .andExpect(content().string(containsString("jvm_memory_used_bytes")));

        mockMvc.perform(get("/actuator/metrics"))
            .andExpect(status().isUnauthorized());

        mockMvc.perform(get("/actuator/metrics").cookie(login("reader")))
            .andExpect(status().isForbidden());

        mockMvc.perform(get("/actuator/metrics").cookie(login("admin")))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.names").isArray());
    }

    private Cookie login(String username) throws Exception {
        MvcResult result = mockMvc.perform(post("/api/v1/auth/login")
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(new LoginRequest(username, "any-password"))))
            .andExpect(status().isOk())
            .andReturn();
        Cookie cookie = result.getResponse().getCookie("access_token");
        assertNotNull(cookie, "access_token cookie must be set for " + username);
        return cookie;
    }
}
```

Пользователи `admin` и `reader` — встроенный fallback `MockAuthService` (строки 66-75): `admin` получает группы администратора, любое другое имя — группу `users` (роль READER).

- [ ] **Step 4: Запустить тест и убедиться, что он падает**

Run: `JAVA_HOME=$JDK21 mvn -q test -f backend/common-security-starter/pom.xml -Dtest=ActuatorAccessIntegrationTest`
Expected: FAIL, `Status expected:<401> but was:<200>` — сейчас `"/actuator/**"` целиком в `permitAll()` (`CommonSecurityAutoConfiguration.java:224`).

- [ ] **Step 5: Разделить доступ к Actuator**

В `CommonSecurityAutoConfiguration.securityFilterChain` заменить блок `.authorizeHttpRequests(auth -> auth ... )` целиком на:

```java
            .authorizeHttpRequests(auth -> auth
                .dispatcherTypeMatchers(jakarta.servlet.DispatcherType.FORWARD, jakarta.servlet.DispatcherType.ERROR).permitAll()
                .requestMatchers(
                    "/api/v1/auth/login",
                    "/api/v1/auth/sso",
                    "/api/v1/auth/logout",
                    "/actuator/health",
                    "/actuator/health/**",
                    "/actuator/info",
                    "/actuator/prometheus",
                    "/health",
                    "/healthz",
                    "/metrics",
                    "/error",
                    "/v3/api-docs/**",
                    "/swagger-ui/**",
                    "/swagger-ui.html"
                ).permitAll()
                // Same split as the replicator orchestrator: probes and the Prometheus scrape
                // endpoint are public, every other Actuator endpoint is for administrators only
                .requestMatchers("/actuator/**").hasRole("ADMIN")
                .requestMatchers("/api/**").authenticated()
                .anyRequest().permitAll()
            )
```

- [ ] **Step 6: Запустить тест и убедиться, что он проходит**

Run: `JAVA_HOME=$JDK21 mvn -q test -f backend/common-security-starter/pom.xml -Dtest=ActuatorAccessIntegrationTest`
Expected: PASS (`Tests run: 1, Failures: 0, Errors: 0`).

- [ ] **Step 7: Прогнать все тесты стартера**

Run: `make test-security-starter`
Expected: `BUILD SUCCESS`, ни одного Failure/Error.

- [ ] **Step 8: Commit (только по команде пользователя)**

```bash
git add backend/common-security-starter/pom.xml \
  backend/common-security-starter/src/test/resources/application.properties \
  backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/ActuatorAccessIntegrationTest.java \
  backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/autoconfigure/CommonSecurityAutoConfiguration.java
git commit -m "feat(security): keep only health and prometheus public under /actuator"
```

---

### Task 2: HDFS Explorer — реестр Prometheus и метрики файловых операций

**Files:**
- Modify: `backend/hdfs/pom.xml:49-52` (после `spring-boot-starter-actuator`)
- Modify: `backend/hdfs/src/main/resources/application.yml:106-115` (блок `management`, конец файла)
- Create: `backend/hdfs/src/main/java/org/apache/hadoop/explorer/hdfs/client/MeteredHdfsClient.java`
- Modify: `backend/hdfs/src/main/java/org/apache/hadoop/explorer/hdfs/service/ClusterRegistry.java:27-33,82-93`
- Modify: `backend/hdfs/src/main/java/org/apache/hadoop/explorer/hdfs/service/FilePreviewService.java:8-9,53-54`
- Create: `backend/hdfs/src/test/java/org/apache/hadoop/explorer/hdfs/client/MeteredHdfsClientTest.java`
- Modify: `backend/hdfs/src/test/java/org/apache/hadoop/explorer/hdfs/HdfsIntegrationTest.java` (новый тест после `probeEndpointsUsedByHelmChartAreServedWithoutAuth`)
- Modify: `docs/hdfs-admin-guide.md:34,522-523`, `backend/hdfs/README.md:114`

**Interfaces:**
- Consumes: Task 1 — анонимный доступ к `/actuator/prometheus`.
- Produces:
  - `public class MeteredHdfsClient implements HdfsFileSystemClient` с конструктором `MeteredHdfsClient(HdfsFileSystemClient delegate, MeterRegistry registry, String clusterId)`, методом `HdfsFileSystemClient delegate()` и константами `OPERATIONS_METRIC = "hdfs.operations"`, `BYTES_METRIC = "hdfs.bytes.transferred"`.
  - Prometheus-серии `hdfs_operations_total{app="hdfs",cluster,operation,status}` (`operation`: `list_status`, `get_file_status`, `open`, `create`, `mkdirs`, `rename`, `delete`; `status`: `success`, `failed`) и `hdfs_bytes_transferred_total{app="hdfs",cluster,direction}` (`direction`: `upload`, `download`) — их читает `monitoring/grafana/dashboards/hdfs_explorer_operations.json` и алерт `HdfsOperationsHighFailureRate` (Task 6).
  - `http_server_requests_seconds_*{app="hdfs"}` — для дашборда обзора (Task 6).

- [ ] **Step 1: Написать падающий unit-тест декоратора**

Создать `backend/hdfs/src/test/java/org/apache/hadoop/explorer/hdfs/client/MeteredHdfsClientTest.java`:

```java
package org.apache.hadoop.explorer.hdfs.client;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.hadoop.explorer.hdfs.exception.HdfsLocalizedException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

class MeteredHdfsClientTest {

    private SimpleMeterRegistry registry;
    private MockHdfsClient delegate;
    private MeteredHdfsClient client;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        delegate = new MockHdfsClient();
        client = new MeteredHdfsClient(delegate, registry, "dev-cluster");
    }

    @Test
    void countsSuccessfulOperationsPerClusterAndOperation() {
        client.listStatus("/", "testuser");
        client.mkdirs("/tmp/metrics_dir", "testuser");
        client.rename("/tmp/metrics_dir", "/tmp/metrics_dir_renamed", "testuser");
        client.delete("/tmp/metrics_dir_renamed", "testuser", true);

        assertEquals(1.0, operations("list_status", "success"));
        assertEquals(1.0, operations("mkdirs", "success"));
        assertEquals(1.0, operations("rename", "success"));
        assertEquals(1.0, operations("delete", "success"));
    }

    @Test
    void countsFailedOperationAndRethrowsOriginalException() {
        assertThrows(HdfsLocalizedException.class,
            () -> client.getFileStatus("/no/such/file", "testuser"));

        assertEquals(1.0, operations("get_file_status", "failed"));
        assertEquals(0.0, operations("get_file_status", "success"));
    }

    @Test
    void countsUploadedAndDownloadedBytes() throws Exception {
        byte[] payload = "0123456789".getBytes(StandardCharsets.UTF_8);

        client.create("/tmp/metrics_bytes.txt", new ByteArrayInputStream(payload), "testuser", true);
        try (InputStream in = client.open("/tmp/metrics_bytes.txt", "testuser", 0, null)) {
            assertArrayEquals(payload, in.readAllBytes());
        }

        assertEquals(10.0, bytes("upload"));
        assertEquals(10.0, bytes("download"));
        assertEquals(1.0, operations("create", "success"));
        assertEquals(1.0, operations("open", "success"));
    }

    @Test
    void exposesWrappedClient() {
        assertSame(delegate, client.delegate());
    }

    private double operations(String operation, String status) {
        Counter counter = registry.find(MeteredHdfsClient.OPERATIONS_METRIC)
            .tags("cluster", "dev-cluster", "operation", operation, "status", status)
            .counter();
        return counter == null ? 0.0 : counter.count();
    }

    private double bytes(String direction) {
        Counter counter = registry.find(MeteredHdfsClient.BYTES_METRIC)
            .tags("cluster", "dev-cluster", "direction", direction)
            .counter();
        return counter == null ? 0.0 : counter.count();
    }
}
```

`MockHdfsClient.getFileStatus` бросает `HdfsLocalizedException` для несуществующего пути (`MockHdfsClient.java:142`), `create` читает поток целиком (`MockHdfsClient.java:188`).

- [ ] **Step 2: Запустить тест и убедиться, что он падает**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/hdfs -am -Dtest=MeteredHdfsClientTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL, `COMPILATION ERROR ... cannot find symbol ... class MeteredHdfsClient`.

- [ ] **Step 3: Реализовать декоратор**

Создать `backend/hdfs/src/main/java/org/apache/hadoop/explorer/hdfs/client/MeteredHdfsClient.java`:

```java
package org.apache.hadoop.explorer.hdfs.client;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.hadoop.explorer.hdfs.dto.file.HdfsFileStatus;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.function.Supplier;

/**
 * Counts HDFS client calls and transferred bytes per cluster for Prometheus.
 * Metric names match monitoring/grafana/dashboards/hdfs_explorer_operations.json.
 */
public class MeteredHdfsClient implements HdfsFileSystemClient {

    public static final String OPERATIONS_METRIC = "hdfs.operations";
    public static final String BYTES_METRIC = "hdfs.bytes.transferred";

    private final HdfsFileSystemClient delegate;
    private final MeterRegistry registry;
    private final String clusterId;
    private final Counter uploadedBytes;
    private final Counter downloadedBytes;

    public MeteredHdfsClient(HdfsFileSystemClient delegate, MeterRegistry registry, String clusterId) {
        this.delegate = delegate;
        this.registry = registry;
        this.clusterId = clusterId;
        this.uploadedBytes = bytesCounter("upload");
        this.downloadedBytes = bytesCounter("download");
    }

    /** The wrapped client, for code paths that need a concrete implementation. */
    public HdfsFileSystemClient delegate() {
        return delegate;
    }

    @Override
    public List<HdfsFileStatus> listStatus(String path, String doAsUser) {
        return track("list_status", () -> delegate.listStatus(path, doAsUser));
    }

    @Override
    public HdfsFileStatus getFileStatus(String path, String doAsUser) {
        return track("get_file_status", () -> delegate.getFileStatus(path, doAsUser));
    }

    @Override
    public InputStream open(String path, String doAsUser, long offset, Long length) {
        InputStream in = track("open", () -> delegate.open(path, doAsUser, offset, length));
        return new CountingInputStream(in, downloadedBytes);
    }

    @Override
    public void create(String path, InputStream data, String doAsUser, boolean overwrite) {
        track("create", () -> {
            delegate.create(path, new CountingInputStream(data, uploadedBytes), doAsUser, overwrite);
            return null;
        });
    }

    @Override
    public boolean mkdirs(String path, String doAsUser) {
        return track("mkdirs", () -> delegate.mkdirs(path, doAsUser));
    }

    @Override
    public boolean rename(String src, String dst, String doAsUser) {
        return track("rename", () -> delegate.rename(src, dst, doAsUser));
    }

    @Override
    public boolean delete(String path, String doAsUser, boolean recursive) {
        return track("delete", () -> delegate.delete(path, doAsUser, recursive));
    }

    @Override
    public void close() {
        delegate.close();
    }

    private <T> T track(String operation, Supplier<T> call) {
        try {
            T result = call.get();
            operationCounter(operation, "success").increment();
            return result;
        } catch (RuntimeException e) {
            operationCounter(operation, "failed").increment();
            throw e;
        }
    }

    private Counter operationCounter(String operation, String status) {
        return Counter.builder(OPERATIONS_METRIC)
            .description("HDFS client calls made by HDFS Explorer")
            .tag("cluster", clusterId)
            .tag("operation", operation)
            .tag("status", status)
            .register(registry);
    }

    private Counter bytesCounter(String direction) {
        // No baseUnit: Micrometer would rename the series to hdfs_bytes_transferred_bytes_total
        return Counter.builder(BYTES_METRIC)
            .description("Bytes read from or written to HDFS by HDFS Explorer")
            .tag("cluster", clusterId)
            .tag("direction", direction)
            .register(registry);
    }

    private static final class CountingInputStream extends FilterInputStream {

        private final Counter counter;

        CountingInputStream(InputStream in, Counter counter) {
            super(in);
            this.counter = counter;
        }

        @Override
        public int read() throws IOException {
            int b = super.read();
            if (b >= 0) {
                counter.increment();
            }
            return b;
        }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            int n = super.read(buffer, offset, length);
            if (n > 0) {
                counter.increment(n);
            }
            return n;
        }
    }
}
```

- [ ] **Step 4: Запустить unit-тест и убедиться, что он проходит**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/hdfs -am -Dtest=MeteredHdfsClientTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS (`Tests run: 4, Failures: 0, Errors: 0`).

- [ ] **Step 5: Написать падающий интеграционный тест эндпоинта**

В `backend/hdfs/src/test/java/org/apache/hadoop/explorer/hdfs/HdfsIntegrationTest.java` сразу после метода `probeEndpointsUsedByHelmChartAreServedWithoutAuth()` вставить:

```java
    @Test
    void prometheusEndpointIsPublicAndExposesHttpAndHdfsMetrics() throws Exception {
        MvcResult loginResult = mockMvc.perform(post("/api/v1/auth/login")
                .contentType(MediaType.APPLICATION_JSON)
                .header("X-Requested-With", "XMLHttpRequest")
                .content("{\"username\":\"admin\",\"password\":\"secret\"}"))
            .andExpect(status().isOk())
            .andReturn();
        Cookie authCookie = loginResult.getResponse().getCookie("access_token");
        org.junit.jupiter.api.Assertions.assertNotNull(authCookie, "Auth cookie must not be null");

        mockMvc.perform(get("/api/v1/clusters/dev-cluster/files")
                .param("path", "/")
                .cookie(authCookie))
            .andExpect(status().isOk());

        // Anonymous scrape, as Prometheus does it
        mockMvc.perform(get("/actuator/prometheus"))
            .andExpect(status().isOk())
            .andExpect(content().string(containsString("http_server_requests_seconds_count{app=\"hdfs\"")))
            .andExpect(content().string(containsString("http_server_requests_seconds_bucket{app=\"hdfs\"")))
            .andExpect(content().string(containsString("http_server_requests_active_seconds_active_count{app=\"hdfs\"")))
            .andExpect(content().string(containsString(
                "hdfs_operations_total{app=\"hdfs\",cluster=\"dev-cluster\",operation=\"list_status\",status=\"success\"}")));
    }
```

Статические импорты `org.hamcrest.Matchers.*` и `MockMvcResultMatchers.*` в классе уже есть (строки 15-17), `content()` и `containsString` берутся из них.

- [ ] **Step 6: Запустить интеграционный тест и убедиться, что он падает**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/hdfs -am -Dtest=HdfsIntegrationTest#prometheusEndpointIsPublicAndExposesHttpAndHdfsMetrics -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL, `Status expected:<200> but was:<404>` — эндпоинт `prometheus` не опубликован.

- [ ] **Step 7: Подключить реестр Prometheus**

В `backend/hdfs/pom.xml` сразу после зависимости `spring-boot-starter-actuator` (строки 49-52) вставить:

```xml
        <dependency>
            <groupId>io.micrometer</groupId>
            <artifactId>micrometer-registry-prometheus</artifactId>
        </dependency>
```

В `backend/hdfs/src/main/resources/application.yml` заменить завершающий блок (от `management:` до конца файла):

```yaml
management:
  endpoint:
    health:
      probes:
        enabled: true
```

на:

```yaml
management:
  endpoint:
    health:
      probes:
        enabled: true
  endpoints:
    web:
      exposure:
        # /actuator/prometheus is public (common-security-starter); nothing else beyond health
        include: health,prometheus
  prometheus:
    metrics:
      export:
        # Explicit: @SpringBootTest switches metric exporters off unless they are enabled by name
        enabled: true
  metrics:
    tags:
      # Label used by monitoring/grafana/dashboards/hadoop_explorer_overview.json ($app)
      app: hdfs
    distribution:
      slo:
        http.server.requests: 50ms,100ms,250ms,500ms,1s,2s,5s,10s,30s
```

Комментарий над блоком (про probes) оставить без изменений.

- [ ] **Step 8: Оборачивать клиенты в ClusterRegistry**

В `backend/hdfs/src/main/java/org/apache/hadoop/explorer/hdfs/service/ClusterRegistry.java`:

Добавить импорты:

```java
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.hadoop.explorer.hdfs.client.MeteredHdfsClient;
```

Заменить поле `properties` и конструктор:

```java
    private final HdfsProperties properties;
    private final MeterRegistry meterRegistry;
    private final ConcurrentMap<String, ClusterConfig> clusterConfigs = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, HdfsFileSystemClient> clients = new ConcurrentHashMap<>();

    public ClusterRegistry(HdfsProperties properties, MeterRegistry meterRegistry) {
        this.properties = properties;
        this.meterRegistry = meterRegistry;
    }
```

Заменить метод `getClient`:

```java
    public HdfsFileSystemClient getClient(String clusterId) {
        ClusterConfig config = getClusterOrThrow(clusterId);
        return clients.computeIfAbsent(clusterId, id -> {
            HdfsFileSystemClient client;
            if (config.isMockStorage()) {
                log.info("Creating MockHdfsClient for cluster {}", id);
                client = new MockHdfsClient();
            } else {
                log.info("Creating NativeHdfsClient for cluster {}", id);
                client = new NativeHdfsClient(config);
            }
            return new MeteredHdfsClient(client, meterRegistry, id);
        });
    }
```

`ClusterRegistry` создается только Spring-ом (`./scripts/java-index-query.sh new ClusterRegistry` — совпадений нет), правки тестов не нужны.

- [ ] **Step 9: Сохранить быстрый путь предпросмотра ORC/Parquet**

`FilePreviewService.preview` проверяет `client instanceof NativeHdfsClient` (строка 54); после обертки проверка всегда ложна, и ORC/Parquet на боевом кластере начали бы читаться потоком целиком. В `backend/hdfs/src/main/java/org/apache/hadoop/explorer/hdfs/service/FilePreviewService.java`:

Добавить импорт рядом с `import org.apache.hadoop.explorer.hdfs.client.NativeHdfsClient;`:

```java
import org.apache.hadoop.explorer.hdfs.client.MeteredHdfsClient;
```

Заменить:

```java
        if (isOrc || isParquet) {
            if (client instanceof NativeHdfsClient nativeClient) {
```

на:

```java
        if (isOrc || isParquet) {
            // ClusterRegistry wraps every client in MeteredHdfsClient; the columnar fast path needs the native one
            HdfsFileSystemClient target = client instanceof MeteredHdfsClient metered ? metered.delegate() : client;
            if (target instanceof NativeHdfsClient nativeClient) {
```

- [ ] **Step 10: Запустить тесты HDFS**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/hdfs -am -Dtest='MeteredHdfsClientTest,HdfsIntegrationTest,FilePreviewServiceTest,MockHdfsClientTest,ClusterAclServiceTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, ни одного Failure/Error.

Если `prometheusEndpointIsPublicAndExposesHttpAndHdfsMetrics` падает только на `http_server_requests_active_seconds_active_count`, выведите фактические имена (`mockMvc.perform(get("/actuator/prometheus")).andDo(print())`) и поправьте строку в тесте и в Task 6 (панель 4 дашборда обзора) на фактическое имя LongTaskTimer `http.server.requests.active`.

- [ ] **Step 11: Обновить документацию HDFS**

В `docs/hdfs-admin-guide.md` строку 34:

```markdown
- Метрики Spring Boot: `GET /actuator/prometheus` (при включенном Actuator).
```

заменить на:

```markdown
- Метрики Prometheus: `GET /actuator/prometheus`, см. [5.1](#51-метрики-prometheus-get-actuatorprometheus).
```

Раздел 5.1 (заголовок и абзац, строки 522-523) заменить на:

````markdown
### 5.1 Метрики Prometheus (`GET /actuator/prometheus`)
Сервис отдает метрики в текстовом формате Prometheus на `GET /actuator/prometheus` (порт приложения, в контейнере `8000`, в демо-стенде `http://localhost:8002`). Эндпоинт открыт без аутентификации; остальные эндпоинты Actuator, кроме `/actuator/health`, по HTTP не опубликованы, а при публикации требуют роли ADMIN (`common-security-starter`). `GET /metrics` возвращает 404.

| Метрика | Тип | Лейблы | Что считает |
|---|---|---|---|
| `http_server_requests_seconds` (`_count`, `_sum`, `_max`, `_bucket`) | Timer | `app="hdfs"`, `method`, `uri`, `status`, `outcome`, `exception`, `le` | Входящие HTTP-запросы; `uri` — шаблон маршрута Spring MVC; бакеты 50 мс – 30 с |
| `http_server_requests_active_seconds_active_count` | LongTaskTimer | `app="hdfs"`, `method`, `uri` | HTTP-запросы в обработке на момент опроса |
| `hdfs_operations_total` | Counter | `app`, `cluster`, `operation`, `status` | Вызовы клиента HDFS. `operation`: `list_status`, `get_file_status`, `open`, `create`, `mkdirs`, `rename`, `delete`. `status`: `success` или `failed` (вызов завершился исключением) |
| `hdfs_bytes_transferred_total` | Counter | `app`, `cluster`, `direction` | `download` — байты, прочитанные из HDFS (скачивание, предпросмотр, источник межкластерного копирования); `upload` — байты, записанные в HDFS (загрузка, распаковка архива, приемник копирования) |

Кроме них публикуются стандартные метрики Spring Boot Actuator (`jvm_*`, `process_*`, `system_*` и др.).

Ограничение: предпросмотр ORC и Parquet на кластере с `NativeHdfsClient` читает файл через `FileSystem` напрямую (`FilePreviewService.preview`) и в `hdfs_operations_total` и `hdfs_bytes_transferred_total` не попадает.

Проверка на демо-стенде:

```bash
curl -s http://localhost:8002/actuator/prometheus | grep '^hdfs_operations_total'
```

После открытия каталога в интерфейсе в выводе есть строка вида `hdfs_operations_total{app="hdfs",cluster="<cluster_id>",operation="list_status",status="success"} 1.0`, где `<cluster_id>` — идентификатор кластера из `hadoop.hdfs.clusters`.

Сбор метрик Prometheus и дашборд `hdfs_explorer_operations.json` описаны в [CONFIGURATION.md, раздел 10](CONFIGURATION.md#10-мониторинг-prometheus-и-дашборды-grafana).
````

В `backend/hdfs/README.md` после строки 114 (`| GET | /health / /healthz / /actuator/health | ...`) добавить строку таблицы:

```markdown
| `GET` | `/actuator/prometheus` | Метрики Prometheus (HTTP, операции и трафик HDFS) | Публичный |
```

- [ ] **Step 12: Прогнать все тесты HDFS**

Run: `make test-hdfs`
Expected: `BUILD SUCCESS`.

- [ ] **Step 13: Commit (только по команде пользователя)**

```bash
git add backend/hdfs/pom.xml backend/hdfs/src/main/resources/application.yml \
  backend/hdfs/src/main/java/org/apache/hadoop/explorer/hdfs/client/MeteredHdfsClient.java \
  backend/hdfs/src/main/java/org/apache/hadoop/explorer/hdfs/service/ClusterRegistry.java \
  backend/hdfs/src/main/java/org/apache/hadoop/explorer/hdfs/service/FilePreviewService.java \
  backend/hdfs/src/test/java/org/apache/hadoop/explorer/hdfs/client/MeteredHdfsClientTest.java \
  backend/hdfs/src/test/java/org/apache/hadoop/explorer/hdfs/HdfsIntegrationTest.java \
  docs/hdfs-admin-guide.md backend/hdfs/README.md
git commit -m "feat(hdfs): export Prometheus metrics for HTTP and HDFS file operations"
```

---

### Task 3: YARN Explorer — реестр Prometheus и счетчик Change Request

**Files:**
- Modify: `backend/yarn/pom.xml:48-51` (после `spring-boot-starter-actuator`)
- Modify: `backend/yarn/src/main/resources/application.yml:68-72`
- Modify: `backend/yarn/src/test/resources/application.yml:124-130` (этот файл заменяет основной в тестах целиком)
- Create: `backend/yarn/src/main/java/org/apache/hadoop/explorer/yarn/service/ChangeRequestMetrics.java`
- Modify: `backend/yarn/src/main/java/org/apache/hadoop/explorer/yarn/service/ChangeRequestService.java:30-57,113,237,260,286`
- Create: `backend/yarn/src/test/java/org/apache/hadoop/explorer/yarn/service/ChangeRequestMetricsTest.java`
- Modify: `backend/yarn/src/test/java/org/apache/hadoop/explorer/yarn/YarnIntegrationTest.java`
- Modify: `docs/yarn-admin-guide.md:32,594-595`, `backend/yarn/README.md:77`

**Interfaces:**
- Consumes: Task 1 — анонимный доступ к `/actuator/prometheus`.
- Produces:
  - `@Component public class ChangeRequestMetrics` с методом `void recordTransition(String clusterId, ChangeRequestStatus status)` и константой `CHANGE_REQUESTS_METRIC = "yarn.change.requests"`.
  - Серия `yarn_change_requests_total{app="yarn",cluster,status}` (`status`: `SUBMITTED`, `APPROVED`, `REJECTED`, `CANCELLED`) — ее читает панель 2 `yarn_explorer_queues.json` (Task 6).
  - `http_server_requests_seconds_*{app="yarn"}` — для новой панели задержки API (Task 6).

- [ ] **Step 1: Написать падающий unit-тест**

Создать `backend/yarn/src/test/java/org/apache/hadoop/explorer/yarn/service/ChangeRequestMetricsTest.java`:

```java
package org.apache.hadoop.explorer.yarn.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.hadoop.explorer.yarn.entity.ChangeRequestStatus;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import static org.junit.jupiter.api.Assertions.assertEquals;

@DisplayName("Счетчик переходов Change Request для Prometheus")
class ChangeRequestMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final ChangeRequestMetrics metrics = new ChangeRequestMetrics(registry);

    @AfterEach
    void clearSynchronization() {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.clearSynchronization();
        }
    }

    @Test
    @DisplayName("Вне транзакции переход считается сразу")
    void countsTransitionImmediatelyOutsideTransaction() {
        metrics.recordTransition("prod-yarn", ChangeRequestStatus.SUBMITTED);

        assertEquals(1.0, count("prod-yarn", "SUBMITTED"));
    }

    @Test
    @DisplayName("В транзакции переход считается только после коммита")
    void countsTransitionOnlyAfterCommit() {
        TransactionSynchronizationManager.initSynchronization();

        metrics.recordTransition("prod-yarn", ChangeRequestStatus.APPROVED);
        assertEquals(0.0, count("prod-yarn", "APPROVED"));

        TransactionSynchronizationManager.getSynchronizations().forEach(TransactionSynchronization::afterCommit);
        assertEquals(1.0, count("prod-yarn", "APPROVED"));
    }

    @Test
    @DisplayName("Откаченный переход не считается")
    void doesNotCountRolledBackTransition() {
        TransactionSynchronizationManager.initSynchronization();

        metrics.recordTransition("prod-yarn", ChangeRequestStatus.REJECTED);
        TransactionSynchronizationManager.getSynchronizations()
                .forEach(s -> s.afterCompletion(TransactionSynchronization.STATUS_ROLLED_BACK));

        assertEquals(0.0, count("prod-yarn", "REJECTED"));
    }

    private double count(String cluster, String status) {
        Counter counter = registry.find(ChangeRequestMetrics.CHANGE_REQUESTS_METRIC)
                .tags("cluster", cluster, "status", status)
                .counter();
        return counter == null ? 0.0 : counter.count();
    }
}
```

- [ ] **Step 2: Запустить тест и убедиться, что он падает**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/yarn -am -Dtest=ChangeRequestMetricsTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL, `COMPILATION ERROR ... cannot find symbol ... class ChangeRequestMetrics`.

- [ ] **Step 3: Реализовать ChangeRequestMetrics**

Создать `backend/yarn/src/main/java/org/apache/hadoop/explorer/yarn/service/ChangeRequestMetrics.java`:

```java
package org.apache.hadoop.explorer.yarn.service;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.hadoop.explorer.yarn.entity.ChangeRequestStatus;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Counts change request status transitions for Prometheus (yarn_change_requests_total).
 * Inside a transaction the counter moves only after commit, so a rolled back transition is not counted.
 */
@Component
public class ChangeRequestMetrics {

    public static final String CHANGE_REQUESTS_METRIC = "yarn.change.requests";

    private final MeterRegistry registry;

    public ChangeRequestMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    public void recordTransition(String clusterId, ChangeRequestStatus status) {
        Counter counter = Counter.builder(CHANGE_REQUESTS_METRIC)
                .description("Change request status transitions")
                .tag("cluster", clusterId)
                .tag("status", status.name())
                .register(registry);

        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    counter.increment();
                }
            });
        } else {
            counter.increment();
        }
    }
}
```

- [ ] **Step 4: Запустить unit-тест и убедиться, что он проходит**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/yarn -am -Dtest=ChangeRequestMetricsTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS (`Tests run: 3, Failures: 0, Errors: 0`).

- [ ] **Step 5: Написать падающие интеграционные проверки**

В `backend/yarn/src/test/java/org/apache/hadoop/explorer/yarn/YarnIntegrationTest.java` сразу после метода `probeEndpointsUsedByHelmChartAreServedWithoutAuth()` вставить:

```java
    @Test
    @DisplayName("Эндпоинт /actuator/prometheus публичен и размечен app=yarn")
    void prometheusEndpointIsPublicAndTaggedWithApp() throws Exception {
        mockMvc.perform(get("/healthz"))
                .andExpect(status().isOk());

        mockMvc.perform(get("/actuator/prometheus"))
                .andExpect(status().isOk())
                .andExpect(content().string(containsString("http_server_requests_seconds_count{app=\"yarn\"")))
                .andExpect(content().string(containsString("uri=\"/healthz\"")))
                .andExpect(content().string(containsString("http_server_requests_seconds_bucket{app=\"yarn\"")));
    }
```

В методе `testChangeRequestFullLifecycle()` после блока одобрения, который заканчивается строками:

```java
                .andExpect(jsonPath("$.reviewer").value("admin_user"))
                .andExpect(jsonPath("$.xml_content").exists());
```

вставить:

```java

        // 4a. Переходы заявки видны в Prometheus (счетчик растет после коммита транзакции)
        mockMvc.perform(get("/actuator/prometheus"))
                .andExpect(status().isOk())
                .andExpect(content().string(containsString(
                        "yarn_change_requests_total{app=\"yarn\",cluster=\"prod-yarn\",status=\"SUBMITTED\"}")))
                .andExpect(content().string(containsString(
                        "yarn_change_requests_total{app=\"yarn\",cluster=\"prod-yarn\",status=\"APPROVED\"}")));
```

Импорты `org.hamcrest.Matchers.*` и `MockMvcResultMatchers.*` уже есть (строки 21-24).

- [ ] **Step 6: Запустить интеграционные тесты и убедиться, что они падают**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/yarn -am -Dtest=YarnIntegrationTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL в `prometheusEndpointIsPublicAndTaggedWithApp` и `testChangeRequestFullLifecycle`: `Status expected:<200> but was:<404>`.

- [ ] **Step 7: Подключить реестр Prometheus**

В `backend/yarn/pom.xml` сразу после зависимости `spring-boot-starter-actuator` (строки 48-51) вставить:

```xml
        <dependency>
            <groupId>io.micrometer</groupId>
            <artifactId>micrometer-registry-prometheus</artifactId>
        </dependency>
```

И в `backend/yarn/src/main/resources/application.yml`, и в `backend/yarn/src/test/resources/application.yml` заменить завершающий блок:

```yaml
management:
  endpoint:
    health:
      probes:
        enabled: true
```

на:

```yaml
management:
  endpoint:
    health:
      probes:
        enabled: true
  endpoints:
    web:
      exposure:
        # /actuator/prometheus is public (common-security-starter); nothing else beyond health
        include: health,prometheus
  prometheus:
    metrics:
      export:
        # Explicit: @SpringBootTest switches metric exporters off unless they are enabled by name
        enabled: true
  metrics:
    tags:
      # Label used by monitoring/grafana/dashboards/hadoop_explorer_overview.json ($app)
      app: yarn
    distribution:
      slo:
        http.server.requests: 50ms,100ms,250ms,500ms,1s,2s,5s,10s,30s
```

Комментарии над блоками в обоих файлах оставить; комментарий в тестовом файле («Same as src/main/resources/application.yml ... ») остается верным.

- [ ] **Step 8: Считать переходы в ChangeRequestService**

В `backend/yarn/src/main/java/org/apache/hadoop/explorer/yarn/service/ChangeRequestService.java` заменить поля и конструктор (строки 30-57):

```java
    private final ChangeRequestRepository repository;
    private final YarnProperties yarnProperties;
    private final YarnClientFactory yarnClientFactory;
    private final CapacitySchedulerService schedulerService;
    private final CapacitySchedulerPatchService patchService;
    private final AwxClientService awxClientService;
    private final RoleResolver roleResolver;
    private final ObjectMapper objectMapper;
    private final ChangeRequestMetrics changeRequestMetrics;

    public ChangeRequestService(
            ChangeRequestRepository repository,
            YarnProperties yarnProperties,
            YarnClientFactory yarnClientFactory,
            CapacitySchedulerService schedulerService,
            CapacitySchedulerPatchService patchService,
            AwxClientService awxClientService,
            RoleResolver roleResolver,
            ObjectMapper objectMapper,
            ChangeRequestMetrics changeRequestMetrics
    ) {
        this.repository = repository;
        this.yarnProperties = yarnProperties;
        this.yarnClientFactory = yarnClientFactory;
        this.schedulerService = schedulerService;
        this.patchService = patchService;
        this.awxClientService = awxClientService;
        this.roleResolver = roleResolver;
        this.objectMapper = objectMapper;
        this.changeRequestMetrics = changeRequestMetrics;
    }
```

Добавить вызов после каждого из четырех сохранений (якорь — строка лога сразу под `save`):

```java
        ChangeRequestEntity saved = repository.save(entity);
        changeRequestMetrics.recordTransition(saved.getClusterId(), ChangeRequestStatus.SUBMITTED);
        log.info("Создана заявка на изменение #{} для кластера '{}' пользователем '{}'", saved.getId(), cluster.getId(), user.username());
```

```java
        ChangeRequestEntity saved = repository.save(entity);
        changeRequestMetrics.recordTransition(saved.getClusterId(), ChangeRequestStatus.APPROVED);
        log.info("Заявка #{} одобрена администратором '{}'", saved.getId(), user.username());
```

```java
        ChangeRequestEntity saved = repository.save(entity);
        changeRequestMetrics.recordTransition(saved.getClusterId(), ChangeRequestStatus.REJECTED);
        log.info("Заявка #{} отклонена администратором '{}'", saved.getId(), user.username());
```

```java
        ChangeRequestEntity saved = repository.save(entity);
        changeRequestMetrics.recordTransition(saved.getClusterId(), ChangeRequestStatus.CANCELLED);
        log.info("Заявка #{} отозвана пользователем '{}'", saved.getId(), user.username());
```

Все четыре метода помечены `@Transactional`, поэтому счетчик растет после коммита. `new ChangeRequestService(` в коде и тестах не встречается — правок вызовов конструктора нет.

- [ ] **Step 9: Запустить тесты YARN и убедиться, что они проходят**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/yarn -am -Dtest='ChangeRequestMetricsTest,YarnIntegrationTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, ни одного Failure/Error.

- [ ] **Step 10: Обновить документацию YARN**

В `docs/yarn-admin-guide.md` строку 32:

```markdown
- Метрики Prometheus сервис не экспортирует, см. [5.1](#51-метрики-prometheus).
```

заменить на:

```markdown
- Метрики Prometheus: `GET /actuator/prometheus`, см. [5.1](#51-метрики-prometheus-get-actuatorprometheus).
```

Раздел 5.1 (строки 594-595) заменить на:

````markdown
### 5.1 Метрики Prometheus (`GET /actuator/prometheus`)
Сервис отдает метрики в текстовом формате Prometheus на `GET /actuator/prometheus` (порт приложения, в контейнере `8000`, в демо-стенде `http://localhost:8001`). Эндпоинт открыт без аутентификации; остальные эндпоинты Actuator, кроме `/actuator/health`, по HTTP не опубликованы, а при публикации требуют роли ADMIN (`common-security-starter`). `GET /metrics` возвращает 404.

| Метрика | Тип | Лейблы | Что считает |
|---|---|---|---|
| `http_server_requests_seconds` (`_count`, `_sum`, `_max`, `_bucket`) | Timer | `app="yarn"`, `method`, `uri`, `status`, `outcome`, `exception`, `le` | Входящие HTTP-запросы; `uri` — шаблон маршрута Spring MVC; бакеты 50 мс – 30 с |
| `http_server_requests_active_seconds_active_count` | LongTaskTimer | `app="yarn"`, `method`, `uri` | HTTP-запросы в обработке на момент опроса |
| `yarn_change_requests_total` | Counter | `app`, `cluster`, `status` | Переходы заявок Change Request: `SUBMITTED` (создание), `APPROVED`, `REJECTED`, `CANCELLED`. Счетчик растет после коммита транзакции; переход, откаченный ошибкой, не учитывается. Развертывание через AWX в счетчик не входит |

Утилизацию очередей Capacity Scheduler сервис в метрики не выводит: ResourceManager опрашивается только по запросу пользователя. Для очередей используйте метрики самого ResourceManager.

Проверка на демо-стенде:

```bash
curl -s http://localhost:8001/actuator/prometheus | grep '^yarn_change_requests_total'
```

После создания заявки в выводе есть строка `yarn_change_requests_total{app="yarn",cluster="<cluster_id>",status="SUBMITTED"} 1.0`, где `<cluster_id>` — идентификатор кластера из `yarn.clusters`.

Сбор метрик Prometheus и дашборд `yarn_explorer_queues.json` описаны в [CONFIGURATION.md, раздел 10](CONFIGURATION.md#10-мониторинг-prometheus-и-дашборды-grafana).
````

В `backend/yarn/README.md` строку 77:

```markdown
| `GET` | `/metrics` / `/actuator/prometheus` | Экспорт Prometheus метрик и Circuit Breaker | Публичный |
```

заменить на:

```markdown
| `GET` | `/actuator/prometheus` | Метрики Prometheus (HTTP, переходы Change Request) | Публичный |
```

- [ ] **Step 11: Прогнать все тесты YARN**

Run: `make test-yarn`
Expected: `BUILD SUCCESS`.

- [ ] **Step 12: Commit (только по команде пользователя)**

```bash
git add backend/yarn/pom.xml backend/yarn/src/main/resources/application.yml \
  backend/yarn/src/test/resources/application.yml \
  backend/yarn/src/main/java/org/apache/hadoop/explorer/yarn/service/ChangeRequestMetrics.java \
  backend/yarn/src/main/java/org/apache/hadoop/explorer/yarn/service/ChangeRequestService.java \
  backend/yarn/src/test/java/org/apache/hadoop/explorer/yarn/service/ChangeRequestMetricsTest.java \
  backend/yarn/src/test/java/org/apache/hadoop/explorer/yarn/YarnIntegrationTest.java \
  docs/yarn-admin-guide.md backend/yarn/README.md
git commit -m "feat(yarn): export Prometheus metrics for HTTP and change request transitions"
```

---

### Task 4: SQL Explorer — реестр Prometheus и длительность запросов

**Files:**
- Modify: `backend/sql/pom.xml:47-50`
- Modify: `backend/sql/src/main/resources/application.yml:96-100`
- Create: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/SqlQueryMetrics.java`
- Modify: `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/QueryManagerService.java:30-66,89-161`
- Create: `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/SqlQueryMetricsTest.java`
- Modify: `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/SqlIntegrationTest.java`
- Modify: `docs/sql-admin-guide.md:30,473-474`

**Interfaces:**
- Consumes: Task 1 — анонимный доступ к `/actuator/prometheus`.
- Produces:
  - `@Component public class SqlQueryMetrics` с методом `void recordQuery(SqlProperties.ClusterConfig cluster, String status, long durationNanos)` и константой `QUERY_DURATION_METRIC = "sql.query.duration"`.
  - Серии `sql_query_duration_seconds_count|_sum|_max|_bucket{app="sql",cluster,engine,status}` (`engine` — `ClusterConfig.type` в нижнем регистре; `status`: `FINISHED`, `CANCELLED`, `FAILED`). Панели 3 и 4 `spark_sql_explorer_analytics.json` (Task 6).

- [ ] **Step 1: Написать падающий unit-тест**

Создать `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/SqlQueryMetricsTest.java`:

```java
package org.apache.hadoop.explorer.sql.service;

import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.hadoop.explorer.sql.config.SqlProperties;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class SqlQueryMetricsTest {

    @Test
    void recordsDurationPerClusterEngineAndStatus() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        SqlQueryMetrics metrics = new SqlQueryMetrics(registry);
        SqlProperties.ClusterConfig cluster = new SqlProperties.ClusterConfig();
        cluster.setId("trino-prod");
        cluster.setType("Trino");

        metrics.recordQuery(cluster, "FINISHED", TimeUnit.MILLISECONDS.toNanos(250));

        Timer timer = registry.find(SqlQueryMetrics.QUERY_DURATION_METRIC)
                .tags("cluster", "trino-prod", "engine", "trino", "status", "FINISHED")
                .timer();
        assertNotNull(timer);
        assertEquals(1, timer.count());
        assertEquals(250.0, timer.totalTime(TimeUnit.MILLISECONDS), 0.001);
    }
}
```

- [ ] **Step 2: Запустить тест и убедиться, что он падает**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=SqlQueryMetricsTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL, `COMPILATION ERROR ... cannot find symbol ... class SqlQueryMetrics`.

- [ ] **Step 3: Реализовать SqlQueryMetrics**

Создать `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/SqlQueryMetrics.java`:

```java
package org.apache.hadoop.explorer.sql.service;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.hadoop.explorer.sql.config.SqlProperties;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

/**
 * Records SQL query execution time for Prometheus (sql_query_duration_seconds).
 * Metric names match monitoring/grafana/dashboards/spark_sql_explorer_analytics.json.
 */
@Component
public class SqlQueryMetrics {

    public static final String QUERY_DURATION_METRIC = "sql.query.duration";

    private static final Duration[] BUCKETS = {
            Duration.ofMillis(100), Duration.ofMillis(500), Duration.ofSeconds(1), Duration.ofSeconds(5),
            Duration.ofSeconds(10), Duration.ofSeconds(30), Duration.ofMinutes(1), Duration.ofMinutes(5)
    };

    private final MeterRegistry registry;

    public SqlQueryMetrics(MeterRegistry registry) {
        this.registry = registry;
    }

    /**
     * @param status terminal status written to query history: FINISHED, CANCELLED or FAILED
     */
    public void recordQuery(SqlProperties.ClusterConfig cluster, String status, long durationNanos) {
        Timer.builder(QUERY_DURATION_METRIC)
                .description("SQL query execution time from start to a terminal status")
                .tag("cluster", cluster.getId())
                .tag("engine", cluster.getType().toLowerCase(Locale.ROOT))
                .tag("status", status)
                .serviceLevelObjectives(BUCKETS)
                .register(registry)
                .record(durationNanos, TimeUnit.NANOSECONDS);
    }
}
```

- [ ] **Step 4: Запустить unit-тест и убедиться, что он проходит**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=SqlQueryMetricsTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS (`Tests run: 1, Failures: 0, Errors: 0`).

- [ ] **Step 5: Написать падающий интеграционный тест**

В `backend/sql/src/test/java/org/apache/hadoop/explorer/sql/SqlIntegrationTest.java`:

Добавить импорт:

```java
import static org.junit.jupiter.api.Assertions.assertTrue;
```

Перед закрывающей скобкой класса добавить тест и хелпер:

```java
    @Test
    @WithMockUser(username = "analyst", roles = {"USER"})
    void prometheusEndpointExposesHttpAndQueryMetrics() throws Exception {
        ExecuteQueryRequest req = new ExecuteQueryRequest("trino-prod", "SELECT * FROM tpch.sf1.customer LIMIT 10");
        mockMvc.perform(post("/api/v1/queries/execute")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isOk());

        // The query runs on an executor thread; wait until its terminal status is recorded
        String body = scrapeUntilContains(
                "sql_query_duration_seconds_count{app=\"sql\",cluster=\"trino-prod\",engine=\"trino\",status=\"FINISHED\"}");

        assertTrue(body.contains("sql_query_duration_seconds_bucket{app=\"sql\",cluster=\"trino-prod\""),
                "Query duration histogram buckets must be exported");
        assertTrue(body.contains("http_server_requests_seconds_count{app=\"sql\""),
                "HTTP server metrics must carry app=sql");
    }

    private String scrapeUntilContains(String series) throws Exception {
        String body = "";
        for (int attempt = 0; attempt < 50; attempt++) {
            body = mockMvc.perform(get("/actuator/prometheus"))
                    .andExpect(status().isOk())
                    .andReturn().getResponse().getContentAsString();
            if (body.contains(series)) {
                return body;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Series not found in /actuator/prometheus after 5 s: " + series + "\n" + body);
    }
```

- [ ] **Step 6: Запустить тест и убедиться, что он падает**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest=SqlIntegrationTest#prometheusEndpointExposesHttpAndQueryMetrics -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL, `Status expected:<200> but was:<404>`.

- [ ] **Step 7: Подключить реестр Prometheus**

В `backend/sql/pom.xml` сразу после `spring-boot-starter-actuator` (строки 47-50) вставить:

```xml
        <dependency>
            <groupId>io.micrometer</groupId>
            <artifactId>micrometer-registry-prometheus</artifactId>
        </dependency>
```

В `backend/sql/src/main/resources/application.yml` заменить завершающий блок:

```yaml
management:
  endpoint:
    health:
      probes:
        enabled: true
```

на:

```yaml
management:
  endpoint:
    health:
      probes:
        enabled: true
  endpoints:
    web:
      exposure:
        # /actuator/prometheus is public (common-security-starter); nothing else beyond health
        include: health,prometheus
  prometheus:
    metrics:
      export:
        # Explicit: @SpringBootTest switches metric exporters off unless they are enabled by name
        enabled: true
  metrics:
    tags:
      # Label used by monitoring/grafana/dashboards/hadoop_explorer_overview.json ($app)
      app: sql
    distribution:
      slo:
        http.server.requests: 50ms,100ms,250ms,500ms,1s,2s,5s,10s,30s
```

- [ ] **Step 8: Записывать длительность в QueryManagerService**

В `backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/QueryManagerService.java`:

Добавить поле после `private final ObjectMapper objectMapper;`:

```java
    private final SqlQueryMetrics queryMetrics;
```

Заменить конструктор:

```java
    public QueryManagerService(
            QueryHistoryRepository historyRepository,
            ClusterService clusterService,
            SqlProperties sqlProperties,
            ObjectMapper objectMapper,
            SqlQueryMetrics queryMetrics
    ) {
        this.historyRepository = historyRepository;
        this.clusterService = clusterService;
        this.sqlProperties = sqlProperties;
        this.objectMapper = objectMapper;
        this.queryMetrics = queryMetrics;
    }
```

В `runQueryTask` перед `try {` (строка 96) добавить:

```java
        long startNanos = System.nanoTime();
```

В ветке отмены заменить:

```java
                updateStatus(queryId, "CANCELLED", null, Instant.now(), result.executionTimeMs(), result.totalRows(), 0.0);
                notifyUser(username, Map.of("type", "QUERY_CANCELLED", "query_id", queryId));
```

на:

```java
                updateStatus(queryId, "CANCELLED", null, Instant.now(), result.executionTimeMs(), result.totalRows(), 0.0);
                queryMetrics.recordQuery(cluster, "CANCELLED", System.nanoTime() - startNanos);
                notifyUser(username, Map.of("type", "QUERY_CANCELLED", "query_id", queryId));
```

В успешной ветке заменить:

```java
            notifyUser(username, Map.of(
                    "type", "QUERY_FINISHED",
```

на:

```java
            queryMetrics.recordQuery(cluster, "FINISHED", System.nanoTime() - startNanos);
            notifyUser(username, Map.of(
                    "type", "QUERY_FINISHED",
```

В блоке `catch` заменить:

```java
            broadcastQueryEvent(queryId, Map.of("type", "error", "message", e.getMessage()));
```

на:

```java
            queryMetrics.recordQuery(cluster, "FAILED", System.nanoTime() - startNanos);
            broadcastQueryEvent(queryId, Map.of("type", "error", "message", e.getMessage()));
```

Запись стоит перед `broadcastQueryEvent`: `Map.of` бросает NPE, если у исключения нет сообщения, и метрика иначе потерялась бы. `new QueryManagerService(` в коде и тестах не встречается.

- [ ] **Step 9: Запустить тесты SQL и убедиться, что они проходят**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/sql -am -Dtest='SqlQueryMetricsTest,SqlIntegrationTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, ни одного Failure/Error.

- [ ] **Step 10: Обновить документацию SQL**

В `docs/sql-admin-guide.md` строку 30:

```markdown
- Метрики Prometheus сервис не экспортирует, см. [5.1](#51-метрики-prometheus-get-metrics).
```

заменить на:

```markdown
- Метрики Prometheus: `GET /actuator/prometheus`, см. [5.1](#51-метрики-prometheus-get-actuatorprometheus).
```

Раздел 5.1 (строки 473-474) заменить на:

````markdown
### 5.1 Метрики Prometheus (`GET /actuator/prometheus`)
Сервис отдает метрики в текстовом формате Prometheus на `GET /actuator/prometheus` (порт приложения, в контейнере и в демо-стенде `8003`). Эндпоинт открыт без аутентификации; остальные эндпоинты Actuator, кроме `/actuator/health`, по HTTP не опубликованы, а при публикации требуют роли ADMIN (`common-security-starter`). `GET /metrics` возвращает 404.

| Метрика | Тип | Лейблы | Что считает |
|---|---|---|---|
| `http_server_requests_seconds` (`_count`, `_sum`, `_max`, `_bucket`) | Timer | `app="sql"`, `method`, `uri`, `status`, `outcome`, `exception`, `le` | Входящие HTTP-запросы; `uri` — шаблон маршрута Spring MVC; бакеты 50 мс – 30 с |
| `http_server_requests_active_seconds_active_count` | LongTaskTimer | `app="sql"`, `method`, `uri` | HTTP-запросы в обработке на момент опроса |
| `sql_query_duration_seconds` (`_count`, `_sum`, `_max`, `_bucket`) | Timer | `app`, `cluster`, `engine`, `status`, `le` | Время выполнения SQL-запроса от старта задачи до конечного статуса. `engine` — значение `type` кластера (`trino`, `hive`, `mock`) в нижнем регистре, в том числе для кластера с `mock-storage: true`. `status`: `FINISHED`, `CANCELLED`, `FAILED`. Бакеты 0,1 с – 5 мин |

Тексты запросов и имена пользователей в лейблы не попадают.

Проверка на демо-стенде:

```bash
curl -s http://localhost:8003/actuator/prometheus | grep '^sql_query_duration_seconds_count'
```

После выполнения запроса в выводе есть строка `sql_query_duration_seconds_count{app="sql",cluster="<cluster_id>",engine="<type>",status="FINISHED"} 1.0`.

Сбор метрик Prometheus и дашборд `spark_sql_explorer_analytics.json` описаны в [CONFIGURATION.md, раздел 10](CONFIGURATION.md#10-мониторинг-prometheus-и-дашборды-grafana).
````

- [ ] **Step 11: Прогнать все тесты SQL**

Run: `make test-sql`
Expected: `BUILD SUCCESS`.

- [ ] **Step 12: Commit (только по команде пользователя)**

```bash
git add backend/sql/pom.xml backend/sql/src/main/resources/application.yml \
  backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/SqlQueryMetrics.java \
  backend/sql/src/main/java/org/apache/hadoop/explorer/sql/service/QueryManagerService.java \
  backend/sql/src/test/java/org/apache/hadoop/explorer/sql/service/SqlQueryMetricsTest.java \
  backend/sql/src/test/java/org/apache/hadoop/explorer/sql/SqlIntegrationTest.java \
  docs/sql-admin-guide.md
git commit -m "feat(sql): export Prometheus metrics for HTTP and query duration"
```

---

### Task 5: Spark Explorer — реестр Prometheus, длительность инструкций и активные сессии

**Files:**
- Modify: `backend/spark/pom.xml:47-50`
- Modify: `backend/spark/src/main/resources/application.yml:110-114`
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/repository/SparkSessionRepository.java`
- Create: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/SparkMetrics.java`
- Modify: `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/SparkSessionManager.java:31-70,128-227`
- Create: `backend/spark/src/test/java/org/apache/hadoop/explorer/spark/service/SparkMetricsTest.java`
- Modify: `backend/spark/src/test/java/org/apache/hadoop/explorer/spark/SparkIntegrationTest.java`
- Modify: `docs/spark-admin-guide.md:34,490-491`

**Interfaces:**
- Consumes: Task 1 — анонимный доступ к `/actuator/prometheus`.
- Produces:
  - `SparkSessionRepository.ActiveSessionCount` (проекция: `String getClusterId()`, `String getKind()`, `Long getSessions()`) и метод `List<ActiveSessionCount> countByClusterAndKindExcludingStatuses(List<String> statuses)`.
  - `@Component public class SparkMetrics` с методами `void recordStatement(String clusterId, String language, String status, long durationNanos)` и `@Scheduled void refreshActiveSessions()`, константами `STATEMENT_DURATION_METRIC = "spark.statement.duration"`, `ACTIVE_SESSIONS_METRIC = "spark.sessions.active"`, `FINISHED_SESSION_STATUSES = List.of("dead", "killed")`.
  - Серии `spark_statement_duration_seconds_count|_sum|_max|_bucket{app="spark",cluster,language,status}` и `spark_sessions_active{app="spark",cluster,kind}` — панели 1 и 2 `spark_sql_explorer_analytics.json` (Task 6).

- [ ] **Step 1: Написать падающий unit-тест**

Создать `backend/spark/src/test/java/org/apache/hadoop/explorer/spark/service/SparkMetricsTest.java`:

```java
package org.apache.hadoop.explorer.spark.service;

import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.hadoop.explorer.spark.repository.SparkSessionRepository;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class SparkMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final SparkSessionRepository repository = mock(SparkSessionRepository.class);
    private final SparkMetrics metrics = new SparkMetrics(registry, repository);

    @Test
    void recordsStatementDurationPerClusterLanguageAndStatus() {
        metrics.recordStatement("prod-analytics", "pyspark", "FINISHED", TimeUnit.SECONDS.toNanos(2));

        Timer timer = registry.find(SparkMetrics.STATEMENT_DURATION_METRIC)
                .tags("cluster", "prod-analytics", "language", "pyspark", "status", "FINISHED")
                .timer();
        assertNotNull(timer);
        assertEquals(1, timer.count());
        assertEquals(2.0, timer.totalTime(TimeUnit.SECONDS), 0.001);
    }

    @Test
    void refreshPublishesActiveSessionsAndDropsVanishedRows() {
        when(repository.countByClusterAndKindExcludingStatuses(SparkMetrics.FINISHED_SESSION_STATUSES))
                .thenReturn(List.of(count("prod-analytics", "pyspark", 2L)))
                .thenReturn(List.of());

        metrics.refreshActiveSessions();
        assertEquals(2.0, registry.get(SparkMetrics.ACTIVE_SESSIONS_METRIC)
                .tags("cluster", "prod-analytics", "kind", "pyspark")
                .gauge().value());

        metrics.refreshActiveSessions();
        assertNull(registry.find(SparkMetrics.ACTIVE_SESSIONS_METRIC)
                .tags("cluster", "prod-analytics", "kind", "pyspark")
                .gauge());
    }

    private static SparkSessionRepository.ActiveSessionCount count(String cluster, String kind, long sessions) {
        return new SparkSessionRepository.ActiveSessionCount() {
            @Override
            public String getClusterId() {
                return cluster;
            }

            @Override
            public String getKind() {
                return kind;
            }

            @Override
            public Long getSessions() {
                return sessions;
            }
        };
    }
}
```

- [ ] **Step 2: Запустить тест и убедиться, что он падает**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dtest=SparkMetricsTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL, `COMPILATION ERROR ... cannot find symbol ... class SparkMetrics` и `... ActiveSessionCount`.

- [ ] **Step 3: Добавить агрегирующий запрос в репозиторий**

Заменить `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/repository/SparkSessionRepository.java` целиком:

```java
package org.apache.hadoop.explorer.spark.repository;

import org.apache.hadoop.explorer.spark.model.SparkSessionRecord;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public interface SparkSessionRepository extends JpaRepository<SparkSessionRecord, String> {

    List<SparkSessionRecord> findByUsernameAndStatusNotInOrderByCreatedAtDesc(String username, List<String> statuses);

    List<SparkSessionRecord> findByUsernameOrderByCreatedAtDesc(String username);

    Optional<SparkSessionRecord> findByIdAndUsername(String id, String username);

    /** Number of sessions per cluster and kind, for the spark_sessions_active gauge. */
    interface ActiveSessionCount {
        String getClusterId();

        String getKind();

        Long getSessions();
    }

    @Query("select s.clusterId as clusterId, s.kind as kind, count(s) as sessions "
            + "from SparkSessionRecord s where s.status not in :statuses group by s.clusterId, s.kind")
    List<ActiveSessionCount> countByClusterAndKindExcludingStatuses(@Param("statuses") List<String> statuses);
}
```

- [ ] **Step 4: Реализовать SparkMetrics**

Создать `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/SparkMetrics.java`:

```java
package org.apache.hadoop.explorer.spark.service;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MultiGauge;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import org.apache.hadoop.explorer.spark.repository.SparkSessionRepository;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Spark Explorer metrics for Prometheus: statement duration and sessions that are still alive.
 * Metric names match monitoring/grafana/dashboards/spark_sql_explorer_analytics.json.
 */
@Component
public class SparkMetrics {

    public static final String STATEMENT_DURATION_METRIC = "spark.statement.duration";
    public static final String ACTIVE_SESSIONS_METRIC = "spark.sessions.active";

    /** Statuses SparkSessionManager treats as finished, see getActiveSessions(). */
    public static final List<String> FINISHED_SESSION_STATUSES = List.of("dead", "killed");

    private static final Duration[] BUCKETS = {
            Duration.ofMillis(100), Duration.ofMillis(500), Duration.ofSeconds(1), Duration.ofSeconds(5),
            Duration.ofSeconds(10), Duration.ofSeconds(30), Duration.ofMinutes(1), Duration.ofMinutes(5)
    };

    private final MeterRegistry registry;
    private final SparkSessionRepository sessionRepository;
    private final MultiGauge activeSessions;

    public SparkMetrics(MeterRegistry registry, SparkSessionRepository sessionRepository) {
        this.registry = registry;
        this.sessionRepository = sessionRepository;
        this.activeSessions = MultiGauge.builder(ACTIVE_SESSIONS_METRIC)
                .description("Spark sessions that are not dead or killed, refreshed every 30 s")
                .register(registry);
    }

    /**
     * @param status terminal status written to execution history: FINISHED, CANCELLED or FAILED
     */
    public void recordStatement(String clusterId, String language, String status, long durationNanos) {
        Timer.builder(STATEMENT_DURATION_METRIC)
                .description("Spark statement execution time from start to a terminal status")
                .tag("cluster", clusterId)
                .tag("language", language)
                .tag("status", status)
                .serviceLevelObjectives(BUCKETS)
                .register(registry)
                .record(durationNanos, TimeUnit.NANOSECONDS);
    }

    // One GROUP BY query every 30 s instead of a database query per Prometheus scrape
    @Scheduled(fixedDelay = 30_000)
    public void refreshActiveSessions() {
        List<MultiGauge.Row<?>> rows = new ArrayList<>();
        for (SparkSessionRepository.ActiveSessionCount count
                : sessionRepository.countByClusterAndKindExcludingStatuses(FINISHED_SESSION_STATUSES)) {
            rows.add(MultiGauge.Row.of(
                    Tags.of("cluster", count.getClusterId(), "kind", count.getKind()), count.getSessions()));
        }
        // overwrite=true removes series for cluster/kind pairs that no longer have sessions
        activeSessions.register(rows, true);
    }
}
```

`@EnableScheduling` уже стоит на `SparkExplorerApplication` (строка 12).

- [ ] **Step 5: Запустить unit-тест и убедиться, что он проходит**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dtest=SparkMetricsTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS (`Tests run: 2, Failures: 0, Errors: 0`).

- [ ] **Step 6: Написать падающий интеграционный тест**

В `backend/spark/src/test/java/org/apache/hadoop/explorer/spark/SparkIntegrationTest.java`:

Добавить импорты:

```java
import org.apache.hadoop.explorer.spark.service.SparkMetrics;

import static org.junit.jupiter.api.Assertions.assertTrue;
```

Добавить поле после `private ObjectMapper objectMapper;`:

```java
    @Autowired
    private SparkMetrics sparkMetrics;
```

Перед закрывающей скобкой класса добавить тест и хелпер:

```java
    @Test
    @WithMockUser(username = "data_engineer", roles = {"USER"})
    void prometheusEndpointExposesSessionAndStatementMetrics() throws Exception {
        CreateSessionRequest createReq = new CreateSessionRequest(
                "prod-analytics", "spark-3.5.1", "hive-prod", "root.analytics", "small", "pyspark", "py310",
                null, null, List.of(), List.of(), List.of(), Map.of()
        );
        MvcResult sessResult = mockMvc.perform(post("/api/v1/sessions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(createReq)))
                .andExpect(status().isOk())
                .andReturn();
        String sessionId = objectMapper.readValue(sessResult.getResponse().getContentAsString(), SessionResponse.class).id();

        ExecuteCodeRequest codeReq = new ExecuteCodeRequest(sessionId, "df = spark.table('customers')\ndf.show()", "pyspark");
        mockMvc.perform(post("/api/v1/statements/execute")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(codeReq)))
                .andExpect(status().isOk());

        // The statement runs on an executor thread; wait until its terminal status is recorded
        scrapeUntilContains(
                "spark_statement_duration_seconds_count{app=\"spark\",cluster=\"prod-analytics\",language=\"pyspark\",status=\"FINISHED\"}");

        // The gauge is refreshed every 30 s by the scheduler; refresh now instead of waiting
        sparkMetrics.refreshActiveSessions();
        String body = scrapeUntilContains("spark_sessions_active{app=\"spark\",cluster=\"prod-analytics\",kind=\"pyspark\"}");

        assertTrue(body.contains("http_server_requests_seconds_count{app=\"spark\""),
                "HTTP server metrics must carry app=spark");
    }

    private String scrapeUntilContains(String series) throws Exception {
        String body = "";
        for (int attempt = 0; attempt < 50; attempt++) {
            body = mockMvc.perform(get("/actuator/prometheus"))
                    .andExpect(status().isOk())
                    .andReturn().getResponse().getContentAsString();
            if (body.contains(series)) {
                return body;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Series not found in /actuator/prometheus after 5 s: " + series + "\n" + body);
    }
```

Тест не компилируется, пока нет `SparkMetrics` в контексте — это уже сделано в Step 4; падать он будет на 404.

- [ ] **Step 7: Запустить тест и убедиться, что он падает**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dtest=SparkIntegrationTest#prometheusEndpointExposesSessionAndStatementMetrics -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL, `Status expected:<200> but was:<404>`.

- [ ] **Step 8: Подключить реестр Prometheus**

В `backend/spark/pom.xml` сразу после `spring-boot-starter-actuator` (строки 47-50) вставить:

```xml
        <dependency>
            <groupId>io.micrometer</groupId>
            <artifactId>micrometer-registry-prometheus</artifactId>
        </dependency>
```

В `backend/spark/src/main/resources/application.yml` заменить завершающий блок:

```yaml
management:
  endpoint:
    health:
      probes:
        enabled: true
```

на:

```yaml
management:
  endpoint:
    health:
      probes:
        enabled: true
  endpoints:
    web:
      exposure:
        # /actuator/prometheus is public (common-security-starter); nothing else beyond health
        include: health,prometheus
  prometheus:
    metrics:
      export:
        # Explicit: @SpringBootTest switches metric exporters off unless they are enabled by name
        enabled: true
  metrics:
    tags:
      # Label used by monitoring/grafana/dashboards/hadoop_explorer_overview.json ($app)
      app: spark
    distribution:
      slo:
        http.server.requests: 50ms,100ms,250ms,500ms,1s,2s,5s,10s,30s
```

- [ ] **Step 9: Записывать длительность инструкций в SparkSessionManager**

В `backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/SparkSessionManager.java`:

Добавить поле после `private final ObjectMapper objectMapper;`:

```java
    private final SparkMetrics sparkMetrics;
```

Заменить конструктор:

```java
    public SparkSessionManager(
            SparkSessionRepository sessionRepository,
            SparkExecutionHistoryRepository historyRepository,
            LivyClient livyClient,
            SparkProperties sparkProperties,
            ObjectMapper objectMapper,
            SparkMetrics sparkMetrics
    ) {
        this.sessionRepository = sessionRepository;
        this.historyRepository = historyRepository;
        this.livyClient = livyClient;
        this.sparkProperties = sparkProperties;
        this.objectMapper = objectMapper;
        this.sparkMetrics = sparkMetrics;
    }
```

В `submitCode` заменить:

```java
        String executionId = UUID.randomUUID().toString();
        AtomicBoolean cancelSignal = new AtomicBoolean(false);
        activeExecutions.put(executionId, cancelSignal);
```

на:

```java
        String executionId = UUID.randomUUID().toString();
        AtomicBoolean cancelSignal = new AtomicBoolean(false);
        activeExecutions.put(executionId, cancelSignal);
        String clusterId = session.getClusterId();
        String resolvedLanguage = language != null ? language : session.getKind();
```

Там же заменить `history.setLanguage(language != null ? language : session.getKind());` на:

```java
        history.setLanguage(resolvedLanguage);
```

и строку запуска задачи:

```java
        executor.submit(() -> runExecutionTask(executionId, sessionId, code, language, username, cancelSignal));
```

на:

```java
        executor.submit(() -> runExecutionTask(executionId, sessionId, clusterId, resolvedLanguage,
                code, language, username, cancelSignal));
```

Заменить сигнатуру и начало `runExecutionTask`:

```java
    private void runExecutionTask(
            String executionId,
            String sessionId,
            String code,
            String language,
            String username,
            AtomicBoolean cancelSignal
    ) {
        try {
```

на:

```java
    private void runExecutionTask(
            String executionId,
            String sessionId,
            String clusterId,
            String metricLanguage,
            String code,
            String language,
            String username,
            AtomicBoolean cancelSignal
    ) {
        long startNanos = System.nanoTime();
        try {
```

В конце успешной ветки заменить:

```java
            sessionRepository.findById(sessionId).ifPresent(s -> {
                s.setStatus("idle");
                s.setLastActivityAt(Instant.now());
                sessionRepository.save(s);
            });
        } catch (Exception e) {
            log.error("Ошибка исполнения кода {}: {}", executionId, e.getMessage(), e);
            activeExecutions.remove(executionId);
```

на:

```java
            sessionRepository.findById(sessionId).ifPresent(s -> {
                s.setStatus("idle");
                s.setLastActivityAt(Instant.now());
                sessionRepository.save(s);
            });
            sparkMetrics.recordStatement(clusterId, metricLanguage, result.status(), System.nanoTime() - startNanos);
        } catch (Exception e) {
            log.error("Ошибка исполнения кода {}: {}", executionId, e.getMessage(), e);
            activeExecutions.remove(executionId);
            sparkMetrics.recordStatement(clusterId, metricLanguage, "FAILED", System.nanoTime() - startNanos);
```

`new SparkSessionManager(` в коде и тестах не встречается.

- [ ] **Step 10: Запустить тесты Spark и убедиться, что они проходят**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/spark -am -Dtest='SparkMetricsTest,SparkIntegrationTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, ни одного Failure/Error. Запуск контекста заодно проверяет JPQL-запрос `countByClusterAndKindExcludingStatuses` (Spring Data валидирует `@Query` при старте).

- [ ] **Step 11: Обновить документацию Spark**

В `docs/spark-admin-guide.md` строку 34:

```markdown
- Метрики Prometheus сервис не экспортирует, см. [5.1](#51-метрики-prometheus-get-metrics).
```

заменить на:

```markdown
- Метрики Prometheus: `GET /actuator/prometheus`, см. [5.1](#51-метрики-prometheus-get-actuatorprometheus).
```

Раздел 5.1 (строки 490-491) заменить на:

````markdown
### 5.1 Метрики Prometheus (`GET /actuator/prometheus`)
Сервис отдает метрики в текстовом формате Prometheus на `GET /actuator/prometheus` (порт приложения, в контейнере и в демо-стенде `8004`). Эндпоинт открыт без аутентификации; остальные эндпоинты Actuator, кроме `/actuator/health`, по HTTP не опубликованы, а при публикации требуют роли ADMIN (`common-security-starter`). `GET /metrics` возвращает 404.

| Метрика | Тип | Лейблы | Что считает |
|---|---|---|---|
| `http_server_requests_seconds` (`_count`, `_sum`, `_max`, `_bucket`) | Timer | `app="spark"`, `method`, `uri`, `status`, `outcome`, `exception`, `le` | Входящие HTTP-запросы; `uri` — шаблон маршрута Spring MVC; бакеты 50 мс – 30 с |
| `http_server_requests_active_seconds_active_count` | LongTaskTimer | `app="spark"`, `method`, `uri` | HTTP-запросы в обработке на момент опроса |
| `spark_statement_duration_seconds` (`_count`, `_sum`, `_max`, `_bucket`) | Timer | `app`, `cluster`, `language`, `status`, `le` | Время выполнения инструкции от старта задачи до конечного статуса. `language` — язык инструкции или вид сессии (`pyspark`, `spark`, `sql`). `status`: `FINISHED`, `CANCELLED`, `FAILED`. Бакеты 0,1 с – 5 мин |
| `spark_sessions_active` | Gauge | `app`, `cluster`, `kind` | Сессии в статусе, отличном от `dead` и `killed`, по записям в БД сервиса. Обновляется раз в 30 с одним запросом `GROUP BY`, поэтому отстает от интерфейса до 30 с |

Внимание: инструкции сейчас выполняются через `LivyClient.getMockEngine()` (`SparkSessionManager.runExecutionTask`), поэтому `spark_statement_duration_seconds` показывает время mock-движка, а не Livy.

Проверка на демо-стенде:

```bash
curl -s http://localhost:8004/actuator/prometheus | grep -E '^spark_(sessions_active|statement_duration_seconds_count)'
```

Через 30 с после создания сессии в выводе есть строка `spark_sessions_active{app="spark",cluster="<cluster_id>",kind="pyspark"} 1.0`.

Сбор метрик Prometheus и дашборд `spark_sql_explorer_analytics.json` описаны в [CONFIGURATION.md, раздел 10](CONFIGURATION.md#10-мониторинг-prometheus-и-дашборды-grafana).
````

- [ ] **Step 12: Прогнать все тесты Spark**

Run: `make test-spark`
Expected: `BUILD SUCCESS`.

- [ ] **Step 13: Commit (только по команде пользователя)**

```bash
git add backend/spark/pom.xml backend/spark/src/main/resources/application.yml \
  backend/spark/src/main/java/org/apache/hadoop/explorer/spark/repository/SparkSessionRepository.java \
  backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/SparkMetrics.java \
  backend/spark/src/main/java/org/apache/hadoop/explorer/spark/service/SparkSessionManager.java \
  backend/spark/src/test/java/org/apache/hadoop/explorer/spark/service/SparkMetricsTest.java \
  backend/spark/src/test/java/org/apache/hadoop/explorer/spark/SparkIntegrationTest.java \
  docs/spark-admin-guide.md
git commit -m "feat(spark): export Prometheus metrics for HTTP, statements and active sessions"
```

---

### Task 6: Prometheus, алерты, дашборды Grafana и сводная документация

**Files:**
- Modify: `demo/monitoring/prometheus/prometheus.yml:9-21`, `monitoring/prometheus/prometheus.yml:9-21`
- Modify: `demo/monitoring/prometheus/alert.rules.yml:3-48`, `monitoring/prometheus/alert.rules.yml:3-48`
- Modify: `demo/monitoring/run-monitoring-smoke-tests.sh:96-102`
- Modify: `monitoring/grafana/dashboards/hadoop_explorer_overview.json`, `yarn_explorer_queues.json`, `spark_sql_explorer_analytics.json`
- Modify: `docs/CONFIGURATION.md:1041-1145` (раздел 10 целиком), `docs/admin-guide.md:81-120`, `docs/ARCHITECTURE.md:142-145,422-433,475`, `README.md:171-200`, `demo/monitoring/README.md`

**Interfaces:**
- Consumes: серии из задач 2–5: `http_server_requests_seconds_count|_bucket{app}`, `http_server_requests_active_seconds_active_count{app}`, `hdfs_operations_total`, `hdfs_bytes_transferred_total`, `yarn_change_requests_total`, `sql_query_duration_seconds_count|_bucket`, `spark_statement_duration_seconds_bucket`, `spark_sessions_active`.
- Produces: задание Prometheus `hadoop-explorer` с `metrics_path: '/actuator/prometheus'`; раздел `docs/CONFIGURATION.md` §10 с подразделами 10.1–10.6 (Task 7 заменяет тело 10.4).

- [ ] **Step 1: Зафиксировать текущие расхождения (падающая проверка)**

Run:

```bash
grep -nE 'http_requests_total|http_request_duration_seconds|http_requests_in_progress|hadoop_(circuit_breaker|retry|auth|rate_limit|exceptions)|rate_limit_exceeded_total|yarn_queues_active_gauge|spark_sessions_active_gauge|sql_queries_total' \
  monitoring/grafana/dashboards/hadoop_explorer_overview.json \
  monitoring/grafana/dashboards/yarn_explorer_queues.json \
  monitoring/grafana/dashboards/spark_sql_explorer_analytics.json \
  monitoring/grafana/dashboards/hdfs_explorer_operations.json \
  monitoring/prometheus/alert.rules.yml demo/monitoring/prometheus/alert.rules.yml
grep -n "metrics_path: '/metrics'" monitoring/prometheus/prometheus.yml demo/monitoring/prometheus/prometheus.yml
```

Expected: десятки совпадений (это и есть ошибка, которую чиним); `hdfs_explorer_operations.json` в выводе отсутствует — его имена уже совпадают с Task 2.

- [ ] **Step 2: Перевести задание hadoop-explorer на /actuator/prometheus**

В `demo/monitoring/prometheus/prometheus.yml` заменить задание `hadoop-explorer` (строки 9-21):

```yaml
  - job_name: 'hadoop-explorer'
    # Spring Boot Actuator scrape endpoint, public on the application port
    # (docs/CONFIGURATION.md, section 10). Ports: SERVER_PORT in docker/Dockerfile.*-java
    metrics_path: '/actuator/prometheus'
    scrape_interval: 5s
    honor_labels: true
    static_configs:
      - targets:
          - 'yarn-explorer:8000'
          - 'hdfs-explorer:8000'
          - 'sql-explorer:8003'
          - 'spark-explorer:8004'
        labels:
          env: 'demo'
```

В `monitoring/prometheus/prometheus.yml` — тот же блок, но с `env: 'production'`. Задание `hadoop-replicator` здесь не менять — его переводит на аутентифицированный скрейп Task 8.

- [ ] **Step 3: Переписать HTTP-алерты, удалить алерты без источника**

В обоих файлах `demo/monitoring/prometheus/alert.rules.yml` и `monitoring/prometheus/alert.rules.yml` удалить правила `HadoopCircuitBreakerOpen`, `HadoopCircuitBreakerHalfOpen`, `HadoopRateLimitSpike` целиком и заменить выражения двух HTTP-правил:

```yaml
      - alert: HadoopHigh5xxErrorRate
        expr: (sum(rate(http_server_requests_seconds_count{status=~"5.."}[1m])) by (app) / sum(rate(http_server_requests_seconds_count[1m])) by (app)) > 0.05
```

```yaml
      - alert: HadoopHighApiLatency
        expr: histogram_quantile(0.95, sum(rate(http_server_requests_seconds_bucket[5m])) by (le, app)) > 2.0
```

Поля `for`, `labels`, `annotations` этих двух правил и все остальные правила оставить как есть. Граница 2 с совпадает с бакетом `2s` из `management.metrics.distribution.slo.http.server.requests`.

- [ ] **Step 4: Обновить smoke-проверку стека мониторинга**

В `demo/monitoring/run-monitoring-smoke-tests.sh` заменить:

```bash
    echo "$rules" | grep -q "HadoopCircuitBreakerOpen" && \
    echo "$rules" | grep -q "ReplicationHighThrottlingDelay"
}
run_check "Загрузка алерт-правил Circuit Breaker, SLA и Throttling" check_prometheus_rules
```

на:

```bash
    echo "$rules" | grep -q "HadoopHigh5xxErrorRate" && \
    echo "$rules" | grep -q "ReplicationHighThrottlingDelay"
}
run_check "Загрузка алерт-правил SLA (5xx, p95) и Throttling" check_prometheus_rules
```

- [ ] **Step 5: Проверить конфигурацию Prometheus**

Run (использует образ `prom/prometheus:v2.50.0`, тот же, что в `demo/monitoring/docker-compose.monitoring.yml`; если образа нет локально, Docker его скачает — согласуйте с пользователем):

```bash
for dir in demo/monitoring/prometheus monitoring/prometheus; do
  docker run --rm -v "$PWD/$dir:/etc/prometheus:ro" --entrypoint promtool prom/prometheus:v2.50.0 \
    check config /etc/prometheus/prometheus.yml
done
```

Expected: для каждого каталога `SUCCESS: /etc/prometheus/prometheus.yml is valid prometheus config file syntax` и `SUCCESS: N rules found` для `alert.rules.yml`.

- [ ] **Step 6: Переписать дашборд обзора платформы**

Run:

```bash
python3 -I - <<'EOF'
import json, pathlib

path = pathlib.Path("monitoring/grafana/dashboards/hadoop_explorer_overview.json")
d = json.loads(path.read_text(encoding="utf-8"))

# 5, 10, 11, 12, 14 and row 102: circuit breaker, retry and rate limiter panels have no data source
removed = {5, 10, 11, 12, 14, 102}
d["panels"] = [p for p in d["panels"] if p["id"] not in removed]

count = 'http_server_requests_seconds_count{app=~"$app"}'
bucket = 'http_server_requests_seconds_bucket{app=~"$app"}'
exprs = {
    (1, "A"): f'sum(rate({count}[$interval])) or vector(0)',
    (2, "A"): '((sum(rate(http_server_requests_seconds_count{app=~"$app", status=~"5.."}[$interval])) or vector(0))'
              f' / (sum(rate({count}[$interval])) or vector(1))) * 100',
    (3, "A"): f'histogram_quantile(0.95, sum(rate({bucket}[$interval])) by (le))',
    (4, "A"): 'sum(http_server_requests_active_seconds_active_count{app=~"$app"}) or vector(0)',
    (6, "A"): f'sum(rate({count}[$interval])) by (app)',
    (7, "A"): f'sum(rate({count}[$interval])) by (status)',
    (8, "A"): f'histogram_quantile(0.50, sum(rate({bucket}[$interval])) by (le))',
    (8, "B"): f'histogram_quantile(0.90, sum(rate({bucket}[$interval])) by (le))',
    (8, "C"): f'histogram_quantile(0.99, sum(rate({bucket}[$interval])) by (le))',
    (9, "A"): f'topk(5, histogram_quantile(0.95, sum(rate({bucket}[$interval])) by (le, uri)))',
    (13, "A"): 'sum(rate(http_server_requests_seconds_count{app=~"$app", uri="/api/v1/auth/login"}[$interval])) by (app, status)',
    (15, "A"): 'sum(rate(http_server_requests_seconds_count{app=~"$app", status=~"5.."}[$interval])) by (app, exception)',
}
legends = {(9, "A"): "{{uri}}", (13, "A"): "{{app}} [HTTP {{status}}]", (15, "A"): "{{app}}: {{exception}}"}
titles = {13: "Входы через /api/v1/auth/login по кодам ответа", 15: "Ответы 5xx по классу исключения"}
grid = {4: {"w": 9}, 13: {"x": 0, "w": 12}, 15: {"x": 12, "w": 12}}

seen = set()
for p in d["panels"]:
    for t in p.get("targets", []):
        key = (p["id"], t["refId"])
        if key in exprs:
            t["expr"] = exprs[key]
            seen.add(key)
        if key in legends:
            t["legendFormat"] = legends[key]
    if p["id"] in titles:
        p["title"] = titles[p["id"]]
    if p["id"] in grid:
        p["gridPos"].update(grid[p["id"]])
assert seen == set(exprs), f"targets not found: {set(exprs) - seen}"

for v in d["templating"]["list"]:
    if v["name"] == "app":
        v["definition"] = "label_values(http_server_requests_seconds_count, app)"
        v["query"]["query"] = v["definition"]

d["description"] = ("Мониторинг платформы Hadoop Explorer: HTTP golden signals сервисов YARN, HDFS, SQL и Spark "
                    "(Micrometer http_server_requests), входы и ответы 5xx, сводка Hadoop gRPC Replicator")
d["tags"] = ["hadoop-explorer", "prometheus", "micrometer", "kubernetes"]
d["version"] = d.get("version", 1) + 1
path.write_text(json.dumps(d, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
print("ok")
EOF
```

Expected: `ok`. Файл переписывается через `json.dumps(indent=2)`; изменение отступов в diff ожидаемо. Панели Replicator (`501`–`506`) не трогаются.

- [ ] **Step 7: Переписать дашборд YARN**

Run:

```bash
python3 -I - <<'EOF'
import copy, json, pathlib

path = pathlib.Path("monitoring/grafana/dashboards/yarn_explorer_queues.json")
d = json.loads(path.read_text(encoding="utf-8"))
panels = {p["id"]: p for p in d["panels"]}

# Panel 1 (yarn_queues_active_gauge), row 101 and panel 3 (circuit breaker) have no data source
latency = copy.deepcopy(panels[2])
latency["id"] = 4
latency["title"] = "YARN Explorer API: задержка p95 по URI"
latency["gridPos"] = {"h": 8, "w": 12, "x": 0, "y": 1}
latency["fieldConfig"]["defaults"]["unit"] = "s"
latency["targets"] = [{
    "expr": 'histogram_quantile(0.95, sum(rate(http_server_requests_seconds_bucket{app="yarn"}[5m])) by (le, uri))',
    "legendFormat": "{{uri}}",
    "refId": "A",
}]

panels[2]["title"] = "Переходы заявок Change Request по статусам"
panels[100]["title"] = "YARN Explorer: Change Requests и API"
d["panels"] = [panels[100], latency, panels[2]]
d["title"] = "YARN Explorer - Change Requests & API"
d["version"] = d.get("version", 1) + 1
path.write_text(json.dumps(d, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
print("ok")
EOF
```

Expected: `ok`. `uid` (`yarn_explorer_queues`) не меняется, заголовок по-прежнему содержит `YARN` — smoke-проверка `verify_dashboard "yarn_explorer_queues" "YARN"` проходит.

- [ ] **Step 8: Переименовать запросы в дашборде Spark и SQL**

Run (точечная замена без переформатирования файла):

```bash
python3 -I - <<'EOF'
import pathlib

path = pathlib.Path("monitoring/grafana/dashboards/spark_sql_explorer_analytics.json")
s = path.read_text(encoding="utf-8")
replacements = {
    "sum(spark_sessions_active_gauge) by (cluster, kind)": "sum(spark_sessions_active) by (cluster, kind)",
    "sum(rate(sql_queries_total[5m])) by (engine, status)": "sum(rate(sql_query_duration_seconds_count[5m])) by (engine, status)",
}
for old, new in replacements.items():
    assert s.count(old) == 1, old
    s = s.replace(old, new)
path.write_text(s, encoding="utf-8")
print("ok")
EOF
```

Expected: `ok`. Панели 2 и 4 (`spark_statement_duration_seconds_bucket`, `sql_query_duration_seconds_bucket`) уже совпадают с задачами 4 и 5.

- [ ] **Step 9: Убедиться, что расхождений не осталось**

Run: команды из Step 1.
Expected: первая команда ничего не выводит, вторая ничего не выводит. Дополнительно:

```bash
for f in monitoring/grafana/dashboards/*.json; do python3 -I -m json.tool "$f" >/dev/null && echo "valid $f"; done
```

Expected: `valid ...` для всех восьми файлов.

- [ ] **Step 10: Обновить demo/monitoring/README.md**

В таблице «Сервисы стека» в строке Prometheus заменить `Сбор временных рядов (TSDB) с эндпоинтов `/metrics`, вычисление правил алертов` на:

```markdown
Сбор временных рядов с `/actuator/prometheus` (YARN, HDFS, SQL, Spark) и `/metrics` (оркестратор Replicator), вычисление правил алертов
```

В списке дашбордов заменить пункты 1, 7 и 8:

```markdown
1. `hadoop-explorer-overview` — сводка по платформе и golden signals:
   - Скорость запросов (RPS), p50/p90/p95/p99-задержки, доля ответов 5xx, запросы в обработке по сервисам YARN, HDFS, SQL, Spark.
   - Входы через `/api/v1/auth/login` по кодам ответа и ответы 5xx по классу исключения.
   - Сводка Hadoop gRPC Replicator.
```

```markdown
7. `yarn_explorer_queues` — YARN Explorer:
   - Переходы заявок Change Request по статусам (`yarn_change_requests_total`).
   - Задержка p95 API YARN Explorer по URI.
8. `spark_sql_explorer_analytics` — Spark и SQL Explorer:
   - Активные Livy-сессии и p95 длительности Spark-инструкций.
   - Темп и p95 длительности SQL-запросов по движкам Trino и Hive.
```

В списке правил алертов удалить строки `HadoopCircuitBreakerOpen`, `HadoopCircuitBreakerHalfOpen`, `HadoopRateLimitSpike`.

- [ ] **Step 11: Переписать docs/CONFIGURATION.md, раздел 10**

Заменить все от строки `## 10. Мониторинг Prometheus и дашборды Grafana` до строки `---` перед `## 11. Руководства администратора по развертыванию (DevOps Hub)` на текст ниже. Строки таблицы метрик Replicator (сейчас `docs/CONFIGURATION.md:1058-1076`, от `replicator_bytes_total` до `replicator_agent_max_bandwidth_mb_s`) перенести без изменений под заголовок `| Метрика | Тип | Лейблы | Описание |` и разделитель `|---|---|---|---|` на место строки `<таблица replicator_* из прежнего 10.1 без изменений>` (это единственная вставка, все остальное — дословно):

````markdown
## 10. Мониторинг Prometheus и дашборды Grafana

### 10.1 Эндпоинты метрик и доступ

| Сервис | Эндпоинт | Порт в контейнере | Доступ | Содержимое |
|---|---|---|---|---|
| YARN Explorer | `GET /actuator/prometheus` | `8000` | без аутентификации | Micrometer, `yarn_change_requests_total` |
| HDFS Explorer | `GET /actuator/prometheus` | `8000` | без аутентификации | Micrometer, `hdfs_*` |
| SQL Explorer | `GET /actuator/prometheus` | `8003` | без аутентификации | Micrometer, `sql_query_duration_seconds` |
| Spark Explorer | `GET /actuator/prometheus` | `8004` | без аутентификации | Micrometer, `spark_*` |
| Оркестратор Replicator | `GET /actuator/prometheus` | `8005` | без аутентификации | только Micrometer |
| Оркестратор Replicator | `GET /metrics` | `8005` | аутентифицированный пользователь | Micrometer и `replicator_*`, `kafka_*` |

Порты задает `SERVER_PORT` в `docker/Dockerfile.<service>-java`. `GET /metrics` у YARN, HDFS, SQL и Spark Explorer возвращает 404.

Доступ к Actuator в YARN, HDFS, SQL и Spark Explorer задает `CommonSecurityAutoConfiguration.securityFilterChain` (`common-security-starter`): `/actuator/health`, `/actuator/health/**`, `/actuator/info` и `/actuator/prometheus` открыты, остальные пути `/actuator/**` требуют роли ADMIN (без токена — 401, с ролью READER или WRITER — 403). Так же устроен оркестратор (`ReplicatorOrchestratorApplication`).

Внимание: Ingress чартов `helm/charts/*-explorer` проксирует все пути (`path: /`, `pathType: Prefix`), включая `/actuator/prometheus`. Метрики не содержат имен пользователей, путей HDFS и текстов запросов, но раскрывают идентификаторы кластеров, шаблоны URI API и объем трафика. Если это недопустимо, закройте префикс `/actuator/prometheus` правилом Ingress-контроллера.

Настройки в `src/main/resources/application.yml` каждого сервиса:

| Параметр | Значение | Что делает | Когда менять |
|---|---|---|---|
| `management.endpoints.web.exposure.include` | `health,prometheus` | Публикует по HTTP только health и Prometheus | Не расширять без необходимости: остальные эндпоинты открываются только ADMIN, но `env` и `configprops` показывают конфигурацию |
| `management.prometheus.metrics.export.enabled` | `true` | Создает `PrometheusMeterRegistry`. Задан явно: `@SpringBootTest` по умолчанию отключает экспорт метрик | Не менять |
| `management.metrics.tags.app` | `yarn`, `hdfs`, `sql`, `spark` | Лейбл `app` у всех метрик сервиса; по нему фильтрует переменная `$app` дашборда `hadoop-explorer-overview` и группируют алерты | Не менять; для нескольких инсталляций в одном Prometheus добавьте лейбл через `relabel_configs` |
| `management.metrics.distribution.slo.http.server.requests` | `50ms,100ms,250ms,500ms,1s,2s,5s,10s,30s` | Границы бакетов `http_server_requests_seconds_bucket` | Если p95 API выходит за 30 с или нужна точность лучше 50 мс. Каждая граница добавляет серию на каждую комбинацию `uri`/`method`/`status` |

### 10.2 Экспортируемые метрики

YARN, HDFS, SQL и Spark Explorer:

| Метрика | Тип | Лейблы | Что считает |
|---|---|---|---|
| `http_server_requests_seconds` (`_count`, `_sum`, `_max`, `_bucket`) | Timer | `app`, `method`, `uri`, `status`, `outcome`, `exception`, `le` | Входящие HTTP-запросы; `uri` — шаблон маршрута Spring MVC, для неизвестных путей `UNKNOWN` |
| `http_server_requests_active_seconds_active_count` | LongTaskTimer | `app`, `method`, `uri` | HTTP-запросы в обработке на момент опроса |
| `hdfs_operations_total` | Counter | `app`, `cluster`, `operation`, `status` | Вызовы клиента HDFS (`list_status`, `get_file_status`, `open`, `create`, `mkdirs`, `rename`, `delete`), `status`: `success`, `failed` |
| `hdfs_bytes_transferred_total` | Counter | `app`, `cluster`, `direction` | Байты, прочитанные из HDFS (`download`) и записанные в HDFS (`upload`) |
| `yarn_change_requests_total` | Counter | `app`, `cluster`, `status` | Переходы заявок Change Request: `SUBMITTED`, `APPROVED`, `REJECTED`, `CANCELLED` |
| `sql_query_duration_seconds` (`_count`, `_sum`, `_max`, `_bucket`) | Timer | `app`, `cluster`, `engine`, `status`, `le` | Время SQL-запроса до конечного статуса `FINISHED`, `CANCELLED`, `FAILED` |
| `spark_statement_duration_seconds` (`_count`, `_sum`, `_max`, `_bucket`) | Timer | `app`, `cluster`, `language`, `status`, `le` | Время Spark-инструкции до конечного статуса |
| `spark_sessions_active` | Gauge | `app`, `cluster`, `kind` | Сессии не в статусах `dead`/`killed`, обновление раз в 30 с |

Плюс стандартные метрики Spring Boot Actuator (`jvm_*`, `process_*`, `system_*` и др.). Подробности по каждому сервису — в разделе 5.1 руководств администратора: [YARN](yarn-admin-guide.md), [HDFS](hdfs-admin-guide.md), [SQL](sql-admin-guide.md), [Spark](spark-admin-guide.md).

Метрик `hadoop_circuit_breaker_*`, `hadoop_retry_attempts_total`, `hadoop_rate_limit_blocks_total`, `hadoop_auth_attempts_total` и `hadoop_exceptions_total` нет: `SimpleCircuitBreaker` и `RateLimiterService` из `common-security-starter` сервисы не вызывают. Входы и ответы 5xx считаются по `http_server_requests_seconds_count` (см. 10.6).

Оркестратор Replicator (`GET /metrics`):

<таблица replicator_* из прежнего 10.1 без изменений>

### 10.3 Настройка сбора метрик в Prometheus

```yaml
scrape_configs:
  - job_name: 'hadoop-explorer'
    metrics_path: '/actuator/prometheus'
    scrape_interval: 15s
    static_configs:
      - targets:
          - 'yarn-explorer:8000'
          - 'hdfs-explorer:8000'
          - 'sql-explorer:8003'
          - 'spark-explorer:8004'
```

Готовые конфигурации: [`monitoring/prometheus/prometheus.yml`](../monitoring/prometheus/prometheus.yml) и [`demo/monitoring/prometheus/prometheus.yml`](../demo/monitoring/prometheus/prometheus.yml), правила алертов — в `alert.rules.yml` рядом.

Проверка: в Prometheus UI (**Status** → **Targets**) у заданий `hadoop-explorer` статус `UP`; запрос `up{job="hadoop-explorer"}` возвращает `1` для каждой цели.

Внимание: задание `hadoop-replicator` в этих файлах опрашивает `GET /metrics` оркестратора без учетных данных и получает 401 (эндпоинт требует аутентификации), поэтому метрики `replicator_*` в Prometheus не попадают, а панели Replicator пусты.

### 10.4 Сбор метрик в Kubernetes

Пример `ServiceMonitor` (Prometheus Operator) для одного сервиса:

```yaml
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: hdfs-explorer
  namespace: hadoop-explorer
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: hdfs-explorer
  endpoints:
    - port: http
      path: /actuator/prometheus
      interval: 30s
```

NetworkPolicy чартов по умолчанию (`networkPolicy.enabled: true`) пускает на порт приложения только неймспейс `ingress-nginx`; добавьте неймспейс Prometheus в `networkPolicy.ingress.from`, иначе цели будут в статусе `DOWN` с ошибкой `context deadline exceeded`.

### 10.5 Готовые дашборды Grafana

В каталоге [`monitoring/grafana/dashboards/`](../monitoring/grafana/dashboards/):

1. [`hadoop_explorer_overview.json`](../monitoring/grafana/dashboards/hadoop_explorer_overview.json) — RPS, доля 5xx, p50/p90/p95/p99, запросы в обработке, топ-5 медленных URI, входы по кодам ответа, ответы 5xx по исключению (фильтр `$app`), сводка Replicator.
2. [`hdfs_explorer_operations.json`](../monitoring/grafana/dashboards/hdfs_explorer_operations.json) — темп и доля ошибок операций HDFS, трафик upload/download по кластерам.
3. [`yarn_explorer_queues.json`](../monitoring/grafana/dashboards/yarn_explorer_queues.json) — переходы заявок Change Request по статусам, p95 API YARN Explorer по URI.
4. [`spark_sql_explorer_analytics.json`](../monitoring/grafana/dashboards/spark_sql_explorer_analytics.json) — активные сессии Spark, p95 Spark-инструкций, темп и p95 SQL-запросов по движкам.
5. Дашборды Replicator: [`hadoop_replicator_overview.json`](../monitoring/grafana/dashboards/hadoop_replicator_overview.json), [`hadoop_replicator_agents.json`](../monitoring/grafana/dashboards/hadoop_replicator_agents.json), [`hadoop_replicator_hms_dr.json`](../monitoring/grafana/dashboards/hadoop_replicator_hms_dr.json), [`hadoop_replicator_kafka.json`](../monitoring/grafana/dashboards/hadoop_replicator_kafka.json).

#### Импорт дашбордов в Grafana
1. В веб-интерфейсе Grafana перейдите в **Dashboards** → **New** → **Import**.
2. Загрузите нужный JSON-файл из каталога `monitoring/grafana/dashboards/`.
3. Выберите источник данных Prometheus и нажмите **Import**.

Чтобы Grafana загружала дашборды при старте (provisioning), скопируйте файл [`monitoring/grafana/provisioning/dashboards/dashboards.yaml`](../monitoring/grafana/provisioning/dashboards/dashboards.yaml) в `/etc/grafana/provisioning/dashboards/`.

### 10.6 Примеры PromQL-запросов

- RPS по сервисам:
  ```promql
  sum(rate(http_server_requests_seconds_count[1m])) by (app)
  ```
- Доля ответов 5xx, %:
  ```promql
  sum(rate(http_server_requests_seconds_count{status=~"5.."}[5m])) by (app) / sum(rate(http_server_requests_seconds_count[5m])) by (app) * 100
  ```
- p95 задержки API:
  ```promql
  histogram_quantile(0.95, sum(rate(http_server_requests_seconds_bucket[5m])) by (le, app))
  ```
- Неуспешные входы:
  ```promql
  sum(rate(http_server_requests_seconds_count{uri="/api/v1/auth/login", status="401"}[5m])) by (app)
  ```
- Доля ошибок операций HDFS по кластерам:
  ```promql
  sum(rate(hdfs_operations_total{status="failed"}[5m])) by (cluster) / sum(rate(hdfs_operations_total[5m])) by (cluster)
  ```
````

- [ ] **Step 12: Обновить docs/admin-guide.md, docs/ARCHITECTURE.md и README.md**

`docs/admin-guide.md`: раздел «Мониторинг Prometheus и дашборды Grafana» (строки 81-120) заменить на:

````markdown
## Мониторинг Prometheus и дашборды Grafana

YARN, HDFS, SQL и Spark Explorer отдают метрики на `GET /actuator/prometheus` без аутентификации; оркестратор Replicator — на `GET /metrics` (требует аутентификации) и `GET /actuator/prometheus` (только Micrometer). Состав метрик и доступ описаны в [CONFIGURATION.md, раздел 10](CONFIGURATION.md#10-мониторинг-prometheus-и-дашборды-grafana).

### Конфигурация сбора метрик в Prometheus
```yaml
scrape_configs:
  - job_name: 'hadoop-explorer'
    metrics_path: '/actuator/prometheus'
    static_configs:
      - targets:
          - 'yarn.company.local:8000'
          - 'hdfs.company.local:8000'
          - 'sql.company.local:8003'
          - 'spark.company.local:8004'
```

### Дашборды Grafana
Дашборды лежат в каталоге `monitoring/grafana/dashboards/`:
- Platform Overview: [`hadoop_explorer_overview.json`](../monitoring/grafana/dashboards/hadoop_explorer_overview.json) — HTTP golden signals YARN, HDFS, SQL и Spark Explorer, входы и ответы 5xx, сводка Replicator.
- gRPC Replicator: [`hadoop_replicator_overview.json`](../monitoring/grafana/dashboards/hadoop_replicator_overview.json) — скорость репликации WAN, иерархический шейпинг Token Bucket, агенты репликации, планировщик Cron.
- HDFS Operations: [`hdfs_explorer_operations.json`](../monitoring/grafana/dashboards/hdfs_explorer_operations.json) — операции клиента HDFS, трафик upload/download, отказы.
- YARN Explorer: [`yarn_explorer_queues.json`](../monitoring/grafana/dashboards/yarn_explorer_queues.json) — переходы заявок Change Request, задержка API.
- Spark & SQL Analytics: [`spark_sql_explorer_analytics.json`](../monitoring/grafana/dashboards/spark_sql_explorer_analytics.json) — активные сессии Spark, длительность инструкций, темп и длительность SQL-запросов.
````

`docs/ARCHITECTURE.md`:
- Три пункта раздела 4.1 (строки 143-145) заменить на:

```markdown
- YARN, HDFS, SQL и Spark Explorer подключают `micrometer-registry-prometheus` и публикуют `/actuator/prometheus` (`management.endpoints.web.exposure.include: health,prometheus`); у всех метрик есть лейбл `app` (`management.metrics.tags.app`). Бизнес-метрики: `MeteredHdfsClient` (HDFS), `ChangeRequestMetrics` (YARN), `SqlQueryMetrics` (SQL), `SparkMetrics` (Spark).
- `common-security-starter` открывает `/actuator/health/**`, `/actuator/info` и `/actuator/prometheus`, остальной `/actuator/**` — только ADMIN, как в оркестраторе Replicator.
- Оркестратор Replicator отдает `/actuator/prometheus` и `/metrics` (`ReplicatorMetricsController`: метрики Micrometer плюс метрики задач и агентов из `ReplicatorMetricsService`, см. 7.2). `/metrics` требует аутентификации.
- Дашборды Grafana и конфигурация автоматической загрузки лежат в [`monitoring/grafana/dashboards/`](../monitoring/grafana/dashboards/) и [`monitoring/grafana/provisioning/dashboards/dashboards.yaml`](../monitoring/grafana/provisioning/dashboards/dashboards.yaml), описание метрик — в [CONFIGURATION.md, раздел 10](CONFIGURATION.md#10-мониторинг-prometheus-и-дашборды-grafana).
```

- В 7.2 первое предложение `YARN, HDFS, SQL и Spark Explorer метрик Prometheus не публикуют (см. 4.1).` заменить на `YARN, HDFS, SQL и Spark Explorer публикуют метрики на /actuator/prometheus (см. 4.1).` (путь в обратных кавычках).
- В 7.2 пункт `yarn_explorer_queues.json — Capacity Scheduler, загрузка очередей и состояние Circuit Breaker.` заменить на `` `yarn_explorer_queues.json` — переходы заявок Change Request и задержка API YARN Explorer. ``
- В 7.2 удалить последний подпункт (`Дашборды hadoop_explorer_overview.json (HTTP-панели), ... построены на метриках, которые сервисы не публикуют (см. 4.1).`).
- Строку 475 `- Метрики Prometheus (/metrics, /actuator/prometheus) отдает только оркестратор Replicator (см. 4.1).` заменить на `` - Метрики Prometheus: `/actuator/prometheus` у YARN, HDFS, SQL и Spark Explorer, `/metrics` и `/actuator/prometheus` у оркестратора Replicator (см. 4.1). ``

`README.md`:
- В таблице «Адреса, health-check и образы сервисов» в строках YARN, HDFS, SQL и Spark Explorer заменить `` `GET /metrics` `` на `` `GET /actuator/prometheus` ``; строку Replicator не менять.
- Раздел «Метрики Prometheus и дашборды Grafana» от абзаца `Каждый сервис отдает метрики ...` до конца подраздела «Экспортируемые метрики» заменить на:

```markdown
YARN, HDFS, SQL и Spark Explorer отдают метрики на `GET /actuator/prometheus` без аутентификации, оркестратор Replicator — на `GET /metrics` (с аутентификацией).

### Экспортируемые метрики

- HTTP (все четыре сервиса): `http_server_requests_seconds_count|_bucket{app, method, uri, status, outcome, exception}`, `http_server_requests_active_seconds_active_count{app}`.
- HDFS: `hdfs_operations_total{cluster, operation, status}`, `hdfs_bytes_transferred_total{cluster, direction}`.
- YARN: `yarn_change_requests_total{cluster, status}`.
- SQL: `sql_query_duration_seconds_count|_bucket{cluster, engine, status}`.
- Spark: `spark_statement_duration_seconds_count|_bucket{cluster, language, status}`, `spark_sessions_active{cluster, kind}`.

Лейблы, бакеты и доступ описаны в [docs/CONFIGURATION.md, раздел 10](docs/CONFIGURATION.md#10-мониторинг-prometheus-и-дашборды-grafana).
```

- [ ] **Step 13: Проверить ссылки на удаленные метрики в документации**

Run:

```bash
grep -rnE 'http_requests_total|http_request_duration_seconds|http_requests_in_progress|hadoop_(circuit_breaker|retry_attempts|auth_attempts|rate_limit_blocks|exceptions)' README.md docs demo/monitoring monitoring
```

Expected: совпадения только в абзаце `docs/CONFIGURATION.md` 10.2, который перечисляет отсутствующие метрики, и нигде больше.

- [ ] **Step 14: Commit (только по команде пользователя)**

```bash
git add monitoring/prometheus demo/monitoring/prometheus demo/monitoring/run-monitoring-smoke-tests.sh \
  demo/monitoring/README.md \
  monitoring/grafana/dashboards/hadoop_explorer_overview.json \
  monitoring/grafana/dashboards/yarn_explorer_queues.json \
  monitoring/grafana/dashboards/spark_sql_explorer_analytics.json \
  docs/CONFIGURATION.md docs/admin-guide.md docs/ARCHITECTURE.md README.md
git commit -m "fix(monitoring): scrape /actuator/prometheus and build dashboards on exported metrics"
```

---

### Task 7: Helm — аннотации Prometheus, ServiceMonitor и доступ через NetworkPolicy

**Files:**
- Modify: `helm/charts/{hdfs,sql,spark,yarn}-explorer/values.yaml` (блок `metrics` после `podLabels`)
- Modify: `helm/charts/{hdfs,sql,spark}-explorer/templates/deployment.yaml:29-31`, `helm/charts/yarn-explorer/templates/deployment.yaml:31-33`
- Modify: `helm/charts/*-explorer/templates/networkpolicy.yaml:15-23`
- Create: `helm/charts/*-explorer/templates/servicemonitor.yaml`
- Modify: `helm/hadoop-explorer/charts/*-0.1.0.tgz`, `helm/hadoop-explorer/Chart.lock` (через `helm dependency update`)
- Modify: `docs/CONFIGURATION.md` §10.4

**Interfaces:**
- Consumes: эндпоинт `/actuator/prometheus` на `service.targetPort` (задачи 2–5); подраздел 10.4 из Task 6.
- Produces: значения чартов `metrics.podAnnotations` (bool, по умолчанию `true`), `metrics.serviceMonitor.enabled` (по умолчанию `false`), `metrics.serviceMonitor.interval` (`30s`), `metrics.serviceMonitor.labels` (`{}`), `metrics.allowFrom` (список NetworkPolicy peers, по умолчанию `[]`).

Шаги 1–4 повторить для каждого чарта: `<chart>` — `hdfs-explorer`, `sql-explorer`, `spark-explorer`, `yarn-explorer`. Имена хелперов: `<chart>.fullname`, `<chart>.labels`, `<chart>.selectorLabels` (есть в `templates/_helpers.tpl` всех четырех чартов); порт Service называется `http` (`templates/service.yaml:13`).

- [ ] **Step 1: Зафиксировать отсутствие ServiceMonitor (падающая проверка)**

Run: `helm template t helm/charts/hdfs-explorer --set metrics.serviceMonitor.enabled=true | grep -c 'kind: ServiceMonitor'`
Expected: `0`.

- [ ] **Step 2: Добавить блок metrics в values.yaml**

В `helm/charts/<chart>/values.yaml` сразу после строки `podLabels: {}` вставить:

```yaml

# Prometheus scraping of /actuator/prometheus on the HTTP port (docs/CONFIGURATION.md, section 10)
metrics:
  # Adds prometheus.io/scrape, prometheus.io/path and prometheus.io/port pod annotations
  # for annotation-based discovery
  podAnnotations: true
  serviceMonitor:
    # Requires the Prometheus Operator CRD monitoring.coreos.com/v1
    enabled: false
    interval: 30s
    # Extra labels, e.g. the release label your Prometheus selects ServiceMonitors by
    labels: {}
  # NetworkPolicy peers allowed to reach the HTTP port for scraping, e.g.
  #   - namespaceSelector:
  #       matchLabels:
  #         kubernetes.io/metadata.name: monitoring
  # Without it the default policy admits only the ingress-nginx namespace
  allowFrom: []
```

- [ ] **Step 3: Добавить аннотации пода**

В `helm/charts/<chart>/templates/deployment.yaml` после блока:

```yaml
        {{- with .Values.podAnnotations }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
```

вставить:

```yaml
        {{- if .Values.metrics.podAnnotations }}
        prometheus.io/scrape: "true"
        prometheus.io/path: /actuator/prometheus
        prometheus.io/port: {{ .Values.service.targetPort | quote }}
        {{- end }}
```

- [ ] **Step 4: Разрешить Prometheus в NetworkPolicy и добавить ServiceMonitor**

В `helm/charts/<chart>/templates/networkpolicy.yaml` заменить блок `ingress:` (строки 15-22):

```yaml
  ingress:
    - ports:
        - protocol: TCP
          port: {{ .Values.service.targetPort }}
      {{- if .Values.networkPolicy.ingress.from }}
      from:
        {{- toYaml .Values.networkPolicy.ingress.from | nindent 8 }}
      {{- end }}
```

на:

```yaml
  ingress:
    - ports:
        - protocol: TCP
          port: {{ .Values.service.targetPort }}
      {{- if .Values.networkPolicy.ingress.from }}
      from:
        {{- toYaml .Values.networkPolicy.ingress.from | nindent 8 }}
      {{- end }}
    {{- with .Values.metrics.allowFrom }}
    # Prometheus scraping /actuator/prometheus on the HTTP port
    - ports:
        - protocol: TCP
          port: {{ $.Values.service.targetPort }}
      from:
        {{- toYaml . | nindent 8 }}
    {{- end }}
```

Создать `helm/charts/<chart>/templates/servicemonitor.yaml` (пример для `hdfs-explorer`; в остальных чартах заменить префикс хелперов на имя чарта):

```yaml
{{- if .Values.metrics.serviceMonitor.enabled }}
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: {{ include "hdfs-explorer.fullname" . }}
  labels:
    {{- include "hdfs-explorer.labels" . | nindent 4 }}
    {{- with .Values.metrics.serviceMonitor.labels }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
spec:
  selector:
    matchLabels:
      {{- include "hdfs-explorer.selectorLabels" . | nindent 6 }}
  endpoints:
    - port: http
      path: /actuator/prometheus
      interval: {{ .Values.metrics.serviceMonitor.interval }}
{{- end }}
```

- [ ] **Step 5: Проверить рендеринг**

Run:

```bash
out=$(mktemp -d)
for c in hdfs sql spark yarn; do
  helm template t helm/charts/$c-explorer \
    --set metrics.serviceMonitor.enabled=true \
    --set 'metrics.allowFrom[0].namespaceSelector.matchLabels.kubernetes\.io/metadata\.name=monitoring' \
    > "$out/$c.yaml"
  echo "== $c"
  grep -c 'kind: ServiceMonitor' "$out/$c.yaml"
  grep -E 'prometheus.io/(scrape|path|port)' "$out/$c.yaml"
  grep -B2 -A3 'kubernetes.io/metadata.name: monitoring' "$out/$c.yaml"
done
helm template t helm/charts/hdfs-explorer | grep -c 'kind: ServiceMonitor'
```

Expected: для каждого чарта `1`, три аннотации (`prometheus.io/port` — `"8000"` у hdfs и yarn, `"8003"` у sql, `"8004"` у spark) и второе правило `ingress` с `kubernetes.io/metadata.name: monitoring`; последняя команда (значения по умолчанию) выводит `0`.

- [ ] **Step 6: Пересобрать зависимости зонтичного чарта и прогнать lint**

Run:

```bash
helm dependency update helm/hadoop-explorer
make helm-lint
```

Expected: `Saving 4 charts`, затем для пяти чартов `1 chart(s) linted, 0 chart(s) failed`. В `git status` изменены `helm/hadoop-explorer/charts/*-0.1.0.tgz` и `helm/hadoop-explorer/Chart.lock` (как в коммите `e36867b7`).

- [ ] **Step 7: Обновить docs/CONFIGURATION.md, раздел 10.4**

Заменить тело подраздела `### 10.4 Сбор метрик в Kubernetes` (от заголовка до `### 10.5`) на:

````markdown
### 10.4 Сбор метрик в Kubernetes

Чарты `helm/charts/{yarn,hdfs,sql,spark}-explorer` (и зонтичный `helm/hadoop-explorer` через префикс `<chart>.`) поддерживают оба способа обнаружения целей:

| Параметр | По умолчанию | Что делает | Когда менять |
|---|---|---|---|
| `metrics.podAnnotations` | `true` | Аннотации пода `prometheus.io/scrape: "true"`, `prometheus.io/path: /actuator/prometheus`, `prometheus.io/port: <service.targetPort>` | Отключить, если Prometheus обнаруживает цели только через ServiceMonitor |
| `metrics.serviceMonitor.enabled` | `false` | Создает `ServiceMonitor` (`monitoring.coreos.com/v1`) на порт `http`, путь `/actuator/prometheus` | Включить при Prometheus Operator; без CRD `helm install` завершится ошибкой `no matches for kind "ServiceMonitor"` |
| `metrics.serviceMonitor.interval` | `30s` | Интервал опроса | По требованиям к разрешению графиков |
| `metrics.serviceMonitor.labels` | `{}` | Дополнительные лейблы `ServiceMonitor` | Если Prometheus выбирает ServiceMonitor по лейблу (например, `release: <prometheus_release>`, где `<prometheus_release>` — имя релиза Prometheus Operator) |
| `metrics.allowFrom` | `[]` | Второе правило `ingress` в NetworkPolicy: пускает перечисленные peers на порт приложения | Обязательно при `networkPolicy.enabled: true` (по умолчанию): иначе на порт пускается только неймспейс `ingress-nginx`, и цель в Prometheus будет `DOWN` с `context deadline exceeded` |

Пример для Prometheus в неймспейсе `monitoring`:

```bash
helm upgrade --install hadoop-explorer helm/hadoop-explorer -n hadoop-explorer \
  --set hdfs-explorer.metrics.serviceMonitor.enabled=true \
  --set 'hdfs-explorer.metrics.allowFrom[0].namespaceSelector.matchLabels.kubernetes\.io/metadata\.name=monitoring'
```

Повторите `--set` для `yarn-explorer`, `sql-explorer`, `spark-explorer`.

Проверка:

```bash
kubectl -n hadoop-explorer get servicemonitor
kubectl -n hadoop-explorer exec deploy/<release>-hdfs-explorer -- curl -s localhost:8000/actuator/prometheus | head -n 5
```

`<release>` — имя Helm-релиза. Первая команда показывает по одному `ServiceMonitor` на включенный сервис, вторая — строки `# HELP` и `# TYPE`. Если в образе нет `curl`, проверьте цель в Prometheus UI (**Status** → **Targets**).
````

Имя Deployment `<release>-hdfs-explorer` проверено: `helm template t helm/hadoop-explorer` рендерит `t-hdfs-explorer`.

- [ ] **Step 8: Commit (только по команде пользователя)**

```bash
git add helm/charts/*/values.yaml helm/charts/*/templates/deployment.yaml \
  helm/charts/*/templates/networkpolicy.yaml helm/charts/*/templates/servicemonitor.yaml \
  helm/hadoop-explorer/charts helm/hadoop-explorer/Chart.lock docs/CONFIGURATION.md
git commit -m "feat(helm): annotate pods for Prometheus, add optional ServiceMonitor and scrape NetworkPolicy rule"
```

---

### Task 8: Replicator — скрейп /metrics по scrape-токену и сверка имен метрик

**Files:**
- Modify: `backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/config/ReplicatorProperties.java:21-22,63` (поле и accessors)
- Create: `backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/security/MetricsScrapeAuthenticationFilter.java`
- Modify: `backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/ReplicatorOrchestratorApplication.java` (бин цепочки и `addFilterBefore`)
- Modify: `backend/replicator/orchestrator/src/main/resources/application.yml:127`, `backend/replicator/orchestrator/src/test/resources/application-test.yml:8`
- Modify: `backend/replicator/orchestrator/src/test/java/org/apache/hadoop/explorer/replicator/orchestrator/metrics/ReplicatorMetricsTest.java`
- Modify: `demo/replicator/docker-compose.yml` (окружение `orchestrator`)
- Modify: `demo/monitoring/prometheus/prometheus.yml`, `monitoring/prometheus/prometheus.yml` (задание `hadoop-replicator`)
- Modify: `demo/monitoring/prometheus/alert.rules.yml`, `monitoring/prometheus/alert.rules.yml` (правила `Replication*`, `Kafka*`)
- Modify: `monitoring/grafana/dashboards/hadoop_replicator_overview.json`, `hadoop_replicator_hms_dr.json`, `hadoop_replicator_agents.json`, `hadoop_explorer_overview.json` (панель 506)
- Modify: `docs/replicator-admin-guide.md:1759-1763`, `docs/CONFIGURATION.md` §10.1 и §10.3

**Почему не `/actuator/prometheus` (решение Р6):** `/actuator/prometheus` оркестратора отдает только реестр Micrometer. Метрики `replicator_*` и `kafka_*` формирует текстом `ReplicatorMetricsService.renderReplicatorPrometheusMetrics()`, и их добавляет только `ReplicatorMetricsController` на `/metrics`. Перевод задания на `/actuator/prometheus` оставил бы пустыми все четыре дашборда Replicator, шесть панелей Replicator в обзоре и все правила `Replication*`/`Kafka*`. Открыть `/metrics` анонимно тоже нельзя: аутентификацию на нем ввели намеренно (`ReplicatorMetricsTest`, комментарий в `MetricsScrapeCostTest`: скрейп читает БД, а состав метрик раскрывает топологию ЦОД, имена задач и кластеров). JWT пользователя не подходит: он истекает через `hadoop.security.jwt.expiration-minutes` (480 мин). Поэтому вводится отдельный scrape-токен: Prometheus шлет `Authorization: Basic prometheus:<scrape_token>`, фильтр принимает его только на `GET /metrics` и не дает ролей, так что вызывать API с этой учеткой нельзя. Заголовок `Basic` `CommonAuthFilter` игнорирует (`SecurityTokenExtractor` ищет только `Bearer` и cookie), конфликта нет. Prometheus 2.50 умеет `basic_auth` с `password_file`; произвольные заголовки (`http_headers`) появились только в более поздних версиях.

**Interfaces:**
- Consumes: задание `hadoop-replicator` и алерты из Task 6; раздел 10 `docs/CONFIGURATION.md` из задач 6 и 7.
- Produces:
  - Свойство `hadoop.replicator.metrics-scrape-token` (переменная окружения `REPLICATOR_METRICS_SCRAPE_TOKEN`, по умолчанию пусто — Basic-доступ выключен); `ReplicatorProperties.getMetricsScrapeToken()` / `setMetricsScrapeToken(String)`.
  - `@Component public class MetricsScrapeAuthenticationFilter extends OncePerRequestFilter`, константа `SCRAPE_USERNAME = "prometheus"`.
  - Задание Prometheus `hadoop-replicator` с `basic_auth`, получающее 200 на `/metrics`.

- [ ] **Step 1: Написать падающие тесты доступа по scrape-токену**

В `backend/replicator/orchestrator/src/test/resources/application-test.yml` после строки `agent-secret: "test-orchestrator-agent-secret-0123456789"` добавить:

```yaml
    metrics-scrape-token: "test-metrics-scrape-token-0123456789"
```

В `backend/replicator/orchestrator/src/test/java/org/apache/hadoop/explorer/replicator/orchestrator/metrics/ReplicatorMetricsTest.java` добавить импорты:

```java
import java.nio.charset.StandardCharsets;
import java.util.Base64;
```

и сразу после метода `testMetricsEndpointRequiresAuthentication()` вставить:

```java
    private static final String SCRAPE_TOKEN = "test-metrics-scrape-token-0123456789";

    private static String basic(String username, String password) {
        return "Basic " + Base64.getEncoder()
                .encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("Prometheus читает /metrics по Basic-учетке prometheus:<scrape-token>")
    void testMetricsEndpointAcceptsScrapeToken() throws Exception {
        mockMvc.perform(get("/metrics").header("Authorization", basic("prometheus", SCRAPE_TOKEN)))
                .andExpect(status().isOk())
                .andExpect(content().string(containsString("# TYPE replicator_jobs_total gauge")))
                // Micrometer meters used by the "Orchestrator process" panel of hadoop_replicator_overview.json
                .andExpect(content().string(containsString("process_cpu_usage")))
                .andExpect(content().string(containsString("jvm_memory_used_bytes")));
    }

    @Test
    @DisplayName("Неверный scrape-токен или имя пользователя не дают доступа к /metrics")
    void testMetricsEndpointRejectsWrongScrapeCredentials() throws Exception {
        mockMvc.perform(get("/metrics").header("Authorization", basic("prometheus", "wrong-token")))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(get("/metrics").header("Authorization", basic("admin", SCRAPE_TOKEN)))
                .andExpect(status().isUnauthorized());
        mockMvc.perform(get("/metrics").header("Authorization", "Basic not-base64!"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    @DisplayName("Scrape-токен действует только на /metrics, а не на REST API")
    void testScrapeTokenDoesNotOpenApi() throws Exception {
        mockMvc.perform(get("/api/v1/agents").header("Authorization", basic("prometheus", SCRAPE_TOKEN)))
                .andExpect(status().isUnauthorized());
    }
```

`/api/v1/agents` — `AgentController.java:21`, закрыт правилом `anyRequest().authenticated()`.

- [ ] **Step 2: Запустить тесты и убедиться, что они падают**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/replicator/orchestrator -am -Dtest=ReplicatorMetricsTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: FAIL в `testMetricsEndpointAcceptsScrapeToken`: `Status expected:<200> but was:<401>`; остальные тесты класса зеленые. Корневой реактор с `-am` собирает `proto` и `model` из исходников (AGENTS.md требует этого для модулей Replicator).

- [ ] **Step 3: Добавить свойство scrape-токена**

В `ReplicatorProperties.java` после поля `private String agentSecret;` добавить:

```java
    /**
     * Password of the HTTP Basic user "prometheus" accepted on GET /metrics only.
     * Empty (default) disables Basic access to metrics.
     */
    private String metricsScrapeToken;
```

после метода `setAgentSecret(String)` добавить:

```java
    public String getMetricsScrapeToken() { return metricsScrapeToken; }
    public void setMetricsScrapeToken(String metricsScrapeToken) { this.metricsScrapeToken = metricsScrapeToken; }
```

В `backend/replicator/orchestrator/src/main/resources/application.yml` после строки `agent-secret: "${REPLICATOR_AGENT_SECRET:}"` добавить:

```yaml
    # Prometheus scrape credential for GET /metrics (HTTP Basic prometheus:<token>).
    # Environment only, like the agent secret; empty disables Basic access to metrics.
    metrics-scrape-token: "${REPLICATOR_METRICS_SCRAPE_TOKEN:}"
```

`application-prod.yml` это свойство не переопределяет и наследует значение из `application.yml`.

- [ ] **Step 4: Реализовать фильтр**

Создать `backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/security/MetricsScrapeAuthenticationFilter.java`:

```java
package org.apache.hadoop.explorer.replicator.orchestrator.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.apache.hadoop.explorer.replicator.orchestrator.config.ReplicatorProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.List;

/**
 * Lets Prometheus scrape GET /metrics with HTTP Basic credentials prometheus:&lt;metrics scrape token&gt;.
 * The credential is accepted on /metrics only and carries no role, so it cannot call the REST API.
 */
@Component
public class MetricsScrapeAuthenticationFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(MetricsScrapeAuthenticationFilter.class);

    public static final String SCRAPE_USERNAME = "prometheus";
    private static final String METRICS_PATH = "/metrics";
    private static final String BASIC_PREFIX = "Basic ";

    private final ReplicatorProperties properties;

    public MetricsScrapeAuthenticationFilter(ReplicatorProperties properties) {
        this.properties = properties;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !METRICS_PATH.equals(request.getRequestURI());
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        String expectedToken = properties.getMetricsScrapeToken();
        String header = request.getHeader(HttpHeaders.AUTHORIZATION);

        if (expectedToken != null && !expectedToken.isBlank()
                && header != null && header.regionMatches(true, 0, BASIC_PREFIX, 0, BASIC_PREFIX.length())
                && SecurityContextHolder.getContext().getAuthentication() == null) {
            if (matches(header.substring(BASIC_PREFIX.length()).trim(), expectedToken.trim())) {
                SecurityContextHolder.getContext().setAuthentication(
                        UsernamePasswordAuthenticationToken.authenticated(SCRAPE_USERNAME, null, List.of()));
            } else {
                log.warn("[MetricsAuth] Rejected scrape credentials for {}", request.getRequestURI());
            }
        }

        filterChain.doFilter(request, response);
    }

    private static boolean matches(String encodedCredentials, String expectedToken) {
        byte[] actual;
        try {
            actual = Base64.getDecoder().decode(encodedCredentials);
        } catch (IllegalArgumentException e) {
            return false;
        }
        byte[] expected = (SCRAPE_USERNAME + ":" + expectedToken).getBytes(StandardCharsets.UTF_8);
        // Constant-time comparison, same as AgentSecretAuthenticationFilter
        return MessageDigest.isEqual(expected, actual);
    }
}
```

В `ReplicatorOrchestratorApplication.replicatorSecurityFilterChain` добавить параметр после `agentSecretFilter`:

```java
        org.apache.hadoop.explorer.replicator.orchestrator.security.MetricsScrapeAuthenticationFilter metricsScrapeFilter,
```

и заменить:

```java
            .addFilterBefore(agentSecretFilter, UsernamePasswordAuthenticationFilter.class)
```

на:

```java
            .addFilterBefore(agentSecretFilter, UsernamePasswordAuthenticationFilter.class)
            .addFilterBefore(metricsScrapeFilter, UsernamePasswordAuthenticationFilter.class)
```

Регистрация `@Component` и `addFilterBefore` повторяет `AgentSecretAuthenticationFilter`.

- [ ] **Step 5: Запустить тесты и убедиться, что они проходят**

Run: `JAVA_HOME=$JDK21 mvn -q test -pl backend/replicator/orchestrator -am -Dtest='ReplicatorMetricsTest,OrchestratorIntegrationTest,MetricsScrapeCostTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: PASS, ни одного Failure/Error; `testMetricsEndpointRequiresAuthentication` (анонимный `/metrics` → 401) остается зеленым.

- [ ] **Step 6: Сохранить проверку имен метрик и убедиться, что она падает**

Скрипт сверяет каждое выражение дашбордов Replicator (`hadoop_replicator_*.json` и панели с `id >= 500` в `hadoop_explorer_overview.json`) и правил `Replication*`/`Kafka*` обеих копий `alert.rules.yml` с именами, которые печатает `ReplicatorMetricsService`, и ищет селекторы со значениями лейблов, которых оркестратор не выдает. Во временный файл (в репозиторий не коммитится):

```bash
CHECK=$(mktemp -t replicator-metric-check).py
cat > "$CHECK" <<'EOF'
import json, pathlib, re, sys

root = pathlib.Path(".")
service = root / "backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/metrics/ReplicatorMetricsService.java"
published = set(re.findall(r'"([a-z][a-z0-9_]+)(?:\{| %)', service.read_text(encoding="utf-8")))
# Micrometer meters that ReplicatorMetricsController prepends to /metrics
published |= {"jvm_memory_used_bytes", "process_cpu_usage"}
functions = {"histogram_quantile", "clamp_min", "label_values", "group_left", "group_right"}

def metric_names(expr):
    s = re.sub(r'\{[^}]*\}', '', expr)
    s = re.sub(r'\[[^\]]*\]', '', s)
    s = re.sub(r'"[^"]*"', '', s)
    return {n for n in re.findall(r'\b[a-z_][a-z0-9_]*\b', s) if "_" in n} - functions

exprs = []
dashboards = sorted((root / "monitoring/grafana/dashboards").glob("hadoop_replicator_*.json"))
dashboards.append(root / "monitoring/grafana/dashboards/hadoop_explorer_overview.json")
for f in dashboards:
    stack = list(json.loads(f.read_text(encoding="utf-8"))["panels"])
    while stack:
        p = stack.pop()
        stack.extend(p.get("panels", []))
        if f.name == "hadoop_explorer_overview.json" and p.get("id", 0) < 500:
            continue  # platform panels are checked in Task 6
        exprs += [(f"{f.name}#{p.get('id')}", t["expr"]) for t in p.get("targets", []) if t.get("expr")]
for f in ("monitoring/prometheus/alert.rules.yml", "demo/monitoring/prometheus/alert.rules.yml"):
    text = (root / f).read_text(encoding="utf-8")
    exprs += [(f"{f}:{name}", expr) for name, expr in re.findall(r'- alert: ((?:Replication|Kafka)\w+)\n\s+expr: (.+)', text)]

# Selectors whose label values or semantics the orchestrator does not produce
stale = ['status="STREAMING"', "RUNNING|STREAMING", 'offline|stale"} == 1',
         "sum by (status) (replicator_jobs_total)", "sum by (mode) (replicator_jobs_total)",
         "rate(replicator_jobs_total", "rate((replicator_jobs_total", "== 0 and sum("]
problems = []
for where, expr in exprs:
    problems += [f"{where}: unknown metric {n}" for n in sorted(metric_names(expr) - published)]
    problems += [f"{where}: stale selector {s}" for s in stale if s in expr]
print("\n".join(problems) or f"OK: {len(exprs)} expressions checked")
sys.exit(1 if problems else 0)
EOF
python3 -I "$CHECK"
```

Expected: exit 1 и ровно эти 17 строк (проверено на `main` на 2026-11-07):

```text
hadoop_replicator_agents.json#3: stale selector offline|stale"} == 1
hadoop_replicator_hms_dr.json#3: stale selector status="STREAMING"
hadoop_replicator_overview.json#14: unknown metric process_resident_memory_bytes
hadoop_replicator_overview.json#14: unknown metric process_cpu_seconds_total
hadoop_replicator_overview.json#12: stale selector sum by (mode) (replicator_jobs_total)
hadoop_replicator_overview.json#11: stale selector sum by (status) (replicator_jobs_total)
hadoop_replicator_overview.json#25: stale selector RUNNING|STREAMING
hadoop_explorer_overview.json#506: stale selector sum by (status) (replicator_jobs_total)
monitoring/prometheus/alert.rules.yml:ReplicationHighThrottlingDelay: unknown metric throttling_delay_seconds_total
monitoring/prometheus/alert.rules.yml:ReplicationJobsHighFailureRate: unknown metric replication_jobs_total
monitoring/prometheus/alert.rules.yml:ReplicationJobsHighFailureRate: stale selector rate((replicator_jobs_total
monitoring/prometheus/alert.rules.yml:ReplicationWorkerStarvation: unknown metric active_workers
monitoring/prometheus/alert.rules.yml:ReplicationWorkerStarvation: unknown metric replication_jobs_total
monitoring/prometheus/alert.rules.yml:ReplicationWorkerStarvation: stale selector == 0 and sum(
demo/monitoring/prometheus/alert.rules.yml:ReplicationHighThrottlingDelay: unknown metric throttling_delay_seconds_total
demo/monitoring/prometheus/alert.rules.yml:ReplicationJobsHighFailureRate: unknown metric replication_jobs_total
demo/monitoring/prometheus/alert.rules.yml:ReplicationWorkerStarvation: stale selector == 0 and sum(
```

Что означает каждое расхождение:

| Где | Расхождение | Исправление |
|---|---|---|
| `hadoop_replicator_agents.json` #3 | `replicator_agent_status` равен `1` только для `online` (`ReplicatorMetricsService.java:284`), поэтому `status=~"offline\|stale"} == 1` всегда пусто | `count(... == 0)` |
| `hadoop_replicator_hms_dr.json` #3, `hadoop_replicator_overview.json` #25 | статусов `STREAMING` и `RUNNING` у `HmsJobStatus` нет; потоковый CDC — `ACTIVE` | `status="ACTIVE"`, `status=~"BOOTSTRAPPING\|ACTIVE"` |
| `hadoop_replicator_overview.json` #14 | `process_resident_memory_bytes`, `process_cpu_seconds_total` — имена клиента Prometheus, Micrometer их не публикует | `sum(jvm_memory_used_bytes)`, `process_cpu_usage * 100` |
| `hadoop_replicator_overview.json` #11, #12, `hadoop_explorer_overview.json` #506 | у `replicator_jobs_total` псевдостатусы `SCHEDULED`/`MANUAL` с лейблом `mode` пересекаются с настоящими статусами, сумма по статусам считает задачи дважды | `{mode=""}` для статусов, `{mode!=""}` для режимов |
| `ReplicationHighThrottlingDelay` | `throttling_delay_seconds_total` — удаленный legacy-алиас (тест `testScrapeMetricsEndpoint` проверяет его отсутствие) | `replicator_throttling_delay_seconds_total` |
| `ReplicationJobsHighFailureRate` | `replication_jobs_total` — legacy-алиас; `replicator_jobs_total` — gauge, `rate()` от него бессмыслен | отношение gauge: доля задач в `FAILED` |
| `ReplicationWorkerStarvation` | `active_workers`, `replication_jobs_total` — legacy; `A == 0 and sum(...)` не срабатывает никогда: у левой части есть лейблы `instance`/`job`, у правой нет, и `and` не находит пар | `and on() sum(...)` |

- [ ] **Step 7: Исправить правила Replicator в обеих копиях alert.rules.yml**

В `demo/monitoring/prometheus/alert.rules.yml` и `monitoring/prometheus/alert.rules.yml` заменить три правила `ReplicationHighThrottlingDelay`, `ReplicationJobsHighFailureRate`, `ReplicationWorkerStarvation` целиком на:

```yaml
      - alert: ReplicationHighThrottlingDelay
        expr: rate(replicator_throttling_delay_seconds_total[2m]) > 5
        for: 2m
        labels:
          severity: warning
        annotations:
          summary: "Высокая задержка шейпера полосы в Hadoop gRPC Replicator"
          description: "Воркеры ожидают квоты более 5 секунд в секунду из-за достижения лимита полосы WAN или ЦОД."

      - alert: ReplicationJobsHighFailureRate
        # replicator_jobs_total is a gauge of jobs per status, so this is the share of FAILED jobs, not a rate
        expr: sum(replicator_jobs_total{status="FAILED"}) / sum(replicator_jobs_total{status=~"QUEUED|RUNNING|COMPLETED|FAILED"}) > 0.10
        for: 2m
        labels:
          severity: critical
        annotations:
          summary: "Высокая доля сбоев задач репликации"
          description: "Более 10% задач репликации HDFS находятся в статусе FAILED."

      - alert: ReplicationWorkerStarvation
        expr: replicator_active_workers == 0 and on() sum(replicator_jobs_total{status=~"RUNNING|QUEUED"}) > 0
        for: 2m
        labels:
          severity: warning
        annotations:
          summary: "Отсутствуют активные воркеры при наличии задач репликации"
          description: "В очереди находятся задачи репликации, но ни один воркер gRPC не выполняет передачу."
```

В `monitoring/prometheus/alert.rules.yml` правил Kafka нет; скопировать в конец файла три правила `KafkaReplicationHighLag`, `KafkaReplicationCriticalLag`, `KafkaReplicationJobPaused` дословно из `demo/monitoring/prometheus/alert.rules.yml` (их имена метрик совпадают с публикуемыми). После этого обе копии совпадают.

Run: `diff monitoring/prometheus/alert.rules.yml demo/monitoring/prometheus/alert.rules.yml`
Expected: пустой вывод.

- [ ] **Step 8: Исправить дашборды Replicator**

Run (точечная замена в JSON-тексте, форматирование файлов сохраняется):

```bash
python3 -I - <<'EOF'
import pathlib

base = pathlib.Path("monitoring/grafana/dashboards")
edits = {
    "hadoop_replicator_agents.json": [
        ('count(replicator_agent_status{cluster_id=~\\"$cluster\\", agent_id=~\\"$agent\\", status=~\\"offline|stale\\"} == 1)',
         'count(replicator_agent_status{cluster_id=~\\"$cluster\\", agent_id=~\\"$agent\\"} == 0)'),
    ],
    "hadoop_replicator_hms_dr.json": [
        ('replicator_hms_jobs_total{status=\\"STREAMING\\"}', 'replicator_hms_jobs_total{status=\\"ACTIVE\\"}'),
    ],
    "hadoop_replicator_overview.json": [
        ('sum(replicator_hms_jobs_total{status=~\\"RUNNING|STREAMING|BOOTSTRAPPING\\"})',
         'sum(replicator_hms_jobs_total{status=~\\"BOOTSTRAPPING|ACTIVE\\"})'),
        ('"sum by (status) (replicator_jobs_total)"', '"sum by (status) (replicator_jobs_total{mode=\\"\\"})"'),
        ('"sum by (mode) (replicator_jobs_total)"', '"sum by (mode) (replicator_jobs_total{mode!=\\"\\"})"'),
        ('process_resident_memory_bytes{job=~\\"hadoop-replicator|replicator\\"}',
         'sum(jvm_memory_used_bytes{job=~\\"hadoop-replicator|replicator\\"})'),
        ('rate(process_cpu_seconds_total{job=~\\"hadoop-replicator|replicator\\"}[$__rate_interval]) * 100',
         'process_cpu_usage{job=~\\"hadoop-replicator|replicator\\"} * 100'),
        ('"Memory RSS"', '"JVM memory used"'),
    ],
    "hadoop_explorer_overview.json": [
        ('"sum by (status) (replicator_jobs_total)"', '"sum by (status) (replicator_jobs_total{mode=\\"\\"})"'),
    ],
}
for name, pairs in edits.items():
    path = base / name
    s = path.read_text(encoding="utf-8")
    for old, new in pairs:
        assert s.count(old) == 1, f"{name}: {old}"
        s = s.replace(old, new)
    path.write_text(s, encoding="utf-8")
print("ok")
EOF
```

Expected: `ok`. Легенда `Memory RSS` панели #14 (`Ресурсы процесса Orchestrator (CPU & Memory)`) переименована в `JVM memory used`: `jvm_memory_used_bytes` — память JVM по пулам, а не RSS процесса.

- [ ] **Step 9: Убедиться, что проверка имен проходит**

Run: `python3 -I "$CHECK" && for f in monitoring/grafana/dashboards/*.json; do python3 -I -m json.tool "$f" >/dev/null || echo "invalid $f"; done`
Expected: `OK: N expressions checked` (N — число проверенных выражений) и ни одной строки `invalid`. Если `$CHECK` потерян (новая сессия shell), повторите создание файла из Step 6.

- [ ] **Step 10: Передать scrape-токен Prometheus и оркестратору**

В `demo/replicator/docker-compose.yml` в `environment` сервиса `orchestrator` после строки `HADOOP_REPLICATOR_AGENT_SECRET: ...` добавить:

```yaml
      # Prometheus scrape credential for GET /metrics, see demo/monitoring/prometheus/prometheus.yml
      REPLICATOR_METRICS_SCRAPE_TOKEN: "${DEMO_METRICS_SCRAPE_TOKEN:-demo-replicator-metrics-token-0123456789}"
```

В `demo/monitoring/prometheus/prometheus.yml` заменить задание `hadoop-replicator`:

```yaml
  - job_name: 'hadoop-replicator'
    # GET /metrics needs authentication: HTTP Basic prometheus:<REPLICATOR_METRICS_SCRAPE_TOKEN>
    # (demo value from demo/replicator/docker-compose.yml)
    metrics_path: '/metrics'
    scrape_interval: 5s
    honor_labels: true
    basic_auth:
      username: 'prometheus'
      password: 'demo-replicator-metrics-token-0123456789'
    static_configs:
      - targets:
          - 'replicator-orchestrator:8005'
          - 'host.docker.internal:8005'
        labels:
          app: 'replicator'
          env: 'demo'
```

В `monitoring/prometheus/prometheus.yml` — тот же блок, но `password_file` вместо пароля в открытом виде, `localhost:8005` вместо `host.docker.internal:8005` и `env: 'production'`:

```yaml
  - job_name: 'hadoop-replicator'
    # GET /metrics needs authentication: HTTP Basic prometheus:<REPLICATOR_METRICS_SCRAPE_TOKEN>
    metrics_path: '/metrics'
    scrape_interval: 5s
    honor_labels: true
    basic_auth:
      username: 'prometheus'
      password_file: '/etc/prometheus/secrets/replicator-metrics-scrape-token'
    static_configs:
      - targets:
          - 'replicator-orchestrator:8005'
          - 'localhost:8005'
        labels:
          app: 'replicator'
          env: 'production'
```

Демо-значение токена — того же рода, что демо-секрет агента `demo-replicator-agent-secret-0123456789` в этом же compose-файле.

- [ ] **Step 11: Проверить конфигурацию Prometheus**

Run:

```bash
docker run --rm -v "$PWD/demo/monitoring/prometheus:/etc/prometheus:ro" --entrypoint promtool prom/prometheus:v2.50.0 \
  check config /etc/prometheus/prometheus.yml
mkdir -p "$TMPDIR/prom-secrets" && printf 'dummy' > "$TMPDIR/prom-secrets/replicator-metrics-scrape-token"
docker run --rm -v "$PWD/monitoring/prometheus:/etc/prometheus:ro" \
  -v "$TMPDIR/prom-secrets:/etc/prometheus/secrets:ro" --entrypoint promtool prom/prometheus:v2.50.0 \
  check config /etc/prometheus/prometheus.yml
```

Expected: для обоих файлов `SUCCESS: ... is valid prometheus config file syntax` и `SUCCESS: N rules found`. Пустой файл-заглушка нужен, потому что `promtool` проверяет существование `password_file`.

- [ ] **Step 12: Обновить документацию**

В `docs/replicator-admin-guide.md` заменить блок `> [!IMPORTANT]` раздела 5.1 (строки 1759-1763) на:

````markdown
> [!IMPORTANT]
> Эндпоинт требует аутентификации: анонимный доступ к `/metrics` закрыт, потому что состав
> метрик раскрывает топологию ЦОД, имена кластеров и объемы передач, а каждый опрос читает БД.
> Для Prometheus задайте оркестратору `REPLICATOR_METRICS_SCRAPE_TOKEN`
> (`hadoop.replicator.metrics-scrape-token`) и настройте в задании скрейпа HTTP Basic с
> пользователем `prometheus` и этим токеном. Учетка принимается только на `GET /metrics` и не
> дает доступа к REST API. Пока токен не задан, Basic-доступ выключен. `/actuator/prometheus`
> открыт без аутентификации, но содержит только метрики Micrometer, без `replicator_*` и `kafka_*`.

```yaml
  - job_name: 'hadoop-replicator'
    metrics_path: '/metrics'
    basic_auth:
      username: 'prometheus'
      password_file: '/etc/prometheus/secrets/replicator-metrics-scrape-token'
    static_configs:
      - targets: ['orchestrator:8005']
```

Проверка: `curl -s -u "prometheus:$REPLICATOR_METRICS_SCRAPE_TOKEN" http://orchestrator:8005/metrics | grep -c '^replicator_'` выводит число больше нуля; с неверным токеном `curl -s -o /dev/null -w '%{http_code}' -u prometheus:wrong http://orchestrator:8005/metrics` выводит `401`.
````

В `docs/CONFIGURATION.md`:
- В таблице 10.1 строку `| Оркестратор Replicator | `GET /metrics` | `8005` | аутентифицированный пользователь | Micrometer и `replicator_*`, `kafka_*` |` заменить на:

```markdown
| Оркестратор Replicator | `GET /metrics` | `8005` | пользователь платформы или HTTP Basic `prometheus:<scrape_token>` | Micrometer и `replicator_*`, `kafka_*` |
```

  и под таблицей добавить абзац: `` `<scrape_token>` — значение `REPLICATOR_METRICS_SCRAPE_TOKEN` (`hadoop.replicator.metrics-scrape-token`) оркестратора; учетка действует только на `GET /metrics`, пустое значение выключает Basic-доступ. ``
- В 10.3 абзац `Внимание: задание hadoop-replicator в этих файлах опрашивает GET /metrics оркестратора без учетных данных и получает 401 ...` заменить на:

```markdown
Задание `hadoop-replicator` опрашивает `GET /metrics` оркестратора с HTTP Basic: пользователь `prometheus`, пароль — `REPLICATOR_METRICS_SCRAPE_TOKEN` оркестратора (в демо-стенде `demo-replicator-metrics-token-0123456789`, в `monitoring/prometheus/prometheus.yml` — файл `/etc/prometheus/secrets/replicator-metrics-scrape-token`). При неверном или незаданном токене цель в Prometheus `DOWN` с `server returned HTTP status 401`.
```

- [ ] **Step 13: Прогнать все тесты Replicator**

Run: `JAVA_HOME=$JDK21 mvn -q test -f backend/replicator/pom.xml`
Expected: `BUILD SUCCESS`.

- [ ] **Step 14: Commit (только по команде пользователя)**

```bash
git add backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/config/ReplicatorProperties.java \
  backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/security/MetricsScrapeAuthenticationFilter.java \
  backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/ReplicatorOrchestratorApplication.java \
  backend/replicator/orchestrator/src/main/resources/application.yml \
  backend/replicator/orchestrator/src/test/resources/application-test.yml \
  backend/replicator/orchestrator/src/test/java/org/apache/hadoop/explorer/replicator/orchestrator/metrics/ReplicatorMetricsTest.java \
  demo/replicator/docker-compose.yml demo/monitoring/prometheus monitoring/prometheus \
  monitoring/grafana/dashboards/hadoop_replicator_overview.json \
  monitoring/grafana/dashboards/hadoop_replicator_hms_dr.json \
  monitoring/grafana/dashboards/hadoop_replicator_agents.json \
  monitoring/grafana/dashboards/hadoop_explorer_overview.json \
  docs/replicator-admin-guide.md docs/CONFIGURATION.md
git commit -m "fix(replicator): scrape /metrics with a dedicated token and align alert and dashboard metric names"
```

---

### Task 9: Финальная проверка

**Files:** нет изменений.

**Interfaces:**
- Consumes: результаты задач 1–8.
- Produces: подтверждение, что все тесты, lint и структурные правила проходят.

- [ ] **Step 1: Все Java-тесты на JDK 21**

Run: `make test-java`
Expected: `BUILD SUCCESS` по всем модулям, включая `backend/replicator` (стартер у оркестратора используется, но его собственная `SecurityFilterChain` заменяет стартерную через `@ConditionalOnMissingBean`; `OrchestratorIntegrationTest.actuatorEndpointsSegmentationSecurityTest` должен остаться зеленым).

- [ ] **Step 2: Структурные правила**

Run: `ast-grep scan`
Expected: нет новых нарушений по сравнению с `main` до начала работ.

- [ ] **Step 3: Helm**

Run: `make helm-lint`
Expected: `0 chart(s) failed` для всех пяти чартов.

- [ ] **Step 4: Живая проверка на демо-стенде (по желанию пользователя)**

Run:

```bash
make demo-all          # demo/all includes demo/monitoring (Prometheus + Grafana)
make demo-monitoring-smoke
curl -s 'http://localhost:9090/api/v1/query?query=up%7Bjob%3D~%22hadoop-explorer%7Chadoop-replicator%22%7D'
```

Expected: smoke-скрипт завершается с кодом 0; ответ Prometheus содержит пять результатов со значением `"1"`: yarn, hdfs, sql, spark и `replicator-orchestrator:8005`. Цель `host.docker.internal:8005` остается `0`, если оркестратор не запущен локально вне Docker.

---

## Self-Review

1. Покрытие брифа:
   - Реестр Prometheus и эндпоинт у YARN, HDFS, SQL, Spark — задачи 2–5 (pom + `management.*`).
   - Решение «стартер или per-service» — Р1, вариант А; стартер меняет только доступ (Task 1).
   - Доступ к `/actuator/prometheus` согласован с оркестратором — Р2, Task 1 (публичный prometheus, остальное ADMIN, как `ReplicatorOrchestratorApplication`).
   - Бизнес-метрики, нужные дашбордам и реально считаемые: `hdfs_operations_total`, `hdfs_bytes_transferred_total` (Task 2), `yarn_change_requests_total` (Task 3), `sql_query_duration_seconds` (Task 4), `spark_statement_duration_seconds`, `spark_sessions_active` (Task 5). Непосчитываемые (`hadoop_circuit_breaker_*`, retry, rate limiter, `yarn_queues_active_gauge`) удаляются — Р4, Task 6.
   - `prometheus.yml` (обе копии), алерты, smoke-скрипт, дашборды — Task 6.
   - Helm-аннотации и ServiceMonitor (в чартах их не было) — Task 7, плюс правило NetworkPolicy, без которого скрейп не пройдет.
   - Документация: `docs/*-admin-guide.md` §5.1 — задачи 2–5; `docs/CONFIGURATION.md` §10 — задачи 6, 7 и 8; README, ARCHITECTURE, admin-guide, demo/monitoring/README — Task 6; `docs/replicator-admin-guide.md` §5.1 — Task 8.
   - Replicator (дополнение координатора): 401 задания `hadoop-replicator` — Р6 и Task 8 (scrape-токен вместо `/actuator/prometheus`, обоснование в Р6 и в начале Task 8); сверка имен в demo-копии `alert.rules.yml` и дашбордах Replicator — Task 8 Steps 6–9 со скриптом-проверкой, падающим на 17 расхождениях до исправления и проходящим после (прогон исправлений проверен на копии файлов).
2. Плейсхолдеры: единственная ссылка на перенос текста — таблица `replicator_*` в Task 6 Step 11, которую исполнитель копирует дословно из существующего файла (`docs/CONFIGURATION.md`, строки 1058-1076). Цели `demo-all`, `demo-monitoring-smoke`, `helm-lint`, `test-java` в `Makefile` есть.
3. Согласованность имен: `MeteredHdfsClient.OPERATIONS_METRIC`/`BYTES_METRIC`, `ChangeRequestMetrics.CHANGE_REQUESTS_METRIC`/`recordTransition(String, ChangeRequestStatus)`, `SqlQueryMetrics.QUERY_DURATION_METRIC`/`recordQuery(ClusterConfig, String, long)`, `SparkMetrics.STATEMENT_DURATION_METRIC`/`ACTIVE_SESSIONS_METRIC`/`FINISHED_SESSION_STATUSES`/`recordStatement(String, String, String, long)`/`refreshActiveSessions()`, `SparkSessionRepository.ActiveSessionCount`/`countByClusterAndKindExcludingStatuses(List<String>)`, `ReplicatorProperties.getMetricsScrapeToken()`/`MetricsScrapeAuthenticationFilter.SCRAPE_USERNAME`, токен `test-metrics-scrape-token-0123456789` (тест и `application-test.yml`), демо-токен `demo-replicator-metrics-token-0123456789` (compose и `prometheus.yml`) — одинаковы в тестах, реализации и Interfaces. Prometheus-имена в тестах, дашбордах, алертах и документации совпадают.
4. Известные риски, вынесенные в текст: имя LongTaskTimer `http_server_requests_active_seconds_active_count` проверяется тестом Task 2 с инструкцией на случай расхождения; инструкции Spark считаются на mock-движке; `engine` у SQL — тип из конфигурации; ORC/Parquet-предпросмотр на `NativeHdfsClient` не попадает в метрики HDFS; Ingress публикует `/actuator/prometheus` (Р2); scrape-токен Replicator — новый секрет, который надо завести в окружении оркестратора и Prometheus (Р6); `rate(replicator_bytes_total{status="IN_PROGRESS"})` в обзоре Replicator считает скорость по немонотонной сумме байтов выполняемых задач — это семантика метрики, Task 8 ее не меняет.
