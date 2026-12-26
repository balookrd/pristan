# Точечные исправления корректности: план реализации

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Закрыть четыре независимых расхождения между кодом, конфигурацией и документацией: неработающий rate limiter стартера, приблизительный разбор cron в оркестраторе репликатора, ложный Javadoc о заимствовании полосы в `TokenBucketThrottler` и мертвый каталог `frontend/common/types/generated`.

**Architecture:** Rate limiter подключается сервлетным фильтром `RateLimitFilter` из `common-security-starter`, зарегистрированным через `FilterRegistrationBean` сразу после `springSecurityFilterChain`: так он работает и со штатной цепочкой стартера, и с собственной цепочкой оркестратора (`ReplicatorOrchestratorApplication.replicatorSecurityFilterChain`). Cron разбирается новым классом `CronSchedule` поверх Spring `CronExpression`; невалидные выражения отклоняются при создании и правке задачи (HTTP 400), а существующие записи сверяются при старте `ScheduleReconciler`. Throttler и фронтенд меняются только в документации и удалением мертвого кода.

**Tech Stack:** Java 21, Spring Boot 3.3.4 (Spring Framework 6.1.13, Spring Security 6.3.3), Bucket4j 8.10.1, Caffeine 3.1.8, JUnit 5 + MockMvc + Mockito, H2; Svelte 5 + Vitest.

## Global Constraints

- Только JDK 21. Прямой `mvn` запускать с `JAVA_HOME` на JDK 21. На этой машине: `export JAVA_HOME=$HOME/Library/Java/JavaVirtualMachines/liberica-21.0.12.1` (по умолчанию `mvn` берет JDK 26). Цели `make test-*` находят JDK 21 сами, проверка — `make check-jdk21`.
- Отдельный модуль репликатора тестируется только через реактор: `mvn test -f backend/replicator/pom.xml -pl orchestrator -am`. С `-Dtest=...` добавлять `-Dsurefire.failIfNoSpecifiedTests=false`, иначе модули `proto`/`model` упадут на «No tests matching pattern».
- Изоляция сервисов: задачи 1–3 трогают только `backend/common-security-starter` (+ прогон всех сервисов для регрессии), задачи 4–7 — только `backend/replicator/orchestrator`, задача 8 — только `frontend/`.
- Не читать `data/`, `node_modules/`, `target/`, `dist/`, lock-файлы целиком. Для Java-структуры использовать `./scripts/java-index-query.sh class|method|call <Name>`.
- Работа прямо в `main`, без feature-веток и worktree.
- Коммит в конце задачи — только по команде пользователя. Сообщения коммитов на английском, без трейлеров `Co-Authored-By` и без пометок Claude/Claude Code.
- Комментарии в коде и Javadoc — на английском. Тексты для пользователя (сообщения исключений, JSON `detail`, `@DisplayName` тестов) — на русском, как в модулях сейчас.
- Тесты Java — в `src/test/java` в пакетах модулей (Maven-раскладка проекта): стартер кладет тесты в `org.apache.hadoop.explorer.common`, оркестратор — в подпакеты по функциям.
- Документация только на русском (EN-пар не заводить), стиль по `~/.claude/tech-docs-style.md`; документацию править в той же задаче, где меняется поведение.

---

## Решения, нужные от владельца

Задачи ниже написаны по рекомендуемым вариантам (отмечены «Рекомендация»). Если выбран другой вариант, правится указанная задача.

### Р1. Объем и значения ограничения частоты (задачи 2–3)

`hadoop.security.rate-limiter.enabled` сейчас по умолчанию `true`, но ни на что не влияет. После подключения фильтра лимиты включатся во всех сервисах, где ключ не выставлен в `false` (выключен только в `backend/yarn/src/test/resources/application.yml`, `backend/yarn/src/main/resources/application-mock.yml`, `demo/yarn/application-demo.yml`).

| Вариант | Что ограничивается | Последствия |
|---|---|---|
| А. Рекомендация | Два уровня: `LOGIN` — `POST /api/v1/auth/login` и `GET /api/v1/auth/sso` по IP клиента (10 подряд, 30 в минуту); `API` — остальные `/api/*` по имени пользователя, анонимные по IP (100 подряд, 600 в минуту, текущие значения ключей) | Перебор паролей с одного IP упирается в 30 попыток в минуту и не доходит до LDAP. UI с несколькими вкладками и частым опросом может упереться в 10 запросов/с на пользователя — увидит 429 |
| Б | Только `LOGIN`, `API` не ограничивается | Нет риска 429 для UI и скриптов, но нет защиты от одного пользователя, перегружающего RM/NameNode через Explorer |
| В | Как А, но `enabled: false` по умолчанию | Поведение сервисов не меняется до явного включения; защита по умолчанию отсутствует |

### Р2. Ключ корзины входа (задача 3)

- Рекомендация: только IP клиента. Перебор по многим логинам с одного IP (password spraying) ограничен.
- Альтернатива: IP + имя пользователя. Пользователи за общим NAT не мешают друг другу, но перебор по разным логинам с одного IP не ограничен.
- В обоих вариантах за обратным прокси без `trusted-proxies` все клиенты получат IP прокси и одну корзину на всех. Для продуктива `trusted-proxies` обязателен.

### Р3. Первый запуск задачи по расписанию (задача 5)

Сейчас `JobService.createJob` (строка 178) ставит `next_run_at = now`: задача с `0 0 * * *`, созданная в 14:00, сразу запускается в 14:00 (комментарий в коде говорит, что это намеренно).

- Рекомендация: первый запуск — в ближайшее срабатывание выражения. Ночной бэкап не грузит WAN днем в момент создания. Немедленный запуск остается кнопкой «Запустить задачу» (`POST /api/v1/jobs/{id}/start`).
- Альтернатива: сохранить немедленный первый запуск; в задаче 5 оставить `entity.setNextRunAt(Instant.now())` и убрать тест `createScheduledJobPlansFirstRunAtNextCronMatch`.

### Р4. Часовой пояс календарных выражений (задача 4)

- Рекомендация: новый ключ `hadoop.replicator.scheduler.time-zone`, по умолчанию `UTC` (руководство пользователя уже пишет «00:00 UTC»). Неверное имя пояса останавливает старт оркестратора.
- Альтернатива: системный пояс JVM — расписание поедет при переносе пода в другой регион.

### Р5. Существующие записи с невалидным cron (задача 6)

Сейчас такие задачи запускаются каждый час. SQL-миграцией Flyway cron не проверить, поэтому сверка делается Java-кодом при старте.

- Рекомендация: снять расписание (`is_scheduled = false`, статус `SCHEDULED` → `STOPPED`, причина в `message`, WARN в логе). Оператор видит задачу и исправляет выражение.
- Альтернатива 1: оставить запуск раз в час с WARN — сохраняет нынешнее (ошибочное) поведение.
- Альтернатива 2: падать на старте — один невалидный ряд блокирует весь оркестратор.

### Р6. Формат выражений (задача 4)

- Рекомендация: принимать 5 полей стандартного cron, макросы Spring (`@yearly`, `@annually`, `@monthly`, `@weekly`, `@daily`, `@midnight`, `@hourly`), `@minutely`, интервалы `@every_<N>s|m|h` (их шлет UI: `@every_5m`, `@every_15m`) и устаревшую форму `every_<N>s`. Интервал меньше 5 секунд поднимается до 5 (тик планировщика). 6 полей (с секундами) отклоняются.
- Отличие от Vixie cron: если заданы и день месяца, и день недели, Spring требует совпадения обоих (`0 0 13 * 5` — только пятница 13-е). Проверено на spring-context 6.1.13: от 2026-10-08 следующее срабатывание `0 0 0 13 * FRI` — 2026-11-13.

### Р7. Заимствование полосы в `TokenBucketThrottler` (задача 7)

Факт: `requestTokens` ставит классам жесткие потолки 60% (HDFS, `dcHdfsBuckets`) и 40% (Kafka, `dcKafkaBuckets`) лимита канала DC-DC; простаивающую долю другой класс не забирает. Javadoc и `docs/replicator-admin-guide.md` (раздел 8.4, пункт 3) обещают заимствование до 100%. Дополнительно: `TopologyRegistry.getDcLimit` без явной настройки возвращает 100 МБ/с, поэтому на ненастроенном канале HDFS упирается в 60 МБ/с на узел оркестратора.

| Вариант | Что меняется | Последствия |
|---|---|---|
| А. Рекомендация | Исправить Javadoc и документацию, закрепить потолки тестом | Поведение WAN не меняется. Авторасчет Kafka (`KafkaAutoBandwidthTest`, «40% квоты») остается согласованным с троттлером |
| Б | Реализовать borrowing: класс без запросов за последние N секунд не держит долю, активный класс ограничен только корзиной канала | HDFS при простое Kafka получает до 100% канала. Нужно оценивать «простой» по каждому узлу Active-Active пула, менять авторасчет полосы Kafka и пересогласовывать с сетевиками каналы, рассчитанные на 60%. Отдельный план |

### Р8. `frontend/common/types/generated` (задача 8)

- Рекомендация: удалить каталог, реэкспорт из `frontend/common/types/index.ts`, dev-зависимость `openapi-typescript` и упоминания в `README.md`, `AGENTS.md`, `frontend/common/README.md`.
- Альтернатива: подключить springdoc во все сервисы и цель `make generate-types` — отдельная работа, файлы сейчас не соответствуют Java API (сгенерированы со старого бэкенда, например `login_api_v1_auth_login_post`).

---

## Карта файлов

| Файл | Задача | Ответственность |
|---|---|---|
| `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/security/ClientIpResolver.java` (new) | 1 | IP клиента с учетом `X-Forwarded-For` только от доверенных прокси |
| `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/config/CommonSecurityProperties.java` | 1, 2 | Новые ключи `rate-limiter.trusted-proxies`, `login.*`, `max-tracked-keys` |
| `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/resilience/RateLimiterService.java` | 2 | Уровни `LOGIN`/`API`, `Retry-After`, ограниченный кэш корзин |
| `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/security/RateLimitFilter.java` (new) | 3 | Ответ 429 + `Retry-After` |
| `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/autoconfigure/CommonSecurityAutoConfiguration.java` | 1, 3 | Бины `ClientIpResolver`, регистрация фильтра |
| `backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/scheduler/CronSchedule.java` (new) | 4 | Разбор и вычисление следующего запуска |
| `.../scheduler/InvalidCronExpressionException.java` (new) | 4 | Ошибка разбора (подкласс `IllegalArgumentException`) |
| `.../scheduler/ReplicationScheduler.java` | 4 | Тик на `CronSchedule`, отключение невалидных расписаний |
| `.../config/ReplicatorProperties.java` | 4 | `scheduler.time-zone` |
| `.../service/JobService.java`, `.../controller/JobController.java` | 5 | Валидация, 400, первый запуск |
| `.../scheduler/ScheduleReconciler.java` (new), `.../repository/JobRepository.java` | 6 | Сверка существующих записей при старте |
| `.../throttler/TokenBucketThrottler.java` | 7 | Javadoc |
| `frontend/common/types/*`, `frontend/package.json` | 8 | Удаление мертвых типов |

---

### Task 1: `ClientIpResolver` и ключ `trusted-proxies`

**Files:**
- Create: `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/security/ClientIpResolver.java`
- Modify: `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/config/CommonSecurityProperties.java:502-530` (класс `RateLimiterProperties`)
- Modify: `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/autoconfigure/CommonSecurityAutoConfiguration.java:129-133` (рядом с бином `rateLimiterService`)
- Test: `backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/ClientIpResolverTest.java`

**Interfaces:**
- Produces: `public ClientIpResolver(List<String> trustedProxies)` (бросает `IllegalArgumentException` на имени хоста или невалидном CIDR — проверено на Spring Security 6.3.3: «ipAddress proxy.corp.local doesn't look like an IP Address»); `public String resolve(HttpServletRequest request)`; `CommonSecurityProperties.RateLimiterProperties#getTrustedProxies(): List<String>`; бин `ClientIpResolver` в автоконфигурации.

- [ ] **Step 1: Write the failing test**

```java
package org.apache.hadoop.explorer.common;

import org.apache.hadoop.explorer.common.security.ClientIpResolver;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ClientIpResolverTest {

    private static MockHttpServletRequest request(String peer, String forwardedFor) {
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.setRemoteAddr(peer);
        if (forwardedFor != null) {
            request.addHeader("X-Forwarded-For", forwardedFor);
        }
        return request;
    }

    @Test
    @DisplayName("Без доверенных прокси X-Forwarded-For игнорируется")
    void ignoresForwardedForWithoutTrustedProxies() {
        ClientIpResolver resolver = new ClientIpResolver(List.of());
        assertEquals("203.0.113.7", resolver.resolve(request("203.0.113.7", "198.51.100.1")));
    }

    @Test
    @DisplayName("От недоверенного адреса X-Forwarded-For игнорируется")
    void ignoresForwardedForFromUntrustedPeer() {
        ClientIpResolver resolver = new ClientIpResolver(List.of("10.0.0.0/8"));
        assertEquals("203.0.113.7", resolver.resolve(request("203.0.113.7", "198.51.100.1")));
    }

    @Test
    @DisplayName("От доверенного прокси клиент — крайний справа недоверенный адрес")
    void returnsRightmostUntrustedHop() {
        ClientIpResolver resolver = new ClientIpResolver(List.of("10.0.0.0/8"));
        assertEquals("198.51.100.23",
            resolver.resolve(request("10.0.0.5", "6.6.6.6, 198.51.100.23, 10.1.2.3")));
    }

    @Test
    @DisplayName("Если все адреса доверенные, клиент — крайний слева")
    void returnsLeftmostWhenAllHopsTrusted() {
        ClientIpResolver resolver = new ClientIpResolver(List.of("10.0.0.0/8"));
        assertEquals("10.9.9.9", resolver.resolve(request("10.0.0.5", "10.9.9.9, 10.1.1.1")));
    }

    @Test
    @DisplayName("Не-IP значение в цепочке останавливает разбор")
    void stopsAtMalformedHop() {
        ClientIpResolver resolver = new ClientIpResolver(List.of("10.0.0.0/8"));
        assertEquals("10.0.0.5", resolver.resolve(request("10.0.0.5", "198.51.100.1, not-an-ip")));
    }

    @Test
    @DisplayName("IPv6: доверенная подсеть и адрес клиента")
    void supportsIpv6() {
        ClientIpResolver resolver = new ClientIpResolver(List.of("fd00::/8"));
        assertEquals("2001:db8::42", resolver.resolve(request("fd00::1", "2001:db8::42")));
    }

    @Test
    @DisplayName("Имя хоста в trusted-proxies — ошибка конфигурации")
    void rejectsHostNameInConfig() {
        assertThrows(IllegalArgumentException.class, () -> new ClientIpResolver(List.of("proxy.corp.local")));
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn test -f backend/common-security-starter/pom.xml -Dtest=ClientIpResolverTest`
Expected: `COMPILATION ERROR` … `package org.apache.hadoop.explorer.common.security does not contain ClientIpResolver` / `cannot find symbol`.

- [ ] **Step 3: Write minimal implementation**

`ClientIpResolver.java`:

```java
package org.apache.hadoop.explorer.common.security;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.security.web.util.matcher.IpAddressMatcher;

import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Resolves the client address used as a rate-limit key.
 *
 * <p>{@code X-Forwarded-For} is honoured only when the direct peer is a trusted proxy. The header
 * is walked right to left; the first hop that is not a trusted proxy is the client. A hop that is
 * not an IP literal stops the walk. Any other peer is keyed by its socket address, so a client
 * cannot choose its own key by forging the header.
 */
public class ClientIpResolver {

    static final String FORWARDED_FOR = "X-Forwarded-For";

    private static final Pattern IPV4 = Pattern.compile("^(\\d{1,3})\\.(\\d{1,3})\\.(\\d{1,3})\\.(\\d{1,3})$");
    private static final Pattern IPV6 = Pattern.compile("^[0-9a-fA-F:.]+$");

    private final List<IpAddressMatcher> trustedProxies;

    public ClientIpResolver(List<String> trustedProxies) {
        this.trustedProxies = trustedProxies == null ? List.of() : trustedProxies.stream()
            .map(String::trim)
            .filter(entry -> !entry.isEmpty())
            .map(IpAddressMatcher::new)
            .toList();
    }

    public String resolve(HttpServletRequest request) {
        String peer = request.getRemoteAddr();
        if (!isTrusted(peer)) {
            return peer;
        }
        String header = request.getHeader(FORWARDED_FOR);
        if (header == null || header.isBlank()) {
            return peer;
        }
        String[] hops = header.split(",");
        String candidate = peer;
        for (int i = hops.length - 1; i >= 0; i--) {
            String hop = hops[i].trim();
            if (!isIpLiteral(hop)) {
                break;
            }
            candidate = hop;
            if (!isTrusted(hop)) {
                break;
            }
        }
        return candidate;
    }

    private boolean isTrusted(String address) {
        if (!isIpLiteral(address)) {
            return false;
        }
        for (IpAddressMatcher matcher : trustedProxies) {
            try {
                if (matcher.matches(address)) {
                    return true;
                }
            } catch (IllegalArgumentException e) {
                return false;
            }
        }
        return false;
    }

    static boolean isIpLiteral(String value) {
        if (value == null || value.isEmpty()) {
            return false;
        }
        Matcher v4 = IPV4.matcher(value);
        if (v4.matches()) {
            for (int group = 1; group <= 4; group++) {
                if (Integer.parseInt(v4.group(group)) > 255) {
                    return false;
                }
            }
            return true;
        }
        return value.indexOf(':') >= 0 && IPV6.matcher(value).matches();
    }
}
```

В `CommonSecurityProperties.RateLimiterProperties` (после поля `burstCapacity`, строка 505) добавить поле и аксессоры:

```java
        /** IPs or CIDRs of reverse proxies whose X-Forwarded-For header is trusted. */
        private List<String> trustedProxies = new ArrayList<>();

        public List<String> getTrustedProxies() {
            return trustedProxies;
        }

        public void setTrustedProxies(List<String> trustedProxies) {
            this.trustedProxies = trustedProxies;
        }
```

(`List`/`ArrayList` уже импортированы в файле, строки 5–7.)

В `CommonSecurityAutoConfiguration` после бина `rateLimiterService` (строка 133):

```java
    @Bean
    @ConditionalOnMissingBean
    public ClientIpResolver clientIpResolver(CommonSecurityProperties properties) {
        return new ClientIpResolver(properties.getRateLimiter().getTrustedProxies());
    }
```

(`ClientIpResolver` попадает под существующий `import org.apache.hadoop.explorer.common.security.*;`.)

- [ ] **Step 4: Run test to verify it passes**

Run: `mvn test -f backend/common-security-starter/pom.xml -Dtest=ClientIpResolverTest`
Expected: `Tests run: 7, Failures: 0, Errors: 0` и `BUILD SUCCESS`.

- [ ] **Step 5: Commit (только по команде пользователя)**

```bash
git add backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/security/ClientIpResolver.java \
  backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/config/CommonSecurityProperties.java \
  backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/autoconfigure/CommonSecurityAutoConfiguration.java \
  backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/ClientIpResolverTest.java
git commit -m "feat(security): resolve client IP honouring X-Forwarded-For only from trusted proxies"
```

---

### Task 2: уровни `LOGIN`/`API`, `Retry-After` и ограниченный кэш в `RateLimiterService`

**Files:**
- Modify: `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/resilience/RateLimiterService.java` (целиком, 50 строк)
- Modify: `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/config/CommonSecurityProperties.java` (класс `RateLimiterProperties`)
- Test: `backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/RateLimiterServiceTest.java`

**Interfaces:**
- Consumes: ничего из задачи 1.
- Produces: `RateLimiterService.Tier { LOGIN, API }`; `record RateLimiterService.Decision(boolean allowed, long retryAfterSeconds)`; `public Decision tryConsume(Tier tier, String key)`; сохраняется `public boolean tryAcquire(String key)` (уровень `API`). Ключи конфигурации: `hadoop.security.rate-limiter.login.requests-per-minute` (30), `login.burst-capacity` (10), `max-tracked-keys` (100000).

- [ ] **Step 1: Write the failing test** — добавить в `RateLimiterServiceTest` (существующий тест `shouldEnforceRateLimit` не трогать):

```java
    @Test
    @DisplayName("Корзина входа независима от корзины API и сообщает Retry-After")
    void loginTierIsSeparateAndReportsRetryAfter() {
        CommonSecurityProperties props = new CommonSecurityProperties();
        props.getRateLimiter().setEnabled(true);
        props.getRateLimiter().getLogin().setBurstCapacity(2);
        props.getRateLimiter().getLogin().setRequestsPerMinute(30);

        RateLimiterService limiter = new RateLimiterService(props);
        String key = "ip:10.0.0.7";

        assertTrue(limiter.tryConsume(RateLimiterService.Tier.LOGIN, key).allowed());
        assertTrue(limiter.tryConsume(RateLimiterService.Tier.LOGIN, key).allowed());
        RateLimiterService.Decision denied = limiter.tryConsume(RateLimiterService.Tier.LOGIN, key);
        assertFalse(denied.allowed());
        // 30 per minute refills one token every 2 seconds
        assertTrue(denied.retryAfterSeconds() >= 1 && denied.retryAfterSeconds() <= 2,
            "Retry-After: " + denied.retryAfterSeconds());

        assertTrue(limiter.tryConsume(RateLimiterService.Tier.API, key).allowed());
    }

    @Test
    @DisplayName("При enabled=false все запросы проходят")
    void disabledLimiterAllowsEverything() {
        CommonSecurityProperties props = new CommonSecurityProperties();
        props.getRateLimiter().setEnabled(false);
        props.getRateLimiter().getLogin().setBurstCapacity(1);

        RateLimiterService limiter = new RateLimiterService(props);
        for (int i = 0; i < 5; i++) {
            RateLimiterService.Decision decision = limiter.tryConsume(RateLimiterService.Tier.LOGIN, "ip:10.0.0.8");
            assertTrue(decision.allowed());
            assertEquals(0, decision.retryAfterSeconds());
        }
    }
```

Добавить импорт `import static org.junit.jupiter.api.Assertions.assertEquals;`.

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn test -f backend/common-security-starter/pom.xml -Dtest=RateLimiterServiceTest`
Expected: `COMPILATION ERROR` … `cannot find symbol: method getLogin()` и `symbol: class Tier`.

- [ ] **Step 3: Write minimal implementation**

В `RateLimiterProperties` добавить:

```java
        private LoginLimitProperties login = new LoginLimitProperties();
        /** Upper bound of buckets kept in memory per tier; idle buckets expire after 10 minutes. */
        private long maxTrackedKeys = 100_000;

        public LoginLimitProperties getLogin() {
            return login;
        }

        public void setLogin(LoginLimitProperties login) {
            this.login = login;
        }

        public long getMaxTrackedKeys() {
            return maxTrackedKeys;
        }

        public void setMaxTrackedKeys(long maxTrackedKeys) {
            this.maxTrackedKeys = maxTrackedKeys;
        }

        /** Limits for /api/v1/auth/login and /api/v1/auth/sso, keyed by client IP. */
        public static class LoginLimitProperties {
            private int requestsPerMinute = 30;
            private int burstCapacity = 10;

            public int getRequestsPerMinute() {
                return requestsPerMinute;
            }

            public void setRequestsPerMinute(int requestsPerMinute) {
                this.requestsPerMinute = requestsPerMinute;
            }

            public int getBurstCapacity() {
                return burstCapacity;
            }

            public void setBurstCapacity(int burstCapacity) {
                this.burstCapacity = burstCapacity;
            }
        }
```

`RateLimiterService.java` заменить целиком:

```java
package org.apache.hadoop.explorer.common.resilience;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.github.bucket4j.Bandwidth;
import io.github.bucket4j.Bucket;
import io.github.bucket4j.ConsumptionProbe;
import org.apache.hadoop.explorer.common.config.CommonSecurityProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Token Bucket rate limiter (Bucket4j) with one bucket per key and tier.
 *
 * <p>Buckets live in a bounded Caffeine cache: a bucket idle for 10 minutes is dropped, which is
 * safe while a bucket refills completely in less than that (10 / 30 per minute for LOGIN,
 * 100 / 600 per minute for API by default). The bound keeps memory flat when keys are spoofed.
 */
public class RateLimiterService {

    public enum Tier { LOGIN, API }

    public record Decision(boolean allowed, long retryAfterSeconds) {
        static final Decision ALLOWED = new Decision(true, 0);
    }

    private static final Logger log = LoggerFactory.getLogger(RateLimiterService.class);
    private static final Duration IDLE_EXPIRY = Duration.ofMinutes(10);

    private final CommonSecurityProperties properties;
    private final Map<Tier, Cache<String, Bucket>> buckets = new EnumMap<>(Tier.class);

    public RateLimiterService(CommonSecurityProperties properties) {
        this.properties = properties;
        long maxKeys = properties.getRateLimiter().getMaxTrackedKeys();
        for (Tier tier : Tier.values()) {
            buckets.put(tier, Caffeine.newBuilder()
                .maximumSize(maxKeys)
                .expireAfterAccess(IDLE_EXPIRY)
                .build());
        }
    }

    /** API-tier check kept for callers that only need a yes/no answer. */
    public boolean tryAcquire(String key) {
        return tryConsume(Tier.API, key).allowed();
    }

    public Decision tryConsume(Tier tier, String key) {
        if (!properties.getRateLimiter().isEnabled()) {
            return Decision.ALLOWED;
        }
        Bucket bucket = buckets.get(tier).get(key, k -> createBucket(tier));
        ConsumptionProbe probe = bucket.tryConsumeAndReturnRemaining(1);
        if (probe.isConsumed()) {
            return Decision.ALLOWED;
        }
        long retryAfter = Math.max(1,
            TimeUnit.NANOSECONDS.toSeconds(probe.getNanosToWaitForRefill() + 999_999_999L));
        log.warn("Rate limit exceeded: tier={}, key={}, retry_after={}s", tier, key, retryAfter);
        return new Decision(false, retryAfter);
    }

    private Bucket createBucket(Tier tier) {
        CommonSecurityProperties.RateLimiterProperties cfg = properties.getRateLimiter();
        int perMinute = tier == Tier.LOGIN ? cfg.getLogin().getRequestsPerMinute() : cfg.getRequestsPerMinute();
        int burst = tier == Tier.LOGIN ? cfg.getLogin().getBurstCapacity() : cfg.getBurstCapacity();
        return Bucket.builder()
            .addLimit(Bandwidth.builder()
                .capacity(burst)
                .refillGreedy(perMinute, Duration.ofMinutes(1))
                .build())
            .build();
    }
}
```

API Bucket4j проверен на 8.10.1: `Bandwidth.builder().capacity(2).refillGreedy(30, Duration.ofMinutes(1))` после двух списаний дает `isConsumed()=false`, `getNanosToWaitForRefill()≈1995000000`.

- [ ] **Step 4: Run test to verify it passes**

Run: `mvn test -f backend/common-security-starter/pom.xml -Dtest=RateLimiterServiceTest`
Expected: `Tests run: 3, Failures: 0, Errors: 0`, `BUILD SUCCESS`.

- [ ] **Step 5: Commit (только по команде пользователя)**

```bash
git add backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/resilience/RateLimiterService.java \
  backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/config/CommonSecurityProperties.java \
  backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/RateLimiterServiceTest.java
git commit -m "feat(security): add login/api rate-limit tiers with Retry-After and bounded buckets"
```

---

### Task 3: фильтр `RateLimitFilter` (429 + `Retry-After`), регистрация и документация

**Files:**
- Create: `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/security/RateLimitFilter.java`
- Modify: `backend/common-security-starter/src/main/java/org/apache/hadoop/explorer/common/autoconfigure/CommonSecurityAutoConfiguration.java` (новый бин `rateLimitFilterRegistration`)
- Test: `backend/common-security-starter/src/test/java/org/apache/hadoop/explorer/common/RateLimitFilterIntegrationTest.java`
- Docs: `docs/CONFIGURATION.md:219-227`, `docs/ARCHITECTURE.md:99` и `:123`, `backend/common-security-starter/README.md:39` и `:133-136`

**Interfaces:**
- Consumes: `ClientIpResolver#resolve(HttpServletRequest)` (задача 1); `RateLimiterService#tryConsume(Tier, String)`, `Decision` (задача 2).
- Produces: `public RateLimitFilter(RateLimiterService rateLimiter, ClientIpResolver clientIpResolver)`; бин `FilterRegistrationBean<RateLimitFilter> rateLimitFilterRegistration` с порядком `SecurityProperties.DEFAULT_FILTER_ORDER + 10` (−90) и шаблоном `/api/*`.

Почему сервлетный фильтр, а не `addFilterBefore` в `securityFilterChain`: оркестратор объявляет свою цепочку `replicatorSecurityFilterChain`, и бин стартера (`@ConditionalOnMissingBean`) там не создается. Фильтр с порядком −90 выполняется внутри `springSecurityFilterChain` (−100) после аутентификации, поэтому в `SecurityContextHolder` уже есть пользователь, и он работает в обеих цепочках.

- [ ] **Step 1: Write the failing test**

```java
package org.apache.hadoop.explorer.common;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.hadoop.explorer.common.model.LoginRequest;
import org.apache.hadoop.explorer.common.model.TokenResponse;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.springframework.test.web.servlet.request.RequestPostProcessor;

import static org.hamcrest.Matchers.matchesPattern;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(classes = TestApplication.class, properties = {
    "hadoop.security.rate-limiter.enabled=true",
    "hadoop.security.rate-limiter.login.burst-capacity=2",
    "hadoop.security.rate-limiter.login.requests-per-minute=1",
    "hadoop.security.rate-limiter.burst-capacity=3",
    "hadoop.security.rate-limiter.requests-per-minute=1",
    "hadoop.security.rate-limiter.trusted-proxies=10.0.0.1"
})
@AutoConfigureMockMvc
class RateLimitFilterIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    private static RequestPostProcessor from(String ip) {
        return request -> {
            request.setRemoteAddr(ip);
            return request;
        };
    }

    private ResultActions login(String peer, String forwardedFor) throws Exception {
        MockHttpServletRequestBuilder request = post("/api/v1/auth/login")
            .with(from(peer))
            .contentType(MediaType.APPLICATION_JSON)
            .content(objectMapper.writeValueAsString(new LoginRequest("admin", "any-password")));
        if (forwardedFor != null) {
            request.header("X-Forwarded-For", forwardedFor);
        }
        return mockMvc.perform(request);
    }

    @Test
    @DisplayName("Вход ограничивается по IP клиента: 429 с Retry-After, другой IP проходит")
    void loginIsLimitedPerClientIp() throws Exception {
        login("192.0.2.10", null).andExpect(status().isOk());
        login("192.0.2.10", null).andExpect(status().isOk());
        login("192.0.2.10", null)
            .andExpect(status().isTooManyRequests())
            .andExpect(header().string("Retry-After", matchesPattern("\\d+")))
            .andExpect(jsonPath("$.status").value(429));

        login("192.0.2.11", null).andExpect(status().isOk());
    }

    @Test
    @DisplayName("X-Forwarded-For от недоверенного адреса не меняет ключ")
    void forwardedForIgnoredFromUntrustedPeer() throws Exception {
        login("192.0.2.20", "198.51.100.1").andExpect(status().isOk());
        login("192.0.2.20", "198.51.100.2").andExpect(status().isOk());
        login("192.0.2.20", "198.51.100.3").andExpect(status().isTooManyRequests());
    }

    @Test
    @DisplayName("X-Forwarded-For от доверенного прокси задает ключ")
    void forwardedForHonoredFromTrustedProxy() throws Exception {
        login("10.0.0.1", "198.51.100.50").andExpect(status().isOk());
        login("10.0.0.1", "198.51.100.50").andExpect(status().isOk());
        login("10.0.0.1", "198.51.100.50").andExpect(status().isTooManyRequests());
        login("10.0.0.1", "198.51.100.51").andExpect(status().isOk());
    }

    @Test
    @DisplayName("Запросы к API ограничиваются по пользователю, а не по IP")
    void apiIsLimitedPerUser() throws Exception {
        String body = login("192.0.2.40", null).andExpect(status().isOk())
            .andReturn().getResponse().getContentAsString();
        String token = objectMapper.readValue(body, TokenResponse.class).accessToken();

        for (int i = 0; i < 3; i++) {
            mockMvc.perform(get("/api/v1/test/protected").with(from("192.0.2.41"))
                    .header("Authorization", "Bearer " + token))
                .andExpect(status().isOk());
        }
        mockMvc.perform(get("/api/v1/test/protected").with(from("192.0.2.42"))
                .header("Authorization", "Bearer " + token))
            .andExpect(status().isTooManyRequests());
    }
}
```

Каждый тест использует свои IP: контекст и корзины общие на весь класс.

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn test -f backend/common-security-starter/pom.xml -Dtest=RateLimitFilterIntegrationTest`
Expected: `Tests run: 4, Failures: 4`; в каждом `Status expected:<429> but was:<200>`.

- [ ] **Step 3: Write minimal implementation**

`RateLimitFilter.java`:

```java
package org.apache.hadoop.explorer.common.security;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.apache.hadoop.explorer.common.resilience.RateLimiterService;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.security.authentication.AnonymousAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.Map;

/**
 * Rejects API requests over the configured rate with HTTP 429 and {@code Retry-After}.
 *
 * <p>Login and SSO are keyed by client IP (LOGIN tier). Other API calls are keyed by the
 * authenticated user, anonymous ones by client IP (API tier). Registered after
 * springSecurityFilterChain, so the security context is already populated.
 */
public class RateLimitFilter extends OncePerRequestFilter {

    static final String LOGIN_PATH = "/api/v1/auth/login";
    static final String SSO_PATH = "/api/v1/auth/sso";

    private final RateLimiterService rateLimiter;
    private final ClientIpResolver clientIpResolver;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public RateLimitFilter(RateLimiterService rateLimiter, ClientIpResolver clientIpResolver) {
        this.rateLimiter = rateLimiter;
        this.clientIpResolver = clientIpResolver;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
        throws ServletException, IOException {
        String path = pathWithinApplication(request);
        String clientIp = clientIpResolver.resolve(request);
        RateLimiterService.Decision decision = (LOGIN_PATH.equals(path) || SSO_PATH.equals(path))
            ? rateLimiter.tryConsume(RateLimiterService.Tier.LOGIN, "ip:" + clientIp)
            : rateLimiter.tryConsume(RateLimiterService.Tier.API, apiKey(clientIp));

        if (decision.allowed()) {
            filterChain.doFilter(request, response);
            return;
        }
        response.setStatus(HttpStatus.TOO_MANY_REQUESTS.value());
        response.setHeader(HttpHeaders.RETRY_AFTER, Long.toString(decision.retryAfterSeconds()));
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setCharacterEncoding("UTF-8");
        objectMapper.writeValue(response.getOutputStream(), Map.of(
            "detail", "Слишком много запросов: повторите через " + decision.retryAfterSeconds() + " с",
            "status", 429
        ));
    }

    private static String apiKey(String clientIp) {
        Authentication auth = SecurityContextHolder.getContext().getAuthentication();
        if (auth != null && auth.isAuthenticated() && !(auth instanceof AnonymousAuthenticationToken)) {
            return "user:" + auth.getName();
        }
        return "ip:" + clientIp;
    }

    private static String pathWithinApplication(HttpServletRequest request) {
        String uri = request.getRequestURI();
        String contextPath = request.getContextPath();
        return contextPath != null && !contextPath.isEmpty() && uri.startsWith(contextPath)
            ? uri.substring(contextPath.length())
            : uri;
    }
}
```

В `CommonSecurityAutoConfiguration` после бина `clientIpResolver` добавить (импорты `org.springframework.boot.web.servlet.FilterRegistrationBean` и `org.springframework.boot.autoconfigure.security.SecurityProperties`):

```java
    @Bean
    @ConditionalOnMissingBean(name = "rateLimitFilterRegistration")
    public FilterRegistrationBean<RateLimitFilter> rateLimitFilterRegistration(
        RateLimiterService rateLimiterService,
        ClientIpResolver clientIpResolver
    ) {
        FilterRegistrationBean<RateLimitFilter> registration =
            new FilterRegistrationBean<>(new RateLimitFilter(rateLimiterService, clientIpResolver));
        registration.setName("rateLimitFilter");
        registration.addUrlPatterns("/api/*");
        // Right after springSecurityFilterChain (order -100): the authenticated user is known
        // and the filter applies even when a service declares its own SecurityFilterChain.
        registration.setOrder(SecurityProperties.DEFAULT_FILTER_ORDER + 10);
        return registration;
    }
```

- [ ] **Step 4: Run starter tests**

Run: `make test-security-starter`
Expected: `BUILD SUCCESS`; `RateLimitFilterIntegrationTest` — 4 теста, `CommonSecurityIntegrationTest` проходит (8 запросов при лимитах по умолчанию).

- [ ] **Step 5: Update documentation**

`docs/CONFIGURATION.md`, раздел 2.5: в YAML-блоке заменить фрагмент `rate-limiter:` (строки 219–222) на

```yaml
    rate-limiter:
      enabled: true
      requests-per-minute: 600
      burst-capacity: 100
      login:
        requests-per-minute: 30
        burst-capacity: 10
      trusted-proxies: []     # IP или CIDR обратных прокси, например ["10.0.0.0/8"]
      max-tracked-keys: 100000
```

и абзац строки 227 («`RateLimiterService` реализует Token Bucket…») заменить на:

```markdown
Фильтр `RateLimitFilter` ограничивает частоту запросов к `/api/*` (Token Bucket на Bucket4j, корзины в памяти процесса, у каждой реплики свои). Запрос сверх лимита получает HTTP 429, заголовок `Retry-After` (секунды до следующего токена) и тело `{"detail": "...", "status": 429}`. В журнал пишется `Rate limit exceeded: tier=..., key=..., retry_after=...s`.

| Параметр `hadoop.security.rate-limiter.*` | По умолчанию | Что делает | Когда менять |
|---|---|---|---|
| `enabled` | `true` | `false` пропускает все запросы | Тестовые стенды и нагрузочные прогоны |
| `requests-per-minute` | `600` | Пополнение корзины API на ключ (пользователь; анонимный запрос — IP) | UI или скрипты получают 429 при штатной работе |
| `burst-capacity` | `100` | Емкость корзины API: столько запросов проходит подряд | То же |
| `login.requests-per-minute` | `30` | Пополнение корзины `POST /api/v1/auth/login` и `GET /api/v1/auth/sso` на IP клиента | Много пользователей за одним NAT без `trusted-proxies` |
| `login.burst-capacity` | `10` | Емкость корзины входа | То же |
| `trusted-proxies` | `[]` | Адреса (IP или CIDR) прокси, от которых учитывается `X-Forwarded-For`: клиентом считается крайний справа адрес не из списка. Имя хоста вместо IP останавливает старт сервиса (`IllegalArgumentException: ... Is it a host name?`) | Сервис стоит за ingress или балансировщиком: иначе все клиенты получают IP прокси и одну корзину входа |
| `max-tracked-keys` | `100000` | Предел числа корзин в памяти на уровень; корзина без запросов 10 минут удаляется | Очень много пользователей или IP |

Под Kubernetes Spring Boot может сам включать обработку заголовков прокси во встроенном Tomcat, и тогда `getRemoteAddr()` уже содержит адрес из `X-Forwarded-For` [проверить: значение `server.forward-headers-strategy` по умолчанию в Spring Boot 3.3 при `CloudPlatform.KUBERNETES`]. Фильтр применяет `trusted-proxies` к уже обработанному адресу.
```

`docs/ARCHITECTURE.md`, строка 99 (пункт раздела 3.4) заменить на:

```markdown
- Фильтр `RateLimitFilter` стартера ограничивает частоту запросов к `/api/*` (`RateLimiterService`, Token Bucket на `Bucket4j`). `POST /api/v1/auth/login` и `GET /api/v1/auth/sso` считаются по IP клиента (по умолчанию 10 подряд, 30 в минуту), остальные запросы к API — по имени пользователя, анонимные — по IP (100 подряд, 600 в минуту). Сверх лимита — HTTP 429 с `Retry-After`. `X-Forwarded-For` учитывается только от адресов из `hadoop.security.rate-limiter.trusted-proxies`. Фильтр зарегистрирован после `springSecurityFilterChain` и действует и в собственной цепочке оркестратора. Параметры — `docs/CONFIGURATION.md`, раздел 2.5.
```

`docs/ARCHITECTURE.md`, строка 123 заменить на:

```markdown
- `RateLimitFilter` и `RateLimiterService` (`Bucket4j`) ограничивают частоту запросов к API (раздел 3.4); `SimpleCircuitBreaker` в стартере есть, но сервисы его не вызывают (раздел 4.2).
```

`backend/common-security-starter/README.md`, строка 39 заменить на:

```markdown
- Ограничение частоты запросов к `/api/*`: фильтр `RateLimitFilter` на Token Bucket (Bucket4j), отдельные корзины для входа (по IP) и API (по пользователю), HTTP 429 с `Retry-After`.
```

и блок `rate-limiter:` (строки 133–136) — тем же YAML, что в `docs/CONFIGURATION.md` выше.

- [ ] **Step 6: Run regression across all services**

Run: `mvn -B test` из корня (как CI, `.github/workflows/ci.yml`; корневой `pom.xml` собирает стартер в реакторе).
Expected: `BUILD SUCCESS`.

Если тесты сервиса падают с `Status expected:<200> but was:<429>` (общий Spring-контекст тестов делит корзины, все запросы идут с `127.0.0.1`): добавить в тестовую конфигурацию этого сервиса — для оркестратора `backend/replicator/orchestrator/src/test/resources/application-test.yml` под `hadoop:` —

```yaml
  security:
    rate-limiter:
      enabled: false
```

и повторить `mvn -B test`. Сам фильтр покрыт `RateLimitFilterIntegrationTest`, поэтому отключение в тестах сервиса проверку не теряет.

- [ ] **Step 7: Commit (только по команде пользователя)**

```bash
git add backend/common-security-starter docs/CONFIGURATION.md docs/ARCHITECTURE.md
git commit -m "feat(security): enforce rate limits on API endpoints with 429 and Retry-After"
```

(Добавить `application-test.yml` сервиса, если менялся на шаге 6.)

---

### Task 4: `CronSchedule` на Spring `CronExpression`, часовой пояс, тик планировщика

**Files:**
- Create: `backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/scheduler/CronSchedule.java`
- Create: `backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/scheduler/InvalidCronExpressionException.java`
- Modify: `backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/scheduler/ReplicationScheduler.java:17-74` (поле `INTERVAL_PATTERN`, конструкторы, `computeNextRun`) и `:94-133` (`doExecuteScheduledRuns`)
- Modify: `backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/config/ReplicatorProperties.java:227` (рядом с `getStreaming`)
- Modify: `backend/replicator/orchestrator/src/main/resources/application.yml` (после `hms-partition-batch-size: 1000`)
- Test: `backend/replicator/orchestrator/src/test/java/org/apache/hadoop/explorer/replicator/orchestrator/scheduler/CronScheduleTest.java` (new), `.../scheduler/ReplicationSchedulerTest.java`
- Docs: `docs/CONFIGURATION.md:886-910` (раздел 7.7), `docs/replicator-user-guide.md:245-253`, `docs/ARCHITECTURE.md:261`

**Interfaces:**
- Produces: `public static CronSchedule parse(String expression)` (бросает `InvalidCronExpressionException`); `public Instant next(Instant after, ZoneId zone)`; `public boolean isCalendar()`; `public class InvalidCronExpressionException extends IllegalArgumentException` с конструктором `(String expression, String reason)` и сообщением `Некорректное cron-выражение '<expr>': <reason>`; `ReplicatorProperties#getScheduler(): SchedulerConfig`, `SchedulerConfig#getZoneId(): ZoneId`; в `ReplicationScheduler`: `static final String LOCK_NAME = "cron_scheduler_lock"`, `static void disableInvalidSchedule(JobEntity job, InvalidCronExpressionException e)`, новый `@Autowired`-конструктор `(JobRepository, JobRunRepository, DistributedLockService, PlatformTransactionManager, ReplicatorProperties)`. Статический `computeNextRun` удаляется (вызывался только в `ReplicationSchedulerTest`).

- [ ] **Step 1: Write the failing test** — `CronScheduleTest.java`:

```java
package org.apache.hadoop.explorer.replicator.orchestrator.scheduler;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.*;

class CronScheduleTest {

    // Thursday
    private static final Instant BASE = Instant.parse("2026-10-08T12:00:00Z");

    private static Instant next(String expression) {
        return CronSchedule.parse(expression).next(BASE, ZoneOffset.UTC);
    }

    @Test
    @DisplayName("Интервальные макросы отсчитываются от предыдущего запуска")
    void intervalMacros() {
        assertEquals(BASE.plus(Duration.ofMinutes(5)), next("@every_5m"));
        assertEquals(BASE.plus(Duration.ofMinutes(15)), next("@every_15m"));
        assertEquals(BASE.plus(Duration.ofHours(2)), next("@every_2h"));
        assertEquals(BASE.plusSeconds(30), next("every_30s"));
        assertEquals(BASE.plusSeconds(5), next("every_1s"), "интервал меньше 5 секунд поднимается до 5");
        assertFalse(CronSchedule.parse("@every_5m").isCalendar());
    }

    @Test
    @DisplayName("Календарные макросы привязаны к календарю, а не к прошлому запуску")
    void calendarMacros() {
        assertEquals(Instant.parse("2026-10-08T12:01:00Z"), next("@minutely"));
        assertEquals(Instant.parse("2026-10-08T13:00:00Z"), next("@hourly"));
        assertEquals(Instant.parse("2026-10-09T00:00:00Z"), next("@daily"));
        assertEquals(Instant.parse("2026-10-09T00:00:00Z"), next("@midnight"));
        assertEquals(Instant.parse("2026-10-11T00:00:00Z"), next("@weekly"));
        assertEquals(Instant.parse("2026-11-01T00:00:00Z"), next("@monthly"));
        assertEquals(Instant.parse("2027-01-01T00:00:00Z"), next("@yearly"));
        assertTrue(CronSchedule.parse("@daily").isCalendar());
    }

    @Test
    @DisplayName("Пять полей cron: полночь — это полночь, */10 — границы десятков минут")
    void fiveFieldExpressions() {
        assertEquals(Instant.parse("2026-10-09T00:00:00Z"), next("0 0 * * *"));
        assertEquals(Instant.parse("2026-10-08T12:10:00Z"),
            CronSchedule.parse("*/10 * * * *").next(Instant.parse("2026-10-08T12:03:20Z"), ZoneOffset.UTC));
    }

    @Test
    @DisplayName("Календарное выражение считается в заданном часовом поясе")
    void honoursTimeZone() {
        // 15:00 MSK Thursday -> Friday 02:30 MSK
        assertEquals(Instant.parse("2026-10-08T23:30:00Z"),
            CronSchedule.parse("30 2 * * 1-5").next(BASE, ZoneId.of("Europe/Moscow")));
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {
        "   ", "every tuesday", "@fortnightly", "0 0 * *", "0 0 0 * * *",
        "61 * * * *", "0 0 30 2 *", "@every_0m", "@every_99999999999m"
    })
    @DisplayName("Невалидные выражения отклоняются")
    void rejectsInvalidExpressions(String expression) {
        InvalidCronExpressionException e =
            assertThrows(InvalidCronExpressionException.class, () -> CronSchedule.parse(expression));
        assertTrue(e.getMessage().startsWith("Некорректное cron-выражение"), e.getMessage());
    }
}
```

`@ParameterizedTest` входит в `spring-boot-starter-test` (junit-jupiter-params) [проверить: `mvn dependency:tree -f backend/replicator/orchestrator/pom.xml | grep junit-jupiter-params`].

В `ReplicationSchedulerTest` удалить тест `shouldComputeNextRunForPresets` (строки 13–37; его случаи перенесены выше) и добавить:

```java
    @Test
    @DisplayName("@daily: следующий запуск в полночь UTC, а не через сутки после запуска")
    void shouldPlanNextRunByCalendar() {
        var jobRepo = org.mockito.Mockito.mock(org.apache.hadoop.explorer.replicator.orchestrator.repository.JobRepository.class);
        var runRepo = org.mockito.Mockito.mock(org.apache.hadoop.explorer.replicator.orchestrator.repository.JobRunRepository.class);
        var scheduler = new ReplicationScheduler(jobRepo, runRepo, null, null);

        var job = new org.apache.hadoop.explorer.replicator.orchestrator.entity.JobEntity();
        job.setId("cron-daily");
        job.setStatus("SCHEDULED");
        job.setScheduled(true);
        job.setCronExpression("@daily");
        job.setNextRunAt(Instant.now().minusSeconds(10));

        org.mockito.Mockito.when(jobRepo.findByIsScheduledTrueAndNextRunAtLessThanEqual(org.mockito.ArgumentMatchers.any(Instant.class)))
                .thenReturn(java.util.List.of(job));
        org.mockito.Mockito.when(runRepo.findMaxRunNumberByJobId("cron-daily")).thenReturn(0);

        Instant before = Instant.now();
        scheduler.executeScheduledRuns();

        assertEquals(java.time.LocalTime.MIDNIGHT, job.getNextRunAt().atZone(java.time.ZoneOffset.UTC).toLocalTime());
        assertTrue(job.getNextRunAt().isAfter(before));
        assertTrue(Duration.between(before, job.getNextRunAt()).compareTo(Duration.ofDays(1)) <= 0);
    }

    @Test
    @DisplayName("Невалидное выражение снимает расписание вместо запуска раз в час")
    void shouldDisableJobWithInvalidCron() {
        var jobRepo = org.mockito.Mockito.mock(org.apache.hadoop.explorer.replicator.orchestrator.repository.JobRepository.class);
        var runRepo = org.mockito.Mockito.mock(org.apache.hadoop.explorer.replicator.orchestrator.repository.JobRunRepository.class);
        var scheduler = new ReplicationScheduler(jobRepo, runRepo, null, null);

        var job = new org.apache.hadoop.explorer.replicator.orchestrator.entity.JobEntity();
        job.setId("cron-bad");
        job.setStatus("SCHEDULED");
        job.setScheduled(true);
        job.setCronExpression("every tuesday");
        job.setNextRunAt(Instant.now().minusSeconds(10));

        org.mockito.Mockito.when(jobRepo.findByIsScheduledTrueAndNextRunAtLessThanEqual(org.mockito.ArgumentMatchers.any(Instant.class)))
                .thenReturn(java.util.List.of(job));

        scheduler.executeScheduledRuns();

        assertFalse(job.isScheduled());
        assertEquals("STOPPED", job.getStatus());
        assertTrue(job.getMessage().startsWith("Расписание отключено"), job.getMessage());
        org.mockito.Mockito.verify(runRepo, org.mockito.Mockito.never()).save(org.mockito.ArgumentMatchers.any());
        org.mockito.Mockito.verify(jobRepo).save(job);
    }

    @Test
    @DisplayName("Неизвестный часовой пояс останавливает создание планировщика")
    void shouldRejectUnknownTimeZone() {
        var props = new org.apache.hadoop.explorer.replicator.orchestrator.config.ReplicatorProperties();
        props.getScheduler().setTimeZone("Mars/Olympus");
        assertThrows(java.time.DateTimeException.class, () -> new ReplicationScheduler(
                org.mockito.Mockito.mock(org.apache.hadoop.explorer.replicator.orchestrator.repository.JobRepository.class),
                org.mockito.Mockito.mock(org.apache.hadoop.explorer.replicator.orchestrator.repository.JobRunRepository.class),
                null, null, props));
    }
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `mvn test -f backend/replicator/pom.xml -pl orchestrator -am -Dtest='CronScheduleTest,ReplicationSchedulerTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: `COMPILATION ERROR` … `cannot find symbol: class CronSchedule`, `class InvalidCronExpressionException`, `method getScheduler()`.

- [ ] **Step 3: Write minimal implementation**

`InvalidCronExpressionException.java`:

```java
package org.apache.hadoop.explorer.replicator.orchestrator.scheduler;

/** A job schedule that cannot be parsed or never fires. */
public class InvalidCronExpressionException extends IllegalArgumentException {

    public InvalidCronExpressionException(String expression, String reason) {
        super("Некорректное cron-выражение '" + expression + "': " + reason);
    }
}
```

`CronSchedule.java`:

```java
package org.apache.hadoop.explorer.replicator.orchestrator.scheduler;

import org.springframework.scheduling.support.CronExpression;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Parsed job schedule: a fixed interval ({@code @every_<N>s|m|h}, legacy {@code every_<N>s}) or a
 * calendar expression evaluated by Spring {@link CronExpression}.
 *
 * <p>Calendar input is a standard 5-field cron line (minute, hour, day of month, month, day of
 * week) or a macro. Spring needs a seconds field, so the parser prepends {@code 0}. When both day
 * fields are restricted, Spring requires both to match (Vixie cron matches either).
 */
public final class CronSchedule {

    /** Shortest interval between runs: the scheduler polls every 5 seconds. */
    static final Duration MIN_INTERVAL = Duration.ofSeconds(5);

    private static final Pattern EVERY_MACRO = Pattern.compile("^@every_(\\d{1,9})([smh])$");
    private static final Pattern LEGACY_EVERY_SECONDS = Pattern.compile("^every_(\\d{1,9})s$");
    private static final Set<String> SPRING_MACROS =
        Set.of("@yearly", "@annually", "@monthly", "@weekly", "@daily", "@midnight", "@hourly");

    private final Duration interval;
    private final CronExpression cron;

    private CronSchedule(Duration interval, CronExpression cron) {
        this.interval = interval;
        this.cron = cron;
    }

    public static CronSchedule parse(String expression) {
        if (expression == null || expression.isBlank()) {
            throw new InvalidCronExpressionException(expression, "выражение не задано");
        }
        String expr = expression.trim();
        String lower = expr.toLowerCase(Locale.ROOT);

        Matcher every = EVERY_MACRO.matcher(lower);
        if (every.matches()) {
            return interval(expression, Long.parseLong(every.group(1)), every.group(2).charAt(0));
        }
        Matcher legacy = LEGACY_EVERY_SECONDS.matcher(lower);
        if (legacy.matches()) {
            return interval(expression, Long.parseLong(legacy.group(1)), 's');
        }
        if (lower.equals("@minutely")) {
            return calendar(expression, "0 * * * * *");
        }
        if (lower.startsWith("@")) {
            if (!SPRING_MACROS.contains(lower)) {
                throw new InvalidCronExpressionException(expression, "неизвестный макрос; допустимы "
                    + "@every_<N>s|m|h, @minutely, @hourly, @daily, @midnight, @weekly, @monthly, @yearly, @annually");
            }
            return calendar(expression, lower);
        }
        String[] fields = expr.split("\\s+");
        if (fields.length != 5) {
            throw new InvalidCronExpressionException(expression,
                "ожидается 5 полей (минута, час, день месяца, месяц, день недели), получено " + fields.length);
        }
        return calendar(expression, "0 " + String.join(" ", fields));
    }

    private static CronSchedule interval(String expression, long amount, char unit) {
        if (amount <= 0) {
            throw new InvalidCronExpressionException(expression, "интервал должен быть больше нуля");
        }
        Duration duration = switch (unit) {
            case 's' -> Duration.ofSeconds(amount);
            case 'm' -> Duration.ofMinutes(amount);
            default -> Duration.ofHours(amount);
        };
        return new CronSchedule(duration.compareTo(MIN_INTERVAL) < 0 ? MIN_INTERVAL : duration, null);
    }

    private static CronSchedule calendar(String expression, String springExpression) {
        CronExpression parsed;
        try {
            parsed = CronExpression.parse(springExpression);
        } catch (IllegalArgumentException e) {
            throw new InvalidCronExpressionException(expression, e.getMessage());
        }
        if (parsed.next(ZonedDateTime.now(ZoneOffset.UTC)) == null) {
            throw new InvalidCronExpressionException(expression, "выражение никогда не срабатывает");
        }
        return new CronSchedule(null, parsed);
    }

    public boolean isCalendar() {
        return cron != null;
    }

    public Instant next(Instant after, ZoneId zone) {
        if (cron == null) {
            return after.plus(interval);
        }
        ZonedDateTime next = cron.next(after.atZone(zone));
        if (next == null) {
            throw new InvalidCronExpressionException(cron.toString(), "выражение больше не срабатывает");
        }
        return next.toInstant();
    }
}
```

Поведение Spring проверено на spring-context 6.1.13: `@weekly` и `@WEEKLY` от 2026-10-08T12:00Z → 2026-10-11T00:00Z; `0 0 0 30 2 *` → `next() == null`; `@fortnightly` → `IllegalArgumentException: Cron expression must consist of 6 fields`; `0 0 0 29 2 *` → 2028-02-29.

`ReplicatorProperties`: после `getStreaming/setStreaming` (строка 228) добавить (импорт `java.time.ZoneId`):

```java
    private SchedulerConfig scheduler = new SchedulerConfig();

    public SchedulerConfig getScheduler() { return scheduler; }
    public void setScheduler(SchedulerConfig scheduler) { this.scheduler = scheduler; }

    public static class SchedulerConfig {
        /** Zone for calendar cron expressions: UTC, an offset or an IANA id such as Europe/Moscow. */
        private String timeZone = "UTC";

        public String getTimeZone() { return timeZone; }
        public void setTimeZone(String timeZone) { this.timeZone = timeZone; }

        /** Throws {@link java.time.DateTimeException} for an unknown zone. */
        public ZoneId getZoneId() { return ZoneId.of(timeZone); }
    }
```

`ReplicationScheduler`: удалить импорты `Matcher`/`Pattern` и поле `INTERVAL_PATTERN` (строки 17–18, 24), метод `computeNextRun` (строки 46–74). Добавить поле `private final ZoneId zone;`, константу `static final String LOCK_NAME = "cron_scheduler_lock";`, импорты `java.time.ZoneId`, `java.time.ZoneOffset`, `org.apache.hadoop.explorer.replicator.orchestrator.config.ReplicatorProperties`. Конструкторы:

```java
    @org.springframework.beans.factory.annotation.Autowired
    public ReplicationScheduler(JobRepository jobRepository, JobRunRepository jobRunRepository,
                                org.apache.hadoop.explorer.replicator.orchestrator.service.DistributedLockService lockService,
                                @org.springframework.beans.factory.annotation.Autowired(required = false)
                                org.springframework.transaction.PlatformTransactionManager transactionManager,
                                ReplicatorProperties properties) {
        this.jobRepository = jobRepository;
        this.jobRunRepository = jobRunRepository;
        this.lockService = lockService;
        this.txTemplate = transactionManager != null ? new org.springframework.transaction.support.TransactionTemplate(transactionManager) : null;
        // Fail fast on a misspelled zone instead of on the first tick
        this.zone = properties != null ? properties.getScheduler().getZoneId() : ZoneOffset.UTC;
    }

    public ReplicationScheduler(JobRepository jobRepository, JobRunRepository jobRunRepository,
                                org.apache.hadoop.explorer.replicator.orchestrator.service.DistributedLockService lockService,
                                org.springframework.transaction.PlatformTransactionManager transactionManager) {
        this(jobRepository, jobRunRepository, lockService, transactionManager, null);
    }

    public ReplicationScheduler(JobRepository jobRepository, JobRunRepository jobRunRepository) {
        this(jobRepository, jobRunRepository, null, null, null);
    }
```

В `schedulerTick` литерал `"cron_scheduler_lock"` заменить на `LOCK_NAME`. В цикле `doExecuteScheduledRuns` после проверки `RUNNING` (строка 101) вставить:

```java
            CronSchedule schedule;
            try {
                schedule = CronSchedule.parse(job.getCronExpression());
            } catch (InvalidCronExpressionException e) {
                disableInvalidSchedule(job, e);
                jobRepository.save(job);
                continue;
            }
```

строку 109 заменить на `job.setNextRunAt(schedule.next(now, zone));` и добавить метод:

```java
    /** Turns off a schedule that cannot be evaluated; the job stays visible with the reason. */
    static void disableInvalidSchedule(JobEntity job, InvalidCronExpressionException e) {
        job.setScheduled(false);
        if ("SCHEDULED".equalsIgnoreCase(job.getStatus())) {
            job.setStatus("STOPPED");
        }
        job.setMessage("Расписание отключено: " + e.getMessage());
        log.warn("Schedule disabled for job '{}': {}", job.getId(), e.getMessage());
    }
```

`application.yml`, после строки `    hms-partition-batch-size: 1000`:

```yaml
    scheduler:
      # Zone for calendar cron expressions (@daily, "0 2 * * *")
      time-zone: ${HADOOP_REPLICATOR_SCHEDULER_TIME_ZONE:UTC}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `mvn test -f backend/replicator/pom.xml -pl orchestrator -am -Dtest='CronScheduleTest,ReplicationSchedulerTest,DisasterRecoveryServiceTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: `BUILD SUCCESS`, без падений (`DisasterRecoveryServiceTest` использует `*/10 * * * *`).

- [ ] **Step 5: Update documentation**

`docs/CONFIGURATION.md`, раздел 7.7: пункт 3 списка — «вычисляет `next_run_at` через `CronSchedule` в поясе `hadoop.replicator.scheduler.time-zone`;». Абзац «Полноценного разбора cron-выражений нет…», таблицу и абзац «Время запуска не привязано к календарю…» (строки 897–910) заменить на:

```markdown
`CronSchedule` разбирает выражение двумя способами: интервальные макросы отсчитываются от момента запуска планировщиком, календарные считает Spring `CronExpression` в часовом поясе `hadoop.replicator.scheduler.time-zone` (по умолчанию `UTC`, переменная `HADOOP_REPLICATOR_SCHEDULER_TIME_ZONE`). Неизвестный пояс останавливает старт оркестратора с `java.time.zone.ZoneRulesException`. Фактический запуск — до 5 секунд позже расчетного (период тика).

| Выражение | Когда запускается |
|---|---|
| `@every_<N>s`, `@every_<N>m`, `@every_<N>h` (UI: `@every_5m`, `@every_15m`) | Через N секунд/минут/часов после предыдущего запуска; меньше 5 секунд поднимается до 5 |
| `every_<N>s` | Устаревшая форма `@every_<N>s` |
| `@minutely` | В начале каждой минуты |
| `@hourly` | В `hh:00` |
| `@daily`, `@midnight` | В 00:00 |
| `@weekly` | В воскресенье в 00:00 |
| `@monthly` | 1-го числа в 00:00 |
| `@yearly`, `@annually` | 1 января в 00:00 |
| 5 полей: `минута час день-месяца месяц день-недели` | По календарю: `0 0 * * *` — в 00:00, `*/10 * * * *` — в 00, 10, 20… минут, `30 2 * * 1-5` — в 02:30 по будням |

Выражение из 6 полей, неизвестный макрос, значение вне диапазона (`61 * * * *`) и выражение, которое никогда не срабатывает (`0 0 30 2 *`), невалидны. Если заданы и день месяца, и день недели, должны совпасть оба: `0 0 13 * 5` — только пятница 13-е (в Vixie cron — любое 13-е число и любая пятница).
```

`docs/replicator-user-guide.md`, таблица «Форматы расписания» (строки 247–253) — заменить той же таблицей; под ней строка «Время — в часовом поясе оркестратора `hadoop.replicator.scheduler.time-zone`, по умолчанию UTC.»

`docs/ARCHITECTURE.md`, строка 261 заменить на:

```markdown
  - `ReplicationScheduler` раз в 5 секунд ставит в очередь задачи с наступившим `next_run_at`. Следующее время считает `CronSchedule`: интервальные макросы `@every_<N>s|m|h` и календарные выражения через Spring `CronExpression` (5 полей, `@hourly`, `@daily`, `@weekly`, `@monthly`, `@yearly`) в поясе `hadoop.replicator.scheduler.time-zone`. Задача с невалидным выражением теряет расписание и получает статус `STOPPED`.
```

- [ ] **Step 6: Commit (только по команде пользователя)**

```bash
git add backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/scheduler \
  backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/config/ReplicatorProperties.java \
  backend/replicator/orchestrator/src/main/resources/application.yml \
  backend/replicator/orchestrator/src/test/java/org/apache/hadoop/explorer/replicator/orchestrator/scheduler \
  docs/CONFIGURATION.md docs/replicator-user-guide.md docs/ARCHITECTURE.md
git commit -m "fix(replicator): evaluate job schedules with Spring CronExpression in a configured zone"
```

---

### Task 5: валидация cron при создании и правке задачи (HTTP 400), первый запуск по расписанию

**Files:**
- Modify: `backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/service/JobService.java:166-179` (ветка `req.isScheduled()` в `createJob`) и `:565-585` (`updateJob`)
- Modify: `backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/controller/JobController.java` (обработчик исключения перед закрывающей скобкой, строка 316)
- Test: `backend/replicator/orchestrator/src/test/java/org/apache/hadoop/explorer/replicator/orchestrator/service/JobServiceCronTest.java` (new), `.../OrchestratorIntegrationTest.java`
- Docs: `docs/replicator-user-guide.md` (раздел 6, «Жизненный цикл запланированной задачи», пункт 1)

**Interfaces:**
- Consumes: `CronSchedule.parse`, `CronSchedule#next`, `InvalidCronExpressionException` (задача 4), `ReplicatorProperties#getScheduler().getZoneId()`.
- Produces: `POST /api/v1/jobs` и `PUT /api/v1/jobs/{id}` с невалидным `cron_expression` при `is_scheduled=true` → HTTP 400 `{"status": 400, "detail": "Некорректное cron-выражение '...': ..."}`.

- [ ] **Step 1: Write the failing test** — `JobServiceCronTest.java` (стиль `StreamingFeatureFlagTest`: H2, реальные репозитории):

```java
package org.apache.hadoop.explorer.replicator.orchestrator.service;

import org.apache.hadoop.explorer.replicator.orchestrator.config.ReplicatorProperties;
import org.apache.hadoop.explorer.replicator.orchestrator.dto.CreateJobRequest;
import org.apache.hadoop.explorer.replicator.orchestrator.entity.JobEntity;
import org.apache.hadoop.explorer.replicator.orchestrator.repository.JobRepository;
import org.apache.hadoop.explorer.replicator.orchestrator.repository.JobRunRepository;
import org.apache.hadoop.explorer.replicator.orchestrator.repository.TaskRepository;
import org.apache.hadoop.explorer.replicator.orchestrator.scheduler.InvalidCronExpressionException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@ActiveProfiles("test")
@Transactional
class JobServiceCronTest {

    @Autowired
    private JobRepository jobRepository;

    @Autowired
    private JobRunRepository jobRunRepository;

    @Autowired
    private TaskRepository taskRepository;

    private JobService jobService;

    @BeforeEach
    void setUp() {
        jobService = new JobService(jobRepository, jobRunRepository, taskRepository, new ReplicatorProperties());
    }

    private static CreateJobRequest scheduled(String cron) {
        return new CreateJobRequest("/data/cron/src", "/backup/cron/dst", "dc1", "dc2",
            1024L, "hdfs@REALM.LOCAL", true, true, cron);
    }

    private JobEntity load(String id) {
        return jobRepository.findById(id).orElseThrow();
    }

    @Test
    @DisplayName("Создание задачи с невалидным cron отклоняется")
    void createScheduledJobRejectsInvalidCron() {
        assertThrows(InvalidCronExpressionException.class,
            () -> jobService.createJob(scheduled("every tuesday"), "de_user"));
    }

    @Test
    @DisplayName("Задача по расписанию без cron отклоняется")
    void createScheduledJobRejectsMissingCron() {
        assertThrows(InvalidCronExpressionException.class,
            () -> jobService.createJob(scheduled(null), "de_user"));
    }

    @Test
    @DisplayName("Первый запуск — ближайшее срабатывание выражения, а не момент создания")
    void createScheduledJobPlansFirstRunAtNextCronMatch() {
        Instant before = Instant.now();
        String id = jobService.createJob(scheduled("0 0 * * *"), "de_user").id();

        Instant nextRun = load(id).getNextRunAt();
        assertEquals(LocalTime.MIDNIGHT, nextRun.atZone(ZoneOffset.UTC).toLocalTime());
        assertTrue(nextRun.isAfter(before));
        assertTrue(Duration.between(before, nextRun).compareTo(Duration.ofDays(1)) <= 0);
    }

    @Test
    @DisplayName("Правка с невалидным cron отклоняется и не меняет сохраненное выражение")
    void updateRejectsInvalidCronAndKeepsOldExpression() {
        String id = jobService.createJob(scheduled("@hourly"), "de_user").id();

        assertThrows(InvalidCronExpressionException.class,
            () -> jobService.updateJob(id, scheduled("61 * * * *")));
        assertEquals("@hourly", load(id).getCronExpression());
    }

    @Test
    @DisplayName("Смена выражения пересчитывает следующий запуск")
    void updateChangingCronRecomputesNextRun() {
        String id = jobService.createJob(scheduled("@every_5m"), "de_user").id();

        jobService.updateJob(id, scheduled("0 0 * * *"));

        assertEquals(LocalTime.MIDNIGHT, load(id).getNextRunAt().atZone(ZoneOffset.UTC).toLocalTime());
    }
}
```

В `OrchestratorIntegrationTest` добавить (импорт `static org.hamcrest.Matchers.containsString`):

```java
    @Test
    @DisplayName("Создание задачи с некорректным cron-выражением отклоняется с HTTP 400")
    void createJobWithInvalidCronIsRejected() throws Exception {
        MvcResult loginResult = mockMvc.perform(post("/api/v1/auth/login")
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(new LoginRequest("admin", "secret"))))
            .andExpect(status().isOk())
            .andReturn();
        Cookie authCookie = loginResult.getResponse().getCookie("access_token");
        assertNotNull(authCookie);

        CreateJobRequest invalid = new CreateJobRequest("/data/cron/src", "/backup/cron/dst", "dc1", "dc2",
            1024L, "hdfs@EXAMPLE.COM", true, true, "every tuesday");

        mockMvc.perform(post("/api/v1/jobs")
                .cookie(authCookie)
                .header("X-Requested-With", "XMLHttpRequest")
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(invalid)))
            .andExpect(status().isBadRequest())
            .andExpect(jsonPath("$.status").value(400))
            .andExpect(jsonPath("$.detail").value(containsString("every tuesday")));
    }
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `mvn test -f backend/replicator/pom.xml -pl orchestrator -am -Dtest='JobServiceCronTest,OrchestratorIntegrationTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: падают `createScheduledJobRejectsInvalidCron`, `createScheduledJobRejectsMissingCron`, `updateRejectsInvalidCronAndKeepsOldExpression` (`Expected InvalidCronExpressionException to be thrown, but nothing was thrown`), `createScheduledJobPlansFirstRunAtNextCronMatch`, `updateChangingCronRecomputesNextRun` (`expected: <00:00> but was: <...>`), `createJobWithInvalidCronIsRejected` (`Status expected:<400> but was:<201>`).

- [ ] **Step 3: Write minimal implementation**

`JobService.createJob`, ветка `} else if (req.isScheduled()) {` (строка 166): первой строкой ветки

```java
            CronSchedule schedule = CronSchedule.parse(req.cronExpression());
```

строки 176–178 (комментарий о немедленном запуске и `entity.setNextRunAt(Instant.now());`) заменить на

```java
            // First run follows the expression; "Start" (POST /jobs/{id}/start) runs it immediately
            entity.setNextRunAt(schedule.next(Instant.now(), properties.getScheduler().getZoneId()));
```

Импорт `org.apache.hadoop.explorer.replicator.orchestrator.scheduler.CronSchedule`.

`JobService.updateJob`: тело лямбды начать с валидации до любых изменений и заменить блоки `isScheduled`/`cronExpression` (строки 574–581):

```java
        return jobRepository.findById(id).map(job -> {
            // Validate before mutating the managed entity
            CronSchedule requestedSchedule = req.cronExpression() != null ? CronSchedule.parse(req.cronExpression()) : null;
            if (req.sourcePath() != null) job.setSourcePath(req.sourcePath());
            if (req.targetPath() != null) job.setTargetPath(req.targetPath());
            if (req.sourceClusterId() != null) job.setSourceClusterId(req.sourceClusterId());
            if (req.targetClusterId() != null) job.setTargetClusterId(req.targetClusterId());
            if (req.executionPrincipal() != null && !req.executionPrincipal().isBlank()) {
                job.setExecutionPrincipal(req.executionPrincipal());
            }
            boolean wasScheduled = job.isScheduled();
            boolean cronChanged = req.cronExpression() != null && !req.cronExpression().equals(job.getCronExpression());
            if (req.isScheduled() != null) job.setScheduled(req.isScheduled());
            if (req.cronExpression() != null) job.setCronExpression(req.cronExpression());
            if (job.isScheduled() && (!wasScheduled || cronChanged || job.getNextRunAt() == null)) {
                CronSchedule schedule = requestedSchedule != null ? requestedSchedule : CronSchedule.parse(job.getCronExpression());
                job.setNextRunAt(schedule.next(Instant.now(), properties.getScheduler().getZoneId()));
            }
            if (req.historyRetentionRuns() != null) job.setHistoryRetentionRuns(req.historyRetentionRuns());
            jobRepository.save(job);
            return JobResponse.fromEntity(job, jobRunRepository.countByJobId(job.getId()));
        });
```

`JobController`, перед последней `}` (импорт `org.apache.hadoop.explorer.replicator.orchestrator.scheduler.InvalidCronExpressionException`):

```java
    @ExceptionHandler(InvalidCronExpressionException.class)
    public ResponseEntity<Map<String, Object>> handleInvalidCron(InvalidCronExpressionException e) {
        return ResponseEntity.badRequest().body(Map.of("status", 400, "detail", e.getMessage()));
    }
```

Фронтенд показывает `detail` (`frontend/common/api/client.ts:123`), правки UI не нужны: пресеты `CreateJobModal.svelte`/`EditJobModal.svelte` (`@every_5m`, `@every_15m`, `@hourly`, `@daily`) валидны.

- [ ] **Step 4: Run tests to verify they pass**

Run: `make test-replicator-orchestrator`
Expected: `BUILD SUCCESS`.

- [ ] **Step 5: Update documentation**

`docs/replicator-user-guide.md`, раздел 6, «Жизненный цикл запланированной задачи», пункт 1 заменить на:

```markdown
1. Периодическая задача (`is_scheduled=true`) при создании получает статус `SCHEDULED` и `next_run_at` — ближайшее срабатывание выражения (задача `@daily`, созданная в 14:00, первый раз запустится в 00:00). Запустить сразу — кнопка «Запустить задачу» (`POST /api/v1/jobs/{id}/start`). Некорректное или пустое выражение отклоняется: HTTP 400, `{"status": 400, "detail": "Некорректное cron-выражение '<выражение>': <причина>"}`; то же при правке задачи (`PUT /api/v1/jobs/{id}`). Смена выражения пересчитывает `next_run_at`.
```

- [ ] **Step 6: Commit (только по команде пользователя)**

```bash
git add backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/service/JobService.java \
  backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/controller/JobController.java \
  backend/replicator/orchestrator/src/test/java/org/apache/hadoop/explorer/replicator/orchestrator/service/JobServiceCronTest.java \
  backend/replicator/orchestrator/src/test/java/org/apache/hadoop/explorer/replicator/orchestrator/OrchestratorIntegrationTest.java \
  docs/replicator-user-guide.md
git commit -m "fix(replicator): reject invalid cron expressions with 400 and plan first run by schedule"
```

---

### Task 6: сверка существующих расписаний при старте (`ScheduleReconciler`)

**Files:**
- Create: `backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/scheduler/ScheduleReconciler.java`
- Modify: `backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/repository/JobRepository.java:51` (новый запрос после `findByIsScheduledTrueAndNextRunAtLessThanEqual`)
- Test: `backend/replicator/orchestrator/src/test/java/org/apache/hadoop/explorer/replicator/orchestrator/scheduler/ScheduleReconcilerTest.java`
- Docs: `docs/CONFIGURATION.md`, раздел 7.7

**Interfaces:**
- Consumes: `CronSchedule` (задача 4), `ReplicationScheduler.LOCK_NAME`, `ReplicationScheduler.disableInvalidSchedule(JobEntity, InvalidCronExpressionException)`, `DistributedLockService#runWithLock(String, Duration, Runnable)`.
- Produces: `JobRepository#findScheduledJobs(): List<JobEntity>`; `int ScheduleReconciler#reconcile(Instant now)` (package-private).

Почему не Flyway: SQL-миграция не разбирает cron, а `next_run_at`, посчитанный старой логикой (`0 0 * * *` → «через сутки после запуска»), можно пересчитать только кодом. Сверка идемпотентна и выполняется при каждом старте под той же блокировкой, что и тик, поэтому в нескольких репликах ее делает одна.

- [ ] **Step 1: Write the failing test**

```java
package org.apache.hadoop.explorer.replicator.orchestrator.scheduler;

import org.apache.hadoop.explorer.replicator.orchestrator.entity.JobEntity;
import org.apache.hadoop.explorer.replicator.orchestrator.repository.JobRepository;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ScheduleReconcilerTest {

    private static final Instant NOW = Instant.parse("2026-10-08T12:00:00Z");

    private static JobEntity job(String id, String cron, Instant nextRunAt) {
        JobEntity job = new JobEntity();
        job.setId(id);
        job.setStatus("SCHEDULED");
        job.setScheduled(true);
        job.setCronExpression(cron);
        job.setNextRunAt(nextRunAt);
        return job;
    }

    @Test
    @DisplayName("Старт: устаревший next_run_at календарных задач пересчитывается, невалидные расписания снимаются")
    void reconcilesStoredSchedules() {
        JobEntity staleDaily = job("daily", "0 0 * * *", Instant.parse("2026-10-09T08:00:00Z"));
        JobEntity invalid = job("bad", "every tuesday", Instant.parse("2026-10-08T13:00:00Z"));
        JobEntity interval = job("interval", "@every_5m", Instant.parse("2026-10-08T12:03:00Z"));
        JobEntity overdue = job("overdue", "0 0 * * *", Instant.parse("2026-10-08T11:59:00Z"));
        JobEntity unplanned = job("unplanned", "@every_15m", null);

        JobRepository repo = mock(JobRepository.class);
        when(repo.findScheduledJobs()).thenReturn(List.of(staleDaily, invalid, interval, overdue, unplanned));

        int changed = new ScheduleReconciler(repo, null, null, null).reconcile(NOW);

        assertEquals(3, changed);
        assertEquals(Instant.parse("2026-10-09T00:00:00Z"), staleDaily.getNextRunAt());
        assertFalse(invalid.isScheduled());
        assertEquals("STOPPED", invalid.getStatus());
        assertTrue(invalid.getMessage().startsWith("Расписание отключено"), invalid.getMessage());
        assertEquals(Instant.parse("2026-10-08T12:03:00Z"), interval.getNextRunAt(), "интервальные задачи не трогаются");
        assertEquals(Instant.parse("2026-10-08T11:59:00Z"), overdue.getNextRunAt(), "просроченную задачу запустит ближайший тик");
        assertEquals(Instant.parse("2026-10-08T12:15:00Z"), unplanned.getNextRunAt());

        verify(repo).save(staleDaily);
        verify(repo).save(invalid);
        verify(repo).save(unplanned);
        verify(repo, never()).save(interval);
        verify(repo, never()).save(overdue);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn test -f backend/replicator/pom.xml -pl orchestrator -am -Dtest=ScheduleReconcilerTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: `COMPILATION ERROR` … `cannot find symbol: class ScheduleReconciler`, `method findScheduledJobs()`.

- [ ] **Step 3: Write minimal implementation**

`JobRepository`, после строки 51:

```java
    @Query("SELECT j FROM JobEntity j WHERE j.isScheduled = true")
    List<JobEntity> findScheduledJobs();
```

`ScheduleReconciler.java`:

```java
package org.apache.hadoop.explorer.replicator.orchestrator.scheduler;

import org.apache.hadoop.explorer.replicator.orchestrator.config.ReplicatorProperties;
import org.apache.hadoop.explorer.replicator.orchestrator.entity.JobEntity;
import org.apache.hadoop.explorer.replicator.orchestrator.repository.JobRepository;
import org.apache.hadoop.explorer.replicator.orchestrator.service.DistributedLockService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

/**
 * Brings stored schedules in line with {@link CronSchedule} on startup.
 *
 * <p>Rows written before calendar evaluation carry next_run_at computed as "previous run plus a
 * fixed interval", and expressions the old parser silently ran hourly. Calendar schedules
 * planned in the future are recomputed, rows without next_run_at are planned, invalid
 * expressions are disabled. Overdue rows are left for the next tick.
 */
@Component
public class ScheduleReconciler {

    private static final Logger log = LoggerFactory.getLogger(ScheduleReconciler.class);
    private static final Duration LOCK_LEASE = Duration.ofSeconds(60);

    private final JobRepository jobRepository;
    private final DistributedLockService lockService;
    private final TransactionTemplate txTemplate;
    private final ZoneId zone;

    @Autowired
    public ScheduleReconciler(JobRepository jobRepository,
                              @Autowired(required = false) DistributedLockService lockService,
                              @Autowired(required = false) PlatformTransactionManager transactionManager,
                              @Autowired(required = false) ReplicatorProperties properties) {
        this.jobRepository = jobRepository;
        this.lockService = lockService;
        this.txTemplate = transactionManager != null ? new TransactionTemplate(transactionManager) : null;
        this.zone = properties != null ? properties.getScheduler().getZoneId() : ZoneOffset.UTC;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void reconcileOnStartup() {
        if (lockService != null) {
            lockService.runWithLock(ReplicationScheduler.LOCK_NAME, LOCK_LEASE, () -> runInTransaction(Instant.now()));
        } else {
            runInTransaction(Instant.now());
        }
    }

    private void runInTransaction(Instant now) {
        if (txTemplate != null) {
            txTemplate.executeWithoutResult(status -> reconcile(now));
        } else {
            reconcile(now);
        }
    }

    /** Returns the number of jobs whose schedule changed. */
    int reconcile(Instant now) {
        int changed = 0;
        for (JobEntity job : jobRepository.findScheduledJobs()) {
            CronSchedule schedule;
            try {
                schedule = CronSchedule.parse(job.getCronExpression());
            } catch (InvalidCronExpressionException e) {
                ReplicationScheduler.disableInvalidSchedule(job, e);
                jobRepository.save(job);
                changed++;
                continue;
            }
            Instant planned = job.getNextRunAt();
            if (planned == null || (schedule.isCalendar() && planned.isAfter(now))) {
                Instant next = schedule.next(now, zone);
                if (!next.equals(planned)) {
                    job.setNextRunAt(next);
                    jobRepository.save(job);
                    changed++;
                }
            }
        }
        if (changed > 0) {
            log.info("Schedule reconciliation updated {} job(s)", changed);
        }
        return changed;
    }
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `make test-replicator-orchestrator`
Expected: `BUILD SUCCESS` (`@SpringBootTest`-контексты вызывают `reconcileOnStartup` на H2 без ошибок).

- [ ] **Step 5: Update documentation**

`docs/CONFIGURATION.md`, раздел 7.7, после таблицы выражений (задача 4) добавить:

```markdown
При старте оркестратора `ScheduleReconciler` (под блокировкой `cron_scheduler_lock`) сверяет все задачи с `is_scheduled = true`:
- невалидное выражение — расписание снимается: `is_scheduled = false`, статус `SCHEDULED` меняется на `STOPPED`, в `message` — «Расписание отключено: Некорректное cron-выражение '...': ...», в журнале `Schedule disabled for job '<id>': ...`. Исправьте выражение в задаче и включите расписание;
- календарное выражение с `next_run_at` в будущем — `next_run_at` пересчитывается (записи до перехода на `CronExpression` хранят время «предыдущий запуск + интервал»);
- задача без `next_run_at` получает ближайшее срабатывание;
- просроченный `next_run_at` не меняется: задачу запустит ближайший тик.

Итог пишется в журнал: `Schedule reconciliation updated N job(s)`.
```

- [ ] **Step 6: Commit (только по команде пользователя)**

```bash
git add backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/scheduler/ScheduleReconciler.java \
  backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/repository/JobRepository.java \
  backend/replicator/orchestrator/src/test/java/org/apache/hadoop/explorer/replicator/orchestrator/scheduler/ScheduleReconcilerTest.java \
  docs/CONFIGURATION.md
git commit -m "fix(replicator): reconcile stored schedules with cron evaluation on startup"
```

---

### Task 7: Javadoc `TokenBucketThrottler.requestTokens` — жесткие потолки 60/40 вместо заимствования

**Files:**
- Modify: `backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/throttler/TokenBucketThrottler.java:286-293` (Javadoc) и `:334`, `:339` (комментарии)
- Test: `backend/replicator/orchestrator/src/test/java/org/apache/hadoop/explorer/replicator/orchestrator/throttler/DcTrafficClassCapTest.java` (new)
- Docs: `docs/replicator-admin-guide.md:2369-2374` (раздел 8.4, пункты 2–3), `docs/replicator-user-guide.md:779`

**Interfaces:**
- Consumes: `TokenBucketThrottler#requestTokens(long, String, String, TrafficClass)`, `TopologyRegistry#setDcLimit(String, String, long)`.
- Produces: ничего нового; поведение не меняется.

Тест — характеризационный: на текущем коде он проходит сразу. Его задача — закрепить контракт, который теперь описывает Javadoc, чтобы будущая реализация заимствования меняла тест и документацию вместе.

- [ ] **Step 1: Write the pinning test**

```java
package org.apache.hadoop.explorer.replicator.orchestrator.throttler;

import org.apache.hadoop.explorer.replicator.orchestrator.config.ReplicatorProperties;
import org.apache.hadoop.explorer.replicator.orchestrator.topology.TopologyRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Class shares inside a DC-DC link are hard caps: an idle class does not lend its share.
 */
@DisplayName("Токен-бакет: доли HDFS и Kafka в канале DC-DC — потолок без заимствования")
class DcTrafficClassCapTest {

    private static final long DC_LIMIT = 10_000_000L;

    private TopologyRegistry topology;
    private TokenBucketThrottler throttler;

    @BeforeEach
    void setUp() {
        ReplicatorProperties properties = new ReplicatorProperties();
        properties.setGlobalLimitBytesPerSec(1024L * 1024 * 1024);
        topology = new TopologyRegistry(properties);
        throttler = new TokenBucketThrottler(properties, topology);
    }

    @Test
    @DisplayName("HDFS без Kafka получает не больше 60% канала")
    void hdfsAloneIsCappedAtSixtyPercent() {
        topology.setDcLimit("dc1", "dc2", DC_LIMIT);

        assertEquals(0.0, throttler.requestTokens(6_000_000, "dc1", "dc2", TokenBucketThrottler.TrafficClass.HDFS));
        // Link bucket still holds 4 MB; the 6 MB/s class bucket is empty: 3 MB / 6 MB/s = 0.5 s
        double wait = throttler.requestTokens(3_000_000, "dc1", "dc2", TokenBucketThrottler.TrafficClass.HDFS);
        assertEquals(0.5, wait, 0.05);
    }

    @Test
    @DisplayName("Kafka без HDFS получает не больше 40% канала")
    void kafkaAloneIsCappedAtFortyPercent() {
        topology.setDcLimit("dc1", "dc2", DC_LIMIT);

        assertEquals(0.0, throttler.requestTokens(4_000_000, "dc1", "dc2", TokenBucketThrottler.TrafficClass.KAFKA));
        double wait = throttler.requestTokens(2_000_000, "dc1", "dc2", TokenBucketThrottler.TrafficClass.KAFKA);
        assertEquals(0.5, wait, 0.05);
    }

    @Test
    @DisplayName("Ненастроенный канал: 100 МБ/с по умолчанию, HDFS упирается в 60 МБ/с")
    void unconfiguredLinkCapsHdfsAtSixtyPercentOfDefault() {
        long hdfsCap = (long) (100L * 1024 * 1024 * 0.60); // 62_914_560

        assertEquals(0.0, throttler.requestTokens(hdfsCap, "dc1", "dc2", TokenBucketThrottler.TrafficClass.HDFS));
        double wait = throttler.requestTokens(hdfsCap / 2, "dc1", "dc2", TokenBucketThrottler.TrafficClass.HDFS);
        assertEquals(0.5, wait, 0.05);
    }
}
```

- [ ] **Step 2: Run test**

Run: `mvn test -f backend/replicator/pom.xml -pl orchestrator -am -Dtest=DcTrafficClassCapTest -Dsurefire.failIfNoSpecifiedTests=false`
Expected: `Tests run: 3, Failures: 0` — тест фиксирует текущее поведение.

- [ ] **Step 3: Fix Javadoc and comments**

Строки 286–293 заменить на:

```java
    /**
     * Hierarchical token request (HTB without borrowing):
     * <ol>
     *   <li>Global bucket: limit across all DC links.</li>
     *   <li>DC link bucket ({@code dc:srcDc->dstDc}): shared by HDFS and Kafka, keeps the WAN link
     *       within its limit. Without an explicit limit {@link TopologyRegistry#getDcLimit} returns
     *       100 MB/s.</li>
     *   <li>Traffic class bucket, a hard cap inside the link: KAFKA up to 40% of the link
     *       ({@code dcKafkaBuckets}), HDFS up to 60% ({@code dcHdfsBuckets}). An idle class does not
     *       lend its share: with no Kafka traffic HDFS still gets at most 60% of the link.</li>
     *   <li>HDFS cluster-pair bucket ({@code hdfs:src->dst}) when a pair limit is configured.</li>
     * </ol>
     * Every bucket on the path is charged; the returned wait is the maximum over them, in seconds.
     */
```

Строка 334: комментарий `// 40% гарантированная полоса для Kafka` → `// hard cap: 40% of the link for Kafka`. Строка 339: `// 60% гарантированная полоса для HDFS` → `// hard cap: 60% of the link for HDFS`. Комментарий строки 332 `// HTB Subclass: гарантированные доли и изоляция классов обслуживания` → `// Traffic class caps; unused share is not lent to the other class`.

- [ ] **Step 4: Update documentation**

`docs/replicator-admin-guide.md`, раздел 8.4: пункты 2 и 3 (строки 2369–2374) заменить одним пунктом, остальные перенумеровать (пункт 4 → 3):

```markdown
2. Доли классов трафика — жесткий потолок внутри канала, заимствования нет:
   - HDFS: не больше 60% канала (например, 600 МБ/с при канале 1000 МБ/с);
   - Kafka: не больше 40% канала (400 МБ/с).
   - Неиспользованную долю другой класс не забирает: при простое Kafka репликация HDFS все равно ограничена 60% канала, и наоборот. Канал без явного лимита в топологии троттлер считает равным 100 МБ/с (`TopologyRegistry.getDcLimit`), то есть HDFS по нему идет не быстрее 60 МБ/с на узел оркестратора. Чтобы поднять потолок, задайте лимит канала явно.
```

`docs/replicator-user-guide.md`, строка 779: «Kafka получает гарантированную квоту 40% без потолка в 40G» → «Kafka получает квоту 40% канала (жесткий потолок, неиспользованную долю HDFS Kafka не забирает) без верхней отсечки на 40G».

- [ ] **Step 5: Run throttler tests**

Run: `mvn test -f backend/replicator/pom.xml -pl orchestrator -am -Dtest='DcTrafficClassCapTest,TokenBucketThrottlerTest,TokenBucketClusterScalingTest,ZeroLimitBlocksTrafficTest,KafkaAutoBandwidthTest' -Dsurefire.failIfNoSpecifiedTests=false`
Expected: `BUILD SUCCESS`.

- [ ] **Step 6: Commit (только по команде пользователя)**

```bash
git add backend/replicator/orchestrator/src/main/java/org/apache/hadoop/explorer/replicator/orchestrator/throttler/TokenBucketThrottler.java \
  backend/replicator/orchestrator/src/test/java/org/apache/hadoop/explorer/replicator/orchestrator/throttler/DcTrafficClassCapTest.java \
  docs/replicator-admin-guide.md docs/replicator-user-guide.md
git commit -m "docs(replicator): describe HDFS/Kafka link shares as hard caps without borrowing"
```

---

### Task 8: удаление `frontend/common/types/generated`

**Files:**
- Delete: `frontend/common/types/generated/` (`index.ts`, `yarn.ts`, `hdfs.ts`, `sql.ts`, `spark.ts`)
- Modify: `frontend/common/types/index.ts`
- Modify: `frontend/package.json` (+ `frontend/package-lock.json` через `npm uninstall`)
- Docs: `README.md:91`, `AGENTS.md:25`, `frontend/common/README.md:49-50`

**Interfaces:**
- Consumes: ничего.
- Produces: `@hadoop-explorer/common` перестает экспортировать пространства имен `YarnApi`, `HdfsApi`, `SqlApi`, `SparkApi`; `UserSession` и `AuthResponse` остаются.

- [ ] **Step 1: Confirm nothing imports the generated types**

Run: `grep -rnw "YarnApi\|HdfsApi\|SqlApi\|SparkApi" frontend/apps frontend/common --include='*.ts' --include='*.svelte' | grep -v node_modules | grep -v "common/types/generated"`
Expected: пустой вывод (`YarnApiClient` и т.п. не совпадают с `-w`).

Run: `grep -rn "types/generated" frontend --include='*.ts' --include='*.svelte' --include='*.json' | grep -v node_modules`
Expected: только `frontend/common/types/index.ts:2:export * from './generated';`.

- [ ] **Step 2: Remove the directory and the re-export**

```bash
git rm -r frontend/common/types/generated
```

`frontend/common/types/index.ts` — целиком:

```ts
export * from './auth';
```

- [ ] **Step 3: Remove the unused generator dependency**

Run: `cd frontend && npm uninstall -D openapi-typescript`
Expected: строка `"openapi-typescript": "^7.13.0"` исчезла из `devDependencies` в `frontend/package.json`; `package-lock.json` обновлен (не читать целиком, проверять `git diff --stat frontend/package-lock.json`).

- [ ] **Step 4: Update documentation**

`README.md`, строка 91:

```text
│   ├── common/               # Общие UI-компоненты, API-клиенты, типы авторизации (types/auth.ts)
```

`AGENTS.md`, строка 25:

```text
│   ├── common/               # Общие типы (types/auth.ts), API клиенты, UI компоненты
```

`frontend/common/README.md`, раздел «Типы (`types/`)» (строки 49–50) заменить одной строкой (заодно исправлен перечень интерфейсов: в `auth.ts` объявлены `UserSession` и `AuthResponse`):

```markdown
- `types/auth.ts` — интерфейсы `UserSession` и `AuthResponse`. Типы ответов API каждое приложение объявляет само в `apps/<app>/src/types.ts`.
```

- [ ] **Step 5: Run frontend checks and build**

Run: `make test-ui`
Expected: `svelte-check` по всем пяти приложениям без ошибок, затем Vitest — все тесты зеленые.

Run: `make frontend-build`
Expected: пять `vite build` завершаются `✓ built in ...`. Сборка пишет в `backend/*/src/main/resources/static/` — каталоги в `.gitignore` (строка 94), `git status` их не покажет.

- [ ] **Step 6: Commit (только по команде пользователя)**

```bash
git add -A frontend/common/types frontend/package.json frontend/package-lock.json README.md AGENTS.md frontend/common/README.md
git commit -m "chore(frontend): remove unused generated OpenAPI types and openapi-typescript"
```

---

## Известные риски и неизвестные

- Тесты сервисов и общий Spring-контекст: после задачи 3 все запросы MockMvc идут с `127.0.0.1`, а контекст кэшируется между тестовыми классами. В оркестраторе 7 вызовов `/api/v1/auth/login` при лимите входа 10 подряд — проходит с запасом, но порядок классов не гарантирован. Шаг 6 задачи 3 описывает выключение в тестовой конфигурации сервиса.
- `server.forward-headers-strategy` под Kubernetes: поведение по умолчанию в Spring Boot 3.3 помечено [проверить]. Если Tomcat `RemoteIpValve` включен, он уже подменяет `remoteAddr` для пиров из частных сетей, и `trusted-proxies` применяется поверх.
- Корзины rate limiter и счетчики локальны для реплики: при N репликах за балансировщиком фактический лимит до N раз выше настроенного.
- `JobController` сейчас отдает HTTP 500 на прочие `IllegalArgumentException` из `JobService.createJob` (например, нет `sourceClusterId`); план исправляет только cron.
- В цепочках безопасности стартера и оркестратора остаются `permitAll` для `/v3/api-docs/**` и `/swagger-ui/**`, хотя springdoc не подключен; вне объема плана.

## Self-Review

1. Покрытие брифа: п.1 rate limiter — задачи 1–3 (фильтр, `/api/v1/auth/login` и SSO, ключ IP/пользователь, `X-Forwarded-For` только от `trusted-proxies`, 429 + `Retry-After`, ключи `hadoop.security.rate-limiter.*`); п.2 cron — задачи 4–6 (`CronExpression`, макросы включая `@weekly`, полночь для `0 0 * * *`, 400 на невалидных, сверка существующих записей); п.3 throttler — задача 7 и решение Р7; п.4 generated — задача 8 с `make test-ui` и сборкой.
2. Плейсхолдеры: единственная пометка `[проверить]` — в документации о Kubernetes и о наличии `junit-jupiter-params`, оба с командой/условием проверки.
3. Согласованность имен: `RateLimiterService.Tier`/`Decision`/`tryConsume` (задачи 2–3), `ClientIpResolver#resolve` (1, 3), `CronSchedule.parse`/`next`/`isCalendar`, `InvalidCronExpressionException(String, String)`, `ReplicationScheduler.LOCK_NAME`/`disableInvalidSchedule`, `ReplicatorProperties#getScheduler().getZoneId()`, `JobRepository#findScheduledJobs` (4–6) совпадают во всех задачах.
