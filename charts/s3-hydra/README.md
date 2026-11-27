# s3-hydra Helm chart

Чарт предназначен для установки S3-шлюза на Kubernetes 1.23+ с внешней
PostgreSQL и узлами Linux/amd64. Для первого выпуска образ по умолчанию —
`ghcr.io/vasiliyisaichkin/s3-hydra:v0.1.0`.
При пустом `image.tag` Helm использует `appVersion` чарта.

## Подготовка установки

1. Подготовьте PostgreSQL с TLS и двумя отдельными ролями `hydra_migration` и
   `hydra_runtime`. Владелец базы для миграций — `hydra_migration`. Для
   частного CA укажите `database.ca.configMapName` или `database.ca.secretName`
   и ключ `database.ca.key`. По умолчанию Hydra проверяет сертификат сервера
   через системный CA bundle образа.
2. Сгенерируйте разные UUID для `identity.installationId` и `identity.siteId`
   и сохраните их для обновлений и восстановления из резервной копии.
   `instanceIdEnv` получает UID каждого Pod через Downward API.
3. Укажите канонический HTTPS origin панели в `management.publicOrigin`.
   Настройте отдельную TLS-точку входа для S3 и добавьте её hostname в
   `frontend.virtualHostDomains` при использовании внешнего Gateway/Ingress.
   Чарт включает собственный S3 Ingress host и короткие DNS-имена своего
   Service. Полный DNS-суффикс кластера укажите явно, если клиенты его используют.
4. Перед первым запуском подготовьте namespace, ServiceAccounts, CA, ссылки
   на секреты, сертификаты Ingress и доступ к реестру из ваших values.
   Используйте `valueFrom.secretKeyRef` или подстановку
   `value: vault:<path>#<key>` от внешнего injector. Настройки injector
   (`serviceAccountName`, `automountServiceAccountToken`, `podAnnotations`,
   `env`, `extraVolumes`, `extraVolumeMounts`) задаются для каждой роли.

| Pod | Поля `env` для учётных данных |
| --- | --- |
| `runtime` | `HYDRA_DATABASE_DSN`, `HYDRA_MASTER_KEYRING` |
| `migration` | `HYDRA_MIGRATION_DSN` |
| `bootstrapAdmin` | `HYDRA_DATABASE_DSN`, `HYDRA_MASTER_KEYRING`, `HYDRA_BOOTSTRAP_LOGIN`, `HYDRA_BOOTSTRAP_PASSWORD` |

`networkPolicy.enabled` по умолчанию включён. Ingress разрешён Pod того же
namespace отдельно на S3, management и operations. Задайте доступ от своего
контроллера Ingress/Gateway и системы мониторинга на соответствующих портах
в `networkPolicy.ingress`. Runtime egress требует явных правил
`networkPolicy.egress` для PostgreSQL, S3 и других настроенных зависимостей.
Миграции и bootstrap используют отдельные `networkPolicy.jobsEgress`.
DNS по умолчанию доступен по TCP/UDP 53 в `kube-system`. Для NodeLocal DNS
настройте `networkPolicy.dnsPeers` под адреса DNS и поведение CNI.

Включите `ingress.s3.enabled` и `ingress.management.enabled` по необходимости
и укажите разные `host` и ссылки `tlsSecretName`. Аннотации контроллера
задаются отдельно для каждого Ingress. S3-прокси должен сохранять исходные
URI, query и Host для SigV4 и передавать тела потоково.

- Для S3 задайте ограничения размера и таймауты под свои загрузки.
- Для панели отключите буферизацию SSE на прокси.
- Для peer задайте `peer.enabled`, `peer.sites`, `peer.initialPrimarySiteId`,
  правила входа/выхода и Secret с файлами `ca.crt`, `tls.crt`, `tls.key`.
  Peer Service принимает mTLS и использует отдельную внешнюю маршрутизацию.

## Порядок запуска

Для новой основной площадки включите `bootstrapAdmin.enabled` на первую
установку. После подтверждения входа созданного администратора отключите этот
Job и удалите временные ссылки на его login и password. Для самостоятельного
этапа подготовки БД используйте `runtime.enabled: false`.

Обычный Helm запускает migration как `pre-install,pre-upgrade` hook. Для
Argo CD установите `migration.hook: argo` и выполните полный Sync. Он создаст
сетевую политику Jobs и их ConfigMaps перед миграциями, затем выполнит
bootstrap и применит Deployment. PostgreSQL, внешние ServiceAccounts и
остальные предварительные ресурсы должны быть готовы до запуска hooks.
После успешного запуска hooks удаляются автоматически. При сбое Job и
его ConfigMap доступны для диагностики до повторного запуска.

Подготовьте `install-values.yaml` на основе [примера](examples/values.yaml)
и используйте локальный chart package или каталог.

```sh
helm upgrade --install s3-hydra . --namespace hydra --values install-values.yaml --wait --timeout 10m
```

Rollout создаёт один дополнительный Pod и ждёт его `/readyz` перед заменой
старого. Оставьте на узлах ресурсы ещё для одного Pod. Процесс получает
SIGTERM и запускает drain, для которого `shutdown.gracePeriodSeconds` по
умолчанию равен 30 секундам. Kubernetes даёт ещё 10 секунд на завершение
процесса. Проверки `/livez`, `/readyz` и метрики `/metrics` обслуживает
отдельный operations Service.

## Проверка шаблонов

```sh
helm lint --strict . -f examples/values.yaml
helm template s3-hydra . --namespace hydra -f examples/values.yaml
helm lint --strict . -f examples/values.yaml -f tests/argo-values.yaml
helm template s3-hydra . --namespace hydra -f examples/values.yaml -f tests/argo-values.yaml
```

Для отрицательной проверки добавьте `--set ports.peer=9000` или
`--set-string image.tag=latest` к команде `helm template` с example values.
Обе команды должны завершиться с ошибкой.
