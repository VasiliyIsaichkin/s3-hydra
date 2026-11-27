// Generated from docs/contracts/management.openapi.yaml; do not edit.
export interface paths {
    "/audit": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Получить аудит управления без значений секретов */
        get: operations["listAudit"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/auth/login": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Войти по локальным login/password
         * @description Проверка точного Origin обязательна и до существования сессии. Ошибка
         *     входа не различает неизвестный login и неверный password. Успех создаёт
         *     новую сессию; её токен есть только в HttpOnly cookie. Пароль и тело
         *     запроса не сохраняются в idempotency/audit/logs. Rate limit обязателен.
         */
        post: operations["login"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/auth/logout": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Завершить собственную сессию
         * @description Разрешено обеим ролям как действие аутентификации; отзывает cookie и SSE feed сессии.
         */
        post: operations["logout"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/auth/password": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Сменить собственный локальный пароль
         * @description If-Match относится к revision собственного пользователя из auth/session. Все его сессии отзываются.
         */
        post: operations["changeOwnPassword"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/auth/session": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Получить собственную сессию и CSRF-токен */
        get: operations["getSession"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/buckets": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Перечислить логические бакеты */
        get: operations["listBuckets"];
        put?: never;
        /**
         * Создать логическую конфигурацию с явной политикой конфликтов
         * @description Не вызывает physical CreateBucket. До активации источника данные не готовы.
         */
        post: operations["createBucket"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/buckets/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        /** Получить логический бакет */
        get: operations["getBucket"];
        put?: never;
        post?: never;
        /**
         * Удалить только логическую конфигурацию
         * @description Физические buckets/objects/versions не удаляются. При незавершённых
         *     операциях, MPU или обязательствах репликации — 409 ResourceBusy.
         *     Сохранение необходимых журнала/tombstones не обходится удалением конфигурации.
         */
        delete: operations["deleteBucketConfiguration"];
        options?: never;
        head?: never;
        /**
         * Изменить отображаемое имя логического бакета
         * @description S3-имя неизменно; политики меняются отдельным endpoint.
         */
        patch: operations["updateBucket"];
        trace?: never;
    };
    "/buckets/{id}/policy": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        /** Получить desired/applied политику */
        get: operations["getBucketPolicy"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        /**
         * Изменить общую поддержанную native-политику
         * @description If-Match относится к policy revision. Нет implicit downgrade/emulation
         *     или vendor branches. Проверяются все bindings, frontend, used capabilities
         *     и история под актуальной revision; unknown/forbidden критической функции
         *     не разрешают применение. Положительный GET не доказывает PUT/conditions.
         */
        patch: operations["updateBucketPolicy"];
        trace?: never;
    };
    "/buckets/{id}/sources": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        /** Перечислить bindings физических источников */
        get: operations["listBucketSources"];
        put?: never;
        /**
         * Создать candidate binding и проверить совместимость
         * @description If-Match обязателен и относится к родительскому bucket. observeExternal
         *     default true, readPriority не меняет проверку актуальности. До активации
         *     выполняются пробы/admission, затем сверка существующих данных. Несовместимые
         *     used features дают 409 SourceCapabilityConflict с missing list. Поздно
         *     выявленная проблема отражается blocked/partial Operation, без активации.
         *     При явном inert S3-only recovery пустой каталог без probe history допускает
         *     настройку initializing binding до basic probe. Capability evidence не
         *     создаётся; native mutations и S3 ingress закрыты до проверенного apply.
         */
        post: operations["attachSource"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/buckets/{id}/sources/{sourceId}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
                /** @description Стабильный UUID физического источника в binding */
                sourceId: components["parameters"]["SourceId"];
            };
            cookie?: never;
        };
        /** Безопасная конфигурация и статус наблюдения binding */
        get: operations["getSourceBinding"];
        put?: never;
        post?: never;
        /**
         * Отсоединить источник без удаления физических данных
         * @description If-Match относится к binding revision. Незавершённые обязательства/последняя нужная копия дают 409 ResourceBusy.
         */
        delete: operations["detachSource"];
        options?: never;
        head?: never;
        /**
         * Изменить режим, расписание или последовательный порядок чтения
         * @description If-Match относится к binding revision; admission под текущей bucket revision повторяется атомарно.
         */
        patch: operations["updateSourceBinding"];
        trace?: never;
    };
    "/buckets/{id}/sources/{sourceId}/reconcile": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
                /** @description Стабильный UUID физического источника в binding */
                sourceId: components["parameters"]["SourceId"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Запланировать сверку в текущем режиме наблюдения
         * @description Не меняет режим или baseline. Работает в общих site/source budgets; повтор не создаёт второй обход.
         */
        post: operations["reconcileSourceBinding"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/capabilities": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Перечислить безопасные сводки возможностей источников */
        get: operations["listCapabilitySummaries"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/credentials": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Перечислить метаданные импортированных provider profiles */
        get: operations["listCredentials"];
        put?: never;
        /**
         * Импортировать существующий AccessKey/SecretKey профиль
         * @description Нет cloud IAM API/выпуска провайдерских ключей. Ciphertext хранится в PG;
         *     мастер-ключ поступает injector, приложение не вызывает Vault API/SDK.
         *     clientPrincipalId — отдельное явное разрешение использовать профиль
         *     клиентом S3 с grants этого принципала; backend usage его не подразумевает.
         */
        post: operations["importCredential"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/credentials/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        /** Получить метаданные импортированного профиля */
        get: operations["getCredential"];
        put?: never;
        post?: never;
        /**
         * Удалить неиспользуемый профиль
         * @description Используемый источником/операцией профиль даёт 409 ResourceBusy; это не отзыв cloud IAM key.
         */
        delete: operations["deleteCredential"];
        options?: never;
        head?: never;
        /**
         * Изменить профиль, явно заменить пару или клиентский alias
         * @description Замена пары — её ротация с If-Match и повторными пробами всех затронутых
         *     источников. Desired отличается от applied до успешной проверки. Смена
         *     AccessKeyId проверяет уникальность обеих namespaces. Старые evidence
         *     не переносятся на новое поколение credentials.
         */
        patch: operations["updateCredential"];
        trace?: never;
    };
    "/credentials/{id}/reveal": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Явно раскрыть сохранённую импортированную пару
         * @description Сервер проверяет актуальную ревизию и статус материала. Аудит фиксирует факт раскрытия и отметку об обосновании запроса.
         */
        post: operations["revealCredential"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/events": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Подписаться на один безопасный SSE feed вкладки
         * @description Cookie/session те же, что у REST; токенов в URL нет. На первом подключении
         *     cursor из snapshot передаётся query; при reconnect Last-Event-ID имеет
         *     приоритет. Cursor scoped к site/feed epoch/authorization generation.
         *     Истёкший/несовместимый cursor: resync_required и закрытие, затем snapshot.
         *     Некорректный cursor не отражается в ошибке. Каждый SSE frame имеет id:
         *     eventId, event: kind, data: JSON EventEnvelope. Heartbeat — комментарий.
         *     Нет provider payload/секретов. Full-only invalidations principals/keys/credentials/
         *     users/audit исключаются до сериализации и при replay для read_only.
         *     Очередь и агрегация ограничены; медленный клиент получает resync_required.
         */
        get: operations["subscribeEvents"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/keys": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Перечислить метаданные собственных S3-ключей */
        get: operations["listKeys"];
        put?: never;
        /**
         * Выпустить собственный S3-ключ
         * @description Это ключ s3-hydra, не выпуск cloud IAM credentials. Secret Key возвращается
         *     отдельным чувствительным DTO при создании; далее — только explicit reveal.
         *     AccessKeyId уникален среди own keys и импортированных provider profiles.
         *     Идемпотентный replay возвращает 200 с тем же Key ID без sensitive DTO;
         *     secret не хранится в кэше результата и не выдаётся повторно этим route.
         */
        post: operations["createKey"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/keys/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        /** Получить метаданные собственного ключа */
        get: operations["getKey"];
        put?: never;
        post?: never;
        /**
         * Отозвать собственный S3-ключ
         * @description Сохраняет безопасную запись аудита и tombstone; не обещает мгновенный отзыв на изолированной площадке.
         */
        delete: operations["revokeKey"];
        options?: never;
        head?: never;
        /**
         * Изменить имя, bucket grants или срок собственного S3-ключа
         * @description Переключение выбранного bucket grant между simple и advanced не требует
         *     смены клиентской ключевой пары. Переданный grants полностью заменяет
         *     список; пропущенные поля сохраняются. Эффективные права — пересечение
         *     key grants и grants enabled Principal. AccessKeyId, Secret Key,
         *     principalId и состояние revoke через PATCH не меняются; неизвестные
         *     поля запроса дают 400. expiresAt=null снимает срок, наступивший срок
         *     запрещает клиентскую аутентификацию даже при state=active. PATCH не
         *     восстанавливает отозванный ключ. Аудит key_update и full-only SSE
         *     invalidation не содержат ключевого материала.
         */
        patch: operations["updateKey"];
        trace?: never;
    };
    "/keys/{id}/reveal": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Явно получить сохранённый Secret Key
         * @description Сервер повторно проверяет full_access, актуальную ревизию и срок действия ключа. Аудит фиксирует факт раскрытия и отметку об обосновании запроса.
         */
        post: operations["revealKey"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/operations": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Перечислить безопасный прогресс операций
         * @description Секретные ресурсы редактируются из targets/reason обеим ролям; route не раскрывает credentials/users/audit.
         */
        get: operations["listOperations"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/operations/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        /** Получить безопасный desired/applied прогресс */
        get: operations["getOperation"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/overview/attention": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Получить локальный список состояний, требующих внимания
         * @description Читает только локальные служебные данные. Сначала идут состояния,
         *     требующие действия, затем деградация. hasMore означает, что в список
         *     из 24 элементов вошли только наиболее приоритетные результаты.
         *     Состояние источника учитывает актуальные поколения настроек и учётных данных.
         *     Сбои завершившихся операций показываются в течение 24 часов. Для диагностики
         *     и применения настроек источника учитывается последняя повторяемая операция.
         */
        get: operations["getOverviewAttention"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/principals": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Перечислить клиентских S3-принципалов */
        get: operations["listPrincipals"];
        put?: never;
        /** Создать клиентского S3-принципала с bucket grants */
        post: operations["createPrincipal"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/principals/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        /** Получить клиентского S3-принципала */
        get: operations["getPrincipal"];
        put?: never;
        post?: never;
        /**
         * Отключить принципал и его S3-доступ
         * @description Tombstone сохраняет аудит и идентичность; own keys и provider aliases больше не авторизуются локально.
         */
        delete: operations["deletePrincipal"];
        options?: never;
        head?: never;
        /** Изменить S3-права или состояние принципала */
        patch: operations["updatePrincipal"];
        trace?: never;
    };
    "/recovery/compaction": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Показать безопасные агрегаты хранения журнала */
        get: operations["getRecoveryCompaction"];
        put?: never;
        /**
         * Поставить безопасную компактизацию в очередь
         * @description Новая команда с Idempotency-Key. Worker повторно проверяет возраст,
         *     snapshot coverage, applied ACK и pins. Запрос не разрешает удалять
         *     pending операции или историю объектов по возрасту. Blocked/pinned
         *     показывается отдельно от succeeded. Это не VACUUM FULL.
         */
        post: operations["runRecoveryCompaction"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/recovery/s3": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Состояние явного восстановления новой установки из S3 */
        get: operations["getS3ReconstructionStatus"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/recovery/s3/previews": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Запустить полный read-only preview всех настроенных бакетов
         * @description Только явный recover-s3 в новой установке. If-Match относится к /recovery/s3.
         *     LIST/HEAD/GET идут фоном с ограниченными страницами и pacing; объекты,
         *     настройки и чужие MPU не меняются. Preview не импортирует каталог.
         */
        post: operations["createS3RecoveryPreview"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/recovery/s3/previews/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        /** Безопасный статус preview без тел и credentials */
        get: operations["getS3RecoveryPreview"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/recovery/s3/previews/{id}/apply": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Повторно проверить кандидатов и опубликовать новый каталог
         * @description If-Match и previewRevision фиксируют просмотренное решение. Неразрешённые
         *     конфликты и неподтверждённая потеря unversioned bytes блокируют apply.
         *     До финальной PG транзакции S3 ingress и native workers остаются инертными.
         *     Старая logical history/аккаунты/ключи из S3 не восстанавливаются.
         */
        post: operations["applyS3RecoveryPreview"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/recovery/s3/previews/{id}/conflicts": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        /** Кандидаты ручного выбора и возможной потери неверсионируемых bytes */
        get: operations["listS3RecoveryConflicts"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/recovery/s3/previews/{id}/resolutions": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /** Выбрать существующего кандидата точного Key */
        post: operations["resolveS3RecoveryConflict"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/settings": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Получить безопасные бизнес-настройки */
        get: operations["getSettings"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        /**
         * Изменить режим клиентского S3-входа
         * @description own_only/provider_only/both не меняют UI-auth и не убирают backend credentials.
         */
        patch: operations["updateSettings"];
        trace?: never;
    };
    "/sites": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Перечислить стабильные площадки */
        get: operations["listSites"];
        put?: never;
        /**
         * Зарегистрировать стабильный ID площадки
         * @description Создаёт запись управления; не создаёт Kubernetes/PG, mTLS credentials или сетевые ресурсы.
         */
        post: operations["createSite"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/sites/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        /** Получить площадку */
        get: operations["getSite"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        /** Изменить имя площадки */
        patch: operations["updateSite"];
        trace?: never;
    };
    "/sites/{id}/primary": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Назначить площадку primary
         * @description If-Match относится к выбранной площадке. Назначение — отдельная команда
         *     с порядком управления; поздняя команда выигрывает после обмена. Под
         *     partition видимая primary может различаться. Clock skew даёт предупреждение,
         *     не блокировку. Команда не обрывает начатую запись и не назначает primary Pod/S3.
         */
        post: operations["assignPrimarySite"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/sites/{id}/rejoin": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        /** Показать доступность journal и snapshot со сверкой S3 */
        get: operations["getRejoinOptions"];
        put?: never;
        /**
         * Выбрать безопасный способ межплощадочного возвращения
         * @description If-Match и siteRevision должны совпадать с актуальной площадкой. Повторно
         *     проверяется доступность варианта. 14d или проблема журнала блокирует
         *     auto merge, но не локальную работу. Snapshot+S3 не отбрасывает локальные
         *     pending операции. Причина решения сохраняется в безопасном аудите.
         */
        post: operations["chooseRejoin"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/sites/{id}/replacement": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Исключить потерянную identity и зарегистрировать новую площадку
         * @description Старый site ID никогда не используется новой PG. Primary меняется отдельной
         *     командой. Требуется подтверждение внешнего исключения старого процесса и
         *     его доступа к S3; peer retirement не является физическим fencing.
         *     Membership/сертификат и runtime roster новой площадки доставляются отдельно.
         *     Старые delivery obligations сохраняются до проверенного replacement checkpoint.
         */
        post: operations["replaceDiscardedPeerDatabase"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/snapshot": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /**
         * Получить безопасный снимок управления и начальный SSE cursor
         * @description Возвращает согласованную локальную границу и первую страницу каждой
         *     коллекции. Продолжения читаются по соответствующему GET collection
         *     с его nextCursor и collectionRevision. Коллекции никогда молча не
         *     обрезаются. Здесь нет каталога объектов, всей очереди, сессий, CSRF,
         *     keys, credentials, users или audit. Cursor связывается с площадкой,
         *     feed epoch и поколением прав. Межплощадочный глобальный snapshot не обещан.
         */
        get: operations["getSnapshot"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/snapshots": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Перечислить безопасные статусы снимков */
        get: operations["listRecoverySnapshots"];
        put?: never;
        /**
         * Поставить создание снимка локальной площадки в долговечную очередь
         * @description Получатель должен быть другой зарегистрированной активной площадкой.
         *     Команда создаёт новый immutable request, не редактирует существующий
         *     snapshot; повтор определяется Idempotency-Key. Generation проверяется
         *     в исходной транзакции. WAN и S3 обход не выполняются в HTTP-транзакции.
         *     Grant и содержимое снимка доступны только внутреннему mTLS протоколу.
         */
        post: operations["createRecoverySnapshot"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/snapshots/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        /** Прочитать безопасный статус снимка */
        get: operations["getRecoverySnapshot"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/sources": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Перечислить безопасную конфигурацию физических источников */
        get: operations["listSources"];
        put?: never;
        /**
         * Подключить существующий физический bucket и запустить пробы
         * @description credentialId — только writeOnly ссылка на предварительно импортированный
         *     профиль. Пробы используют лишь свои временные объекты и очищают все
         *     версии/delete markers/MPU. Не меняют user data, versioning/Object Lock,
         *     lifecycle/CORS и другие пользовательские настройки. Нет physical CreateBucket.
         */
        post: operations["createSource"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/sources/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        /** Получить безопасный физический источник */
        get: operations["getSource"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        /**
         * Изменить подключение и повторно проверить admission
         * @description Endpoint и bucketName образуют physical identity источника. Изменение
         *     любого из них in-place запрещено, если Source bound, имеет version
         *     mappings, незавершённую probe cleanup, MPU или repair obligations:
         *     409 ResourceBusy до принятия desired-конфигурации. Безопасное message
         *     объясняет следующий путь: создать новый Source, добавить binding и
         *     явно detach старый после завершения его обязательств. Старые native
         *     VersionId нельзя перенаправлять на другой physical bucket. Изменить
         *     endpoint/bucketName можно только у unbound clean descriptor.
         *     Region/addressingStyle/credential generation могут изменяться с
         *     revalidation того же physical identity; они не перемещают данные или
         *     mappings. Изменение подключения инвалидирует evidence и проходит пробы.
         *     Активная конфигурация сохраняется отдельно от desired до успешной
         *     проверки. Недоступность не расширяет bucket capabilities.
         */
        patch: operations["updateSource"];
        trace?: never;
    };
    "/sources/{id}/capabilities": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        /** Получить capabilities с отдельными свидетельствами по операциям */
        get: operations["getSourceCapabilities"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/sources/{id}/diagnostics": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Повторить безопасные функциональные пробы
         * @description If-Match относится к source. Неочищаемые/необратимые тесты пропускаются
         *     как unknown; очистка собственных временных объектов отслеживается до
         *     завершения. Retention/Governance не обходятся. Пробы здесь — будущая
         *     функция продукта, не разрешение выполнять их в документальной стадии.
         */
        post: operations["rerunSourceDiagnostics"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/status": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Получить безопасное здоровье, автономность и агрегаты */
        get: operations["getStatus"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/uploads/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        /** Получить безопасное состояние multipart и его владельца */
        get: operations["getMultipartOwnership"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/uploads/{id}/handoff": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Передать загрузку другой площадке после остановки dispatch старого epoch
         * @description Команду принимает текущий владелец открытой загрузки. Ready/TTL не дают
         *     takeover неизвестного запроса. После terminal drain target проверяет
         *     accepted manifest и native anchor, затем увеличивает owner epoch.
         *     При unknown или недоступном anchor операция остаётся в ожидании.
         */
        post: operations["handoffMultipartOwnership"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/users": {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        /** Перечислить операторов UI */
        get: operations["listUsers"];
        put?: never;
        /**
         * Создать локального оператора UI
         * @description Пароль только writeOnly, хранится как hash. UUID пользователя отделён от local credentials.
         */
        post: operations["createUser"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
    "/users/{id}": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        /** Получить оператора UI */
        get: operations["getUser"];
        put?: never;
        post?: never;
        delete?: never;
        options?: never;
        head?: never;
        /**
         * Изменить login, имя, роль или отключить оператора
         * @description Нельзя локально отключить/понизить последнего активного full_access.
         *     Изменение прав инвалидирует соответствующие сессии/SSE и поколение
         *     cursor; изолированная площадка узнает изменение после обмена.
         */
        patch: operations["updateUser"];
        trace?: never;
    };
    "/users/{id}/password": {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        get?: never;
        put?: never;
        /**
         * Заменить локальный пароль оператора и отозвать его сессии
         * @description If-Match относится к user. Password/hash никогда не возвращаются.
         */
        post: operations["resetUserPassword"];
        delete?: never;
        options?: never;
        head?: never;
        patch?: never;
        trace?: never;
    };
}
export type webhooks = Record<string, never>;
export interface components {
    schemas: {
        AbortIncompleteMultipart: {
            daysAfterInitiation: number;
        };
        /** @enum {string} */
        AddressingStyle: "path" | "virtual_hosted";
        AdvancedBucketGrant: {
            bucketId: components["schemas"]["Uuid"];
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            mode: "advanced";
            operations: components["schemas"]["S3Permission"][];
        };
        AppliedSourcePolicy: {
            actual?: {
                nativeSettings?: components["schemas"]["NativeSettings"];
                versioningMode?: components["schemas"]["VersioningMode"];
            };
            actualCheckedAt?: components["schemas"]["UtcTimestamp"];
            appliedAt?: components["schemas"]["UtcTimestamp"];
            appliedRevision?: components["schemas"]["Revision"];
            reason?: components["schemas"]["SafeReason"];
            sourceId: components["schemas"]["Uuid"];
            state: components["schemas"]["ApplyState"];
        };
        /** @enum {string} */
        ApplyState: "pending" | "applying" | "applied" | "partial" | "blocked" | "failed";
        AuditPage: {
            collectionRevision: components["schemas"]["Revision"];
            items: components["schemas"]["AuditRecord"][];
            nextCursor: components["schemas"]["NextCursor"];
        };
        /** @description Без raw body, diff с secret, key values, hashes, CSRF, session tokens или signed URLs */
        AuditRecord: {
            /** @enum {string} */
            action: "login" | "logout" | "password_change" | "site_create" | "site_update" | "primary_assign" | "rejoin_choose" | "bucket_create" | "bucket_update" | "bucket_delete" | "policy_update" | "source_create" | "source_update" | "source_attach" | "source_detach" | "source_diagnostics" | "source_reconcile" | "binding_update" | "principal_create" | "principal_update" | "principal_delete" | "key_create" | "key_update" | "key_revoke" | "key_reveal" | "credential_import" | "credential_update" | "credential_delete" | "credential_reveal" | "user_create" | "user_update" | "password_reset" | "settings_update" | "snapshot_export" | "compaction" | "replacement" | "s3_preview" | "s3_apply" | "s3_resolve" | "multipart_handoff" | "recovery_event" | "operation_result" | "management_action";
            actorUserId?: components["schemas"]["Uuid"];
            id: components["schemas"]["Uuid"];
            occurredAt: components["schemas"]["UtcTimestamp"];
            operationId?: components["schemas"]["Uuid"];
            /** @enum {string} */
            outcome: "accepted" | "succeeded" | "failed" | "denied";
            reason?: components["schemas"]["SafeReason"];
            requestId?: components["schemas"]["Uuid"];
            resource?: components["schemas"]["EventResourceRef"];
        };
        /** @description Только собственная сессия; ни token/CSRF, ни список users/sessions */
        AuthChangedData: {
            /** @enum {string} */
            action: "reauthenticate" | "refresh_session";
            /** @enum {string} */
            reason: "session_revoked" | "role_changed" | "password_changed" | "expired";
        };
        AuthChangedEvent: {
            data: components["schemas"]["AuthChangedData"];
            eventId: components["schemas"]["OpaqueCursor"];
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            kind: "auth_changed";
            /** @constant */
            resourceType: "session";
            /** @constant */
            schemaVersion: 1;
        };
        BindingCreate: {
            /** @default true */
            observeExternal: boolean;
            /** @description Первый binding требует явного0; дополнительный без поля получает auto */
            readPriority?: number | null;
            scanInterval?: string;
            sourceId: components["schemas"]["Uuid"];
        };
        BindingPage: {
            bucketRevision: components["schemas"]["Revision"];
            collectionRevision: components["schemas"]["Revision"];
            items: components["schemas"]["SourceBinding"][];
            nextCursor: components["schemas"]["NextCursor"];
        };
        BindingPatch: {
            observeExternal?: boolean;
            readPriority?: number | null;
            scanInterval?: string;
        };
        Bucket: {
            capabilities: components["schemas"]["BucketCapabilities"];
            displayName: components["schemas"]["DisplayName"];
            id: components["schemas"]["Uuid"];
            name: components["schemas"]["BucketName"];
            policyRevision: components["schemas"]["Revision"];
            reason?: components["schemas"]["SafeReason"];
            revision: components["schemas"]["Revision"];
            state: components["schemas"]["BucketState"];
        };
        /** @description Пересечение frontend и всех включённых bindings, включая временно недоступные; только confirmed supported */
        BucketCapabilities: {
            available: components["schemas"]["CapabilityName"][];
            decisions: components["schemas"]["CapabilityDecision"][];
            /** @constant */
            outageExpansion: false;
            revision: components["schemas"]["Revision"];
            used: components["schemas"]["CapabilityName"][];
        };
        BucketCreate: {
            displayName: components["schemas"]["DisplayName"];
            name: components["schemas"]["BucketName"];
            policy: components["schemas"]["BucketCreatePolicy"];
        };
        /** @description При создании используется настроенный интервал аудита. Native-настройки и интервал меняются через PATCH политики бакета. */
        BucketCreatePolicy: {
            conflictMode: components["schemas"]["ConflictMode"];
            /**
             * @description Импорт истории до подключения; при false текущие и будущие собственные версии сохраняются
             * @default false
             */
            importExistingVersions: boolean;
            partitionBackground?: components["schemas"]["PartitionBackground"];
            versioningMode?: components["schemas"]["VersioningMode"];
        };
        BucketGrant: components["schemas"]["SimpleBucketGrant"] | components["schemas"]["AdvancedBucketGrant"];
        /** @description S3-совместимое логическое имя; полные ограничения DNS/IP проверяет сервер, имя после создания неизменно */
        BucketName: string;
        BucketPage: {
            collectionRevision: components["schemas"]["Revision"];
            items: components["schemas"]["Bucket"][];
            nextCursor: components["schemas"]["NextCursor"];
        };
        BucketPatch: {
            displayName: components["schemas"]["DisplayName"];
        };
        BucketPolicy: {
            appliedSources: components["schemas"]["AppliedSourcePolicy"][];
            applyState: components["schemas"]["ApplyState"];
            bucketId: components["schemas"]["Uuid"];
            desired: components["schemas"]["BucketPolicyConfiguration"];
            operationId?: components["schemas"]["Uuid"];
            reason?: components["schemas"]["SafeReason"];
            revision: components["schemas"]["Revision"];
        };
        BucketPolicyConfiguration: {
            conflictMode: components["schemas"]["ConflictMode"];
            /**
             * @description Импорт истории до подключения; при false не отбрасывает текущие/будущие собственные версии
             * @default false
             */
            importExistingVersions: boolean;
            /**
             * @description Интервал редкого аудита после завершения предыдущего; от 1 секунды до 365 дней. Runtime default применяется только к новым записям.
             * @default 24h
             */
            nativeAuditInterval: string;
            nativeSettings?: components["schemas"]["NativeSettings"];
            partitionBackground?: components["schemas"]["PartitionBackground"];
            versioningMode?: components["schemas"]["VersioningMode"];
        };
        BucketPolicyPatch: {
            conflictMode?: components["schemas"]["ConflictMode"];
            importExistingVersions?: boolean;
            /** @description Рабочая настройка PG; от 1 секунды до 365 дней, не интервал постоянного опроса S3. */
            nativeAuditInterval?: string;
            nativeSettings?: components["schemas"]["NativeSettings"];
            partitionBackground?: components["schemas"]["PartitionBackground"];
            versioningMode?: components["schemas"]["VersioningMode"];
        };
        /** @enum {string} */
        BucketState: "initializing" | "ready" | "degraded" | "blocked";
        CapabilityDecision: {
            capability: components["schemas"]["CapabilityName"];
            reason: components["schemas"]["SafeReason"];
            sourceIds: components["schemas"]["Uuid"][];
            state: components["schemas"]["CapabilityState"];
        };
        /** @description Отдельная операция/семантика в контексте endpoint/bucket/credential generation; GET не свидетельствует о PUT */
        CapabilityEvidence: {
            capability: components["schemas"]["CapabilityName"];
            /** @enum {string} */
            enabledState: "enabled" | "disabled" | "unknown" | "not_applicable";
            /** @enum {string} */
            evidenceLevel: "documented" | "detected" | "permission_checked" | "configuration_read" | "functional_positive" | "functional_negative" | "functional_positive_negative" | "untested";
            observedAt: components["schemas"]["UtcTimestamp"] | null;
            operation: components["schemas"]["CapabilityOperation"];
            reason: components["schemas"]["SafeReason"];
            state: components["schemas"]["CapabilityState"];
        };
        /**
         * @description Идентификатор конкретной функции, а не имя поставщика; management_* применимы только к ErrorDetail
         * @enum {string}
         */
        CapabilityName: "list_bucket" | "get_object" | "head_object" | "put_object" | "delete_object" | "copy_object" | "multipart_write" | "list_multipart" | "versioning" | "list_versions" | "get_version" | "delete_version" | "conditional_read" | "conditional_write" | "checksum" | "user_metadata" | "tags" | "object_lock" | "retention" | "legal_hold" | "lifecycle" | "lifecycle_expiration" | "lifecycle_noncurrent_expiration" | "lifecycle_abort_multipart" | "lifecycle_transition" | "cors" | "management_auth" | "management_revision" | "management_validation" | "management_dependency";
        /** @enum {string} */
        CapabilityOperation: "ListObjectsV2" | "GetObject" | "HeadObject" | "PutObject" | "DeleteObject" | "DeleteObjects" | "CopyObject" | "CreateMultipartUpload" | "UploadPart" | "UploadPartCopy" | "CompleteMultipartUpload" | "AbortMultipartUpload" | "ListMultipartUploads" | "ListParts" | "GetBucketVersioning" | "PutBucketVersioning" | "ListObjectVersions" | "GetObjectVersion" | "DeleteObjectVersion" | "ConditionalGetObject" | "ConditionalPutObject" | "ConditionalDeleteObject" | "GetObjectTagging" | "PutObjectTagging" | "GetObjectLockConfiguration" | "PutObjectLockConfiguration" | "GetObjectRetention" | "PutObjectRetention" | "GetObjectLegalHold" | "PutObjectLegalHold" | "GetBucketLifecycleConfiguration" | "PutBucketLifecycleConfiguration" | "DeleteBucketLifecycle" | "GetBucketCors" | "PutBucketCors" | "DeleteBucketCors" | "ActivateBinding" | "ApplyPolicy" | "RejoinSite" | "ValidateManagement";
        /** @enum {string} */
        CapabilityState: "supported" | "unsupported" | "forbidden" | "unknown";
        CapabilitySummary: {
            /** @enum {string} */
            cleanupState: "not_needed" | "pending" | "running" | "complete" | "blocked";
            forbiddenCount: components["schemas"]["DecimalUint64"];
            revision: components["schemas"]["Revision"];
            sourceId: components["schemas"]["Uuid"];
            supportedCount: components["schemas"]["DecimalUint64"];
            unknownCount: components["schemas"]["DecimalUint64"];
            unsupportedCount: components["schemas"]["DecimalUint64"];
        };
        CapabilitySummaryPage: {
            collectionRevision: components["schemas"]["Revision"];
            items: components["schemas"]["CapabilitySummary"][];
            nextCursor: components["schemas"]["NextCursor"];
        };
        ChangeOwnPassword: {
            newPassword: components["schemas"]["NewPassword"];
            /** Format: password */
            oldPassword: string;
        };
        /**
         * @default own_only
         * @enum {string}
         */
        ClientAuthMode: "own_only" | "provider_only" | "both";
        /** @description Предупреждение не блокирует локальную работу. В P11 определяется известный remote HLC более чем на5s впереди UTC; это не измерение NTP-смещения или отрицательного дрейфа. Точное observedSkewMilliseconds не придумывается. */
        ClockStatus: {
            observedSkewMilliseconds?: components["schemas"]["DecimalUint64"];
            reason?: components["schemas"]["SafeReason"];
            warning: boolean;
        };
        /**
         * @description Обязательный явный выбор при создании; default отсутствует
         * @enum {string}
         */
        ConflictMode: "primary_site" | "time_order";
        /**
         * @description Bounded metadata counts, без сканирования каталога объектов. selected —
         *     известные не superseded решения, settled — их подтверждённая часть,
         *     materializing — незавершённые physical jobs. Значения ограничены1000;
         *     countsLowerBound означает, что хотя бы одно число является нижней границей.
         *     applied peer prefix не означает physical convergence.
         */
        ConvergenceStatus: {
            blockedControl: {
                actionId: components["schemas"]["Uuid"];
                code: string | null;
                reason: components["schemas"]["SafeReason"];
                siteId: components["schemas"]["Uuid"];
            }[];
            /** @constant */
            countLimit: "1000";
            countsLowerBound: boolean;
            materializing: components["schemas"]["DecimalUint64"];
            policyBarriers: {
                bucketId: components["schemas"]["Uuid"];
                code: string | null;
                id: components["schemas"]["Uuid"];
                /** @enum {string} */
                state: "preparing" | "applying";
            }[];
            selected: components["schemas"]["DecimalUint64"];
            settled: components["schemas"]["DecimalUint64"];
        };
        CorsRule: {
            allowedHeaders?: string[];
            allowedMethods: ("GET" | "PUT" | "POST" | "DELETE" | "HEAD")[];
            allowedOrigins: string[];
            exposeHeaders?: string[];
            id?: string;
            maxAgeSeconds?: number;
        };
        /** @description Только full_access metadata; без key pair/ciphertext/мастер-ключа */
        Credential: {
            appliedGeneration?: components["schemas"]["DecimalUint64"];
            applyState: components["schemas"]["ApplyState"];
            /** @description Явный S3 client alias с bucket grants принципала; null означает только backend use */
            clientPrincipalId: components["schemas"]["Uuid"] | null;
            createdAt: components["schemas"]["UtcTimestamp"];
            generation: components["schemas"]["DecimalUint64"];
            id: components["schemas"]["Uuid"];
            name: components["schemas"]["DisplayName"];
            reason?: components["schemas"]["SafeReason"];
            revision: components["schemas"]["Revision"];
            /** @description Зависимые источники видны только full_access через credentials endpoint */
            sourceIds: components["schemas"]["Uuid"][];
        };
        CredentialCreate: {
            /** @default null */
            clientPrincipalId: components["schemas"]["Uuid"] | null;
            keyPair: components["schemas"]["ImportedKeyPair"];
            name: components["schemas"]["DisplayName"];
        };
        CredentialPage: {
            collectionRevision: components["schemas"]["Revision"];
            items: components["schemas"]["Credential"][];
            nextCursor: components["schemas"]["NextCursor"];
        };
        CredentialPatch: {
            clientPrincipalId?: components["schemas"]["Uuid"] | null;
            keyPair?: components["schemas"]["ImportedKeyPair"];
            name?: components["schemas"]["DisplayName"];
        };
        /** @description Explicit reveal согласованного material и generation под backend credential lock; pending/applied различаются metadata */
        CredentialSecret: {
            readonly accessKeyId: string;
            credentialId: components["schemas"]["Uuid"];
            generation: components["schemas"]["DecimalUint64"];
            readonly secretAccessKey: string;
        };
        /** @description Десятичное uint64 от 0 до 18446744073709551615; диапазон дополнительно проверяет сервер */
        DecimalUint64: string;
        /** @description Только временные данные конкретных диагностических запусков; никогда не пользовательский префикс целиком */
        DiagnosticCleanup: {
            reason?: components["schemas"]["SafeReason"];
            remainingDeleteMarkers: components["schemas"]["DecimalUint64"];
            remainingMultipartUploads: components["schemas"]["DecimalUint64"];
            remainingObjects: components["schemas"]["DecimalUint64"];
            remainingVersions: components["schemas"]["DecimalUint64"];
            /** @enum {string} */
            state: "not_needed" | "pending" | "running" | "complete" | "blocked";
        };
        DisplayName: string;
        /**
         * Format: uri
         * @description Только HTTPS endpoint без userinfo/query/fragment/подписанных URL; SSRF/доступность проверяются отдельно
         */
        EndpointUrl: string;
        Error: {
            code: components["schemas"]["ErrorCode"];
            details: components["schemas"]["ErrorDetail"][];
            message: components["schemas"]["SafeReason"];
            requestId: components["schemas"]["Uuid"];
        };
        /** @enum {string} */
        ErrorCode: "InvalidRequest" | "RequestTooLarge" | "ValidationFailed" | "Unauthorized" | "Forbidden" | "OriginRejected" | "CsrfRejected" | "NotFound" | "RevisionRequired" | "StaleRevision" | "IdempotencyKeyRequired" | "IdempotencyConflict" | "SourceCapabilityConflict" | "ResourceBusy" | "KeyIdConflict" | "KeyInactive" | "RejoinUnavailable" | "PageCursorExpired" | "InvalidCursor" | "LastAdministratorRequired" | "MasterKeyUnavailable" | "RateLimited" | "Unavailable" | "InternalError";
        ErrorDetail: {
            action?: components["schemas"]["CapabilityOperation"];
            capability: components["schemas"]["CapabilityName"];
            reason: components["schemas"]["SafeReason"];
            sourceId?: components["schemas"]["Uuid"];
        };
        /** @description Typed JSON data SSE frame; envelope/data resource refs и revisions обязаны совпадать */
        EventEnvelope: components["schemas"]["StatusEvent"] | components["schemas"]["InvalidationEvent"] | components["schemas"]["ProgressEvent"] | components["schemas"]["AuthChangedEvent"] | components["schemas"]["ResyncRequiredEvent"];
        /** @description Для full-only principal/key/credential/user/audit ссылка передаётся только full_access, включая replay */
        EventResourceRef: {
            resourceId?: components["schemas"]["Uuid"];
            resourceType: components["schemas"]["EventResourceType"];
        };
        /** @enum {string} */
        EventResourceType: "status" | "settings" | "bucket" | "source" | "site" | "operation" | "capability" | "principal" | "key" | "credential" | "user" | "audit" | "session";
        ExpirationDate: {
            date: components["schemas"]["UtcTimestamp"];
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            kind: "date";
        };
        ExpirationDays: {
            days: number;
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            kind: "days";
        };
        ExpirationDeleteMarker: {
            /** @constant */
            enabled: true;
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            kind: "expired_delete_marker";
        };
        /** @description Transport/access health отделён от capability state; timeout/403 не доказывают unsupported */
        Health: {
            checkedAt: components["schemas"]["UtcTimestamp"] | null;
            lastSuccessAt?: components["schemas"]["UtcTimestamp"];
            reason?: components["schemas"]["SafeReason"];
            /** @enum {string} */
            state: "healthy" | "degraded" | "unreachable" | "forbidden" | "unknown";
        };
        ImportedKeyPair: {
            accessKeyId: string;
            /** Format: password */
            secretAccessKey: string;
        };
        /** @description Инвалидация ссылки/коллекции; не старый полный DTO для записи поверх snapshot */
        InvalidationData: {
            collectionRevision?: components["schemas"]["Revision"];
            /** @enum {string} */
            reason: "created" | "updated" | "deleted" | "rights_changed" | "batch";
            resource: components["schemas"]["EventResourceRef"];
        };
        InvalidationEvent: {
            data: components["schemas"]["InvalidationData"];
            eventId: components["schemas"]["OpaqueCursor"];
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            kind: "invalidation";
            resourceId?: components["schemas"]["Uuid"];
            resourceType: components["schemas"]["EventResourceType"];
            revision?: components["schemas"]["Revision"];
            /** @constant */
            schemaVersion: 1;
        };
        Key: {
            /** @description Публичный идентификатор собственного ключа; это не Secret Key */
            accessKeyId: string;
            createdAt: components["schemas"]["UtcTimestamp"];
            /** @description null — срок не задан; при now >= expiresAt ключ не авторизуется даже с state=active */
            expiresAt: components["schemas"]["UtcTimestamp"] | null;
            /** @description Эффективные права — пересечение key grants и principal grants; список не расширяет права принципала */
            grants: components["schemas"]["BucketGrant"][];
            id: components["schemas"]["Uuid"];
            name: components["schemas"]["DisplayName"];
            principalId: components["schemas"]["Uuid"];
            revision: components["schemas"]["Revision"];
            revokedAt?: components["schemas"]["UtcTimestamp"];
            /** @enum {string} */
            state: "active" | "revoked";
        };
        KeyCreate: {
            grants: components["schemas"]["BucketGrant"][];
            name: components["schemas"]["DisplayName"];
            principalId: components["schemas"]["Uuid"];
        };
        KeyCreated: {
            key: components["schemas"]["Key"];
            sensitive: components["schemas"]["KeySecret"];
        };
        KeyPage: {
            collectionRevision: components["schemas"]["Revision"];
            items: components["schemas"]["Key"][];
            nextCursor: components["schemas"]["NextCursor"];
        };
        /**
         * @description Только metadata/права/срок; ни key material, ни AccessKeyId/principalId
         *     не изменяются. Пропущенные поля сохраняются, grants заменяет весь список.
         *     Для смены simple/advanced одного bucket передаётся обновлённый список
         *     с сохранением остальных grants под If-Match текущего Key.
         */
        KeyPatch: {
            /** @description Явный UTC срок либо null без срока; не снимает revoke и не меняет key material */
            expiresAt?: components["schemas"]["UtcTimestamp"] | null;
            /** @description Пустой список запрещает весь bucket-доступ; действуют пересечение с Principal и capabilities */
            grants?: components["schemas"]["BucketGrant"][];
            name?: components["schemas"]["DisplayName"];
        };
        /** @description Только create/reveal; никогда не вкладывается в metadata, snapshot, audit или SSE */
        KeySecret: {
            readonly accessKeyId: string;
            keyId: components["schemas"]["Uuid"];
            readonly secretAccessKey: string;
        };
        LifecycleExpiration: components["schemas"]["ExpirationDays"] | components["schemas"]["ExpirationDate"] | components["schemas"]["ExpirationDeleteMarker"];
        LifecycleFilter: {
            /** @description Точный пользовательский префикс, не служебное пространство */
            prefix?: string;
            tags?: components["schemas"]["ObjectTag"][];
        };
        LifecycleRule: {
            abortIncompleteMultipartUpload?: components["schemas"]["AbortIncompleteMultipart"];
            enabled: boolean;
            expiration?: components["schemas"]["LifecycleExpiration"];
            filter: components["schemas"]["LifecycleFilter"];
            id: string;
            noncurrentVersionExpiration?: components["schemas"]["NoncurrentVersionExpiration"];
            transitions?: components["schemas"]["LifecycleTransition"][];
        } | unknown | unknown | unknown | unknown;
        LifecycleTransition: {
            days: number;
            /** @description Только одинаковая подтверждённая native-семантика класса на всех источниках */
            storageClass: string;
        };
        LoginRequest: {
            login: string;
            /** Format: password */
            password: string;
        };
        MultipartHandoffRequest: {
            reason: components["schemas"]["SafeReason"];
            targetSiteId: components["schemas"]["Uuid"];
        };
        MultipartOwnership: {
            bucketId: components["schemas"]["Uuid"];
            dispatchClosed: boolean;
            handoff?: null | {
                id: components["schemas"]["Uuid"];
                reason: string | null;
                /** @enum {string} */
                state: "draining" | "granted" | "accepted";
                targetSiteId: components["schemas"]["Uuid"];
            };
            id: components["schemas"]["Uuid"];
            ownerEpoch: components["schemas"]["DecimalUint64"];
            ownerSiteId: components["schemas"]["Uuid"];
            revision: components["schemas"]["Revision"];
            /** @enum {string} */
            state: "creating" | "open" | "paused" | "completing" | "completed" | "aborting" | "aborted";
        };
        NativeCors: {
            rules: components["schemas"]["CorsRule"][];
        };
        NativeLifecycle: {
            rules: components["schemas"]["LifecycleRule"][];
        };
        NativeObjectLock: {
            /** @description Native bucket default retention, не собственный таймер удаления */
            defaultRetention: components["schemas"]["RetentionRule"] | null;
            /** @description Уже включённый Object Lock не выключается; недопустимый переход отклоняется */
            enabled: boolean;
        };
        /**
         * @description Только общее подтверждённое standard S3 API. Пропущенное поле PATCH
         *     сохраняется; null означает не управлять этой настройкой, не очистить её.
         *     Пустые rules явно очищают lifecycle/CORS, если это допустимо. Vendor API,
         *     скрытого TTL и emulation нет. Lifecycle заранее не считается доступным,
         *     в том числе для Selectel. Каждое действие требует собственного evidence.
         */
        NativeSettings: {
            cors?: components["schemas"]["NativeCors"] | null;
            lifecycle?: components["schemas"]["NativeLifecycle"] | null;
            objectLock?: components["schemas"]["NativeObjectLock"] | null;
        };
        /**
         * Format: password
         * @description Инженерный minimum; пароль не trim/normalize и не возвращается
         */
        NewPassword: string;
        /** @description null означает конец страницы; неполная коллекция всегда содержит продолжение */
        NextCursor: components["schemas"]["OpaqueCursor"] | null;
        NoncurrentVersionExpiration: {
            newerNoncurrentVersions?: number;
            noncurrentDays: number;
        };
        ObjectTag: {
            key: string;
            value: string;
        };
        ObserverStatus: {
            baselineReady: boolean;
            changesConfirmed: components["schemas"]["DecimalUint64"];
            /** @description Есть долговечная точка продолжения; native cursor не раскрывается */
            checkpoint: boolean;
            error?: string | null;
            /** Format: date-time */
            lastSuccessfulScan?: string | null;
            modeEpoch: components["schemas"]["DecimalUint64"];
            /** Format: date-time */
            nextRunAt?: string | null;
            objectsListed: components["schemas"]["DecimalUint64"];
            /** @enum {string} */
            phase: "idle" | "baseline" | "scan" | "failed";
        };
        /** @description Непрозрачный проверяемый cursor; не credential и не последовательность для арифметики */
        OpaqueCursor: string;
        Operation: {
            appliedRevision?: components["schemas"]["Revision"];
            createdAt: components["schemas"]["UtcTimestamp"];
            desiredRevision?: components["schemas"]["Revision"];
            details?: components["schemas"]["ErrorDetail"][];
            id: components["schemas"]["Uuid"];
            /** @enum {string} */
            kind: "source_create" | "source_update" | "source_diagnostics" | "source_attach" | "source_detach" | "source_reconcile" | "binding_update" | "bucket_policy_apply" | "site_primary" | "site_rejoin" | "credential_update" | "multipart_handoff" | "snapshot_export" | "journal_export" | "rejoin_journal" | "rejoin_snapshot" | "bootstrap" | "replacement" | "s3_preview" | "s3_apply" | "compaction";
            progress: components["schemas"]["OperationProgress"];
            reason?: components["schemas"]["SafeReason"];
            retryNotBefore?: components["schemas"]["UtcTimestamp"];
            revision: components["schemas"]["Revision"];
            state: components["schemas"]["OperationState"];
            /** @description Только безопасные ресурсы; ни credential/key/user refs, ни их request body */
            targets: components["schemas"]["SafeResourceRef"][];
            updatedAt: components["schemas"]["UtcTimestamp"];
        };
        OperationPage: {
            collectionRevision: components["schemas"]["Revision"];
            items: components["schemas"]["Operation"][];
            nextCursor: components["schemas"]["NextCursor"];
        };
        /** @description Агрегаты ограниченного обновления; отсутствие total означает неизвестный объём, а не ноль */
        OperationProgress: {
            /** @enum {string} */
            cleanupState: "not_needed" | "pending" | "running" | "complete" | "blocked";
            completedBytes: components["schemas"]["DecimalUint64"];
            completedCount: components["schemas"]["DecimalUint64"];
            /** @enum {string} */
            phase: "accepted" | "probing" | "admission" | "applying" | "reconciling" | "catchup" | "cleanup" | "completed" | "waiting" | "queued" | "prepare" | "offer" | "export" | "transfer" | "verify" | "overlay" | "switch" | "reconcile" | "checkpoint" | "complete" | "blocked" | "failed";
            totalBytes?: components["schemas"]["DecimalUint64"];
            totalCount?: components["schemas"]["DecimalUint64"];
        };
        /** @enum {string} */
        OperationState: "pending" | "running" | "succeeded" | "partial" | "blocked" | "failed";
        OverviewAttention: {
            hasMore: boolean;
            items: components["schemas"]["OverviewAttentionItem"][];
            observedAt: components["schemas"]["UtcTimestamp"];
            siteId: components["schemas"]["Uuid"];
        };
        OverviewAttentionItem: {
            /** @enum {string} */
            code: "SlowDown" | "SourceUnavailable" | "SourceCleanupRequired" | "ManualRejoinRequired" | "SiteDisconnected" | "OperationBlocked" | "OperationFailed" | "OperationPartial" | "OperationRetryPending";
            /** @description Имя ресурса или публичный тип операции */
            label: string;
            observedAt?: components["schemas"]["UtcTimestamp"];
            resourceId: components["schemas"]["Uuid"];
            /** @enum {string} */
            resourceType: "source" | "site" | "operation";
            retryNotBefore?: components["schemas"]["UtcTimestamp"];
            /** @enum {string} */
            severity: "action_required" | "degraded";
        };
        /**
         * @description Фон для этого виртуального бакета. defer ждёт согласования журналов;
         *     local_primary разрешает его локально известной primary. Hard guards,
         *     неизвестные исходы и обычная репликация входящих операций сохраняются.
         *     Runtime default действует на новые бакеты, restart не меняет PG-настройку.
         * @default defer
         * @enum {string}
         */
        PartitionBackground: "defer" | "local_primary";
        PeerFrontier: {
            appliedThrough: components["schemas"]["DecimalUint64"];
            epoch: components["schemas"]["Uuid"] | null;
            mode: components["schemas"]["SiteMode"];
            pendingCode?: string | null;
            pendingReason: components["schemas"]["SafeReason"] | null;
            receivedThrough: components["schemas"]["DecimalUint64"];
            remoteAppliedThrough: components["schemas"]["DecimalUint64"];
            remoteReceivedThrough: components["schemas"]["DecimalUint64"];
            siteId: components["schemas"]["Uuid"];
        };
        Principal: {
            createdAt: components["schemas"]["UtcTimestamp"];
            enabled: boolean;
            grants: components["schemas"]["BucketGrant"][];
            id: components["schemas"]["Uuid"];
            name: components["schemas"]["DisplayName"];
            revision: components["schemas"]["Revision"];
        };
        PrincipalCreate: {
            /** @default true */
            enabled: boolean;
            grants: components["schemas"]["BucketGrant"][];
            name: components["schemas"]["DisplayName"];
        };
        PrincipalPage: {
            collectionRevision: components["schemas"]["Revision"];
            items: components["schemas"]["Principal"][];
            nextCursor: components["schemas"]["NextCursor"];
        };
        PrincipalPatch: {
            enabled?: boolean;
            /** @description Полная замена списка; пустой список отрицает весь bucket-доступ */
            grants?: components["schemas"]["BucketGrant"][];
            name?: components["schemas"]["DisplayName"];
        };
        ProgressEvent: {
            data: components["schemas"]["ProgressEventData"];
            eventId: components["schemas"]["OpaqueCursor"];
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            kind: "progress";
            resourceId: components["schemas"]["Uuid"];
            /** @constant */
            resourceType: "operation";
            revision: components["schemas"]["Revision"];
            /** @constant */
            schemaVersion: 1;
        };
        ProgressEventData: {
            operationId: components["schemas"]["Uuid"];
            progress: components["schemas"]["OperationProgress"];
            revision: components["schemas"]["Revision"];
            state: components["schemas"]["OperationState"];
        };
        /** @enum {string} */
        Readiness: "ready" | "degraded" | "blocked";
        /** @description Серверная проекция read_only, включая backlog/replay; full-only resource refs недопустимы */
        ReadOnlyEventEnvelope: components["schemas"]["StatusEvent"] | components["schemas"]["ReadOnlyInvalidationEvent"] | components["schemas"]["ProgressEvent"] | components["schemas"]["AuthChangedEvent"] | components["schemas"]["ResyncRequiredEvent"];
        ReadOnlyInvalidationData: {
            collectionRevision?: components["schemas"]["Revision"];
            /** @enum {string} */
            reason: "created" | "updated" | "deleted" | "rights_changed" | "batch";
            resource: components["schemas"]["ReadOnlyResourceRef"];
        };
        ReadOnlyInvalidationEvent: {
            data: components["schemas"]["ReadOnlyInvalidationData"];
            eventId: components["schemas"]["OpaqueCursor"];
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            kind: "invalidation";
            resourceId?: components["schemas"]["Uuid"];
            /** @enum {string} */
            resourceType: "status" | "settings" | "bucket" | "source" | "site" | "operation" | "capability" | "session";
            revision?: components["schemas"]["Revision"];
            /** @constant */
            schemaVersion: 1;
        };
        ReadOnlyResourceRef: {
            resourceId?: components["schemas"]["Uuid"];
            /** @enum {string} */
            resourceType: "status" | "settings" | "bucket" | "source" | "site" | "operation" | "capability" | "session";
        };
        ReasonRequest: {
            reason: components["schemas"]["SafeReason"];
        };
        RecoveryCompaction: {
            compactIdentities: components["schemas"]["DecimalUint64"];
            /** @description true означает ограниченные1000 счётчики */
            countsLowerBound: boolean;
            pins: components["schemas"]["DecimalUint64"];
            retainedSnapshotBytes: components["schemas"]["DecimalUint64"];
            /** @description Runtime safe replay retention, минимум14d; не TTL истории объектов */
            retention: string;
            revision: components["schemas"]["Revision"];
        };
        RecoveryCompactionRequest: {
            reason: components["schemas"]["SafeReason"];
        };
        RecoverySnapshot: {
            barrierSequence: components["schemas"]["DecimalUint64"];
            /** @description Только безопасный код состояния; provider message не передаётся */
            code: string | null;
            createdAt: components["schemas"]["UtcTimestamp"];
            /** @enum {string} */
            direction: "export" | "import";
            id: components["schemas"]["Uuid"];
            journalEpoch: components["schemas"]["Uuid"];
            recipientSiteId: components["schemas"]["Uuid"] | null;
            retainedBytes: components["schemas"]["DecimalUint64"];
            revision: components["schemas"]["Revision"];
            sourceGeneration: components["schemas"]["DecimalUint64"] | null;
            sourceSiteId: components["schemas"]["Uuid"];
            /** @enum {string} */
            state: "building" | "complete" | "retired" | "failed";
        };
        RecoverySnapshotCreate: {
            reason: components["schemas"]["SafeReason"];
            recipientSiteId: components["schemas"]["Uuid"];
        };
        RecoverySnapshotPage: {
            collectionRevision: components["schemas"]["Revision"];
            items: components["schemas"]["RecoverySnapshot"][];
            nextCursor: components["schemas"]["NextCursor"];
        };
        /** @enum {string} */
        RejoinChoice: "journal" | "snapshot";
        RejoinOption: {
            available: boolean;
            choice: components["schemas"]["RejoinChoice"];
            /** @constant */
            preservesLocalPending: true;
            reason: components["schemas"]["SafeReason"];
        };
        RejoinOptions: {
            localPendingCount: components["schemas"]["DecimalUint64"];
            /** @description Счётчик ограничен1000; true означает нижнюю границу */
            localPendingCountLowerBound?: boolean;
            /** @description Read-only значение chart replication.rejoin.manualReviewAfter, default 14d; не TTL */
            manualReviewAfter: string;
            mode: components["schemas"]["SiteMode"];
            /** @description Ровно journal и snapshot, включая недоступный вариант с причиной */
            options: components["schemas"]["RejoinOption"][];
            siteId: components["schemas"]["Uuid"];
            siteRevision: components["schemas"]["Revision"];
        };
        RejoinRequest: {
            choice: components["schemas"]["RejoinChoice"];
            reason: components["schemas"]["SafeReason"];
            siteRevision: components["schemas"]["Revision"];
        };
        /** @description В P11 pendingOperations/pendingBytes описывают ожидающие применения metadata-события peer-журнала; это не число/объём S3-объектов и не гарантия глобальной актуальности. */
        ReplicationStatus: {
            convergence?: components["schemas"]["ConvergenceStatus"];
            /** @description Ограниченный срез очереди. При true счётчики показывают нижнюю границу */
            countsLowerBound?: boolean;
            manualReviewRequired: boolean;
            mode: components["schemas"]["SiteMode"];
            peers?: components["schemas"]["PeerFrontier"][];
            pendingBytes: components["schemas"]["DecimalUint64"];
            pendingConflicts?: components["schemas"]["DecimalUint64"];
            pendingOperations: components["schemas"]["DecimalUint64"];
            publishedThrough?: components["schemas"]["DecimalUint64"];
            reason?: components["schemas"]["SafeReason"];
        };
        ResetPassword: {
            newPassword: components["schemas"]["NewPassword"];
        };
        ResyncRequiredData: {
            /** @constant */
            action: "fetch_snapshot";
            /** @enum {string} */
            reason: "expired_cursor" | "epoch_changed" | "authorization_changed" | "slow_consumer" | "gap" | "wrong_site";
        };
        ResyncRequiredEvent: {
            data: components["schemas"]["ResyncRequiredData"];
            eventId: components["schemas"]["OpaqueCursor"];
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            kind: "resync_required";
            /** @constant */
            resourceType: "status";
            /** @constant */
            schemaVersion: 1;
        };
        RetentionDays: {
            /** @enum {string} */
            mode: "GOVERNANCE" | "COMPLIANCE";
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            unit: "days";
            value: number;
        };
        RetentionRule: components["schemas"]["RetentionDays"] | components["schemas"]["RetentionYears"];
        RetentionYears: {
            /** @enum {string} */
            mode: "GOVERNANCE" | "COMPLIANCE";
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            unit: "years";
            value: number;
        };
        /** @description Непрозрачная public revision без кавычек ETag; не сравнивать лексикографически или как число */
        Revision: string;
        /** @enum {string} */
        Role: "full_access" | "read_only";
        /** @enum {string} */
        S3Permission: "list_bucket" | "get_object" | "head_object" | "put_object" | "delete_object" | "copy_object" | "multipart_write" | "list_multipart" | "list_versions" | "get_version" | "delete_version";
        S3ReconstructionStatus: {
            nativeWorkEnabled: boolean;
            revision: components["schemas"]["Revision"];
            /** @enum {string} */
            state: "inactive" | "inert" | "applied";
        };
        S3RecoveryApply: {
            confirmUnversionedLoss: boolean;
            previewRevision: components["schemas"]["Revision"];
            reason: components["schemas"]["SafeReason"];
        };
        S3RecoveryConflict: {
            bucketId: components["schemas"]["Uuid"];
            candidates: {
                bytes: components["schemas"]["DecimalUint64"];
                deleteMarker: boolean;
                id: components["schemas"]["Uuid"];
                nativeLastModifiedUs: string | null;
                sourceId: components["schemas"]["Uuid"];
            }[];
            keyBase64: string;
            keyDisplay: string;
            lossConfirmationRequired: boolean;
            selectedCandidateId: components["schemas"]["Uuid"] | null;
        };
        S3RecoveryConflictPage: {
            items: components["schemas"]["S3RecoveryConflict"][];
            nextCursor: string | null;
            previewId: components["schemas"]["Uuid"];
            revision: components["schemas"]["Revision"];
        };
        S3RecoveryPreview: {
            candidates: components["schemas"]["DecimalUint64"];
            code?: string | null;
            conflicts: components["schemas"]["DecimalUint64"];
            countsLowerBound: boolean;
            id: components["schemas"]["Uuid"];
            revision: components["schemas"]["Revision"];
            state: string;
            unknownMultipart: components["schemas"]["DecimalUint64"];
        };
        S3RecoveryPreviewRequest: {
            buckets: {
                bucketId: components["schemas"]["Uuid"];
                importHistory: boolean;
                /** @enum {string} */
                policy: "source_priority" | "native_last_modified" | "manual";
                sourceOrder: components["schemas"]["Uuid"][];
            }[];
            reason: components["schemas"]["SafeReason"];
        };
        S3RecoveryResolution: {
            bucketId: components["schemas"]["Uuid"];
            candidateId: components["schemas"]["Uuid"];
            keyBase64: string;
            previewRevision: components["schemas"]["Revision"];
            reason: components["schemas"]["SafeReason"];
        };
        SafeCollectionRevision: {
            /** @enum {string} */
            collection: "status" | "settings" | "buckets" | "sites" | "sources" | "operations" | "capabilities";
            revision: components["schemas"]["Revision"];
        };
        /** @description Безопасное объяснение по-русски без входных секретов, cursor или произвольного provider payload */
        SafeReason: string;
        SafeResourceRef: {
            resourceId: components["schemas"]["Uuid"];
            /** @enum {string} */
            resourceType: "bucket" | "source" | "site" | "operation" | "capability";
        };
        Session: {
            authorizationGeneration: components["schemas"]["DecimalUint64"];
            /** @description Защита мутаций этой сессии; не session token, не передаётся в SSE/logs/audit */
            csrfToken: string;
            expiresAt: components["schemas"]["UtcTimestamp"];
            issuedAt: components["schemas"]["UtcTimestamp"];
            user: components["schemas"]["SessionUser"];
        };
        SessionUser: {
            displayName: components["schemas"]["DisplayName"];
            id: components["schemas"]["Uuid"];
            login: string;
            revision: components["schemas"]["Revision"];
            role: components["schemas"]["Role"];
        };
        Settings: {
            clientAuthMode: components["schemas"]["ClientAuthMode"];
            revision: components["schemas"]["Revision"];
        };
        SettingsPatch: {
            clientAuthMode: components["schemas"]["ClientAuthMode"];
        };
        SimpleBucketGrant: {
            /** @enum {string} */
            access: "read_only" | "read_write";
            bucketId: components["schemas"]["Uuid"];
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            mode: "simple";
        };
        Site: {
            clockWarning?: boolean;
            id: components["schemas"]["Uuid"];
            lastSeenAt: components["schemas"]["UtcTimestamp"] | null;
            /** @enum {string} */
            mode: "connected" | "autonomous" | "manual_rejoin_required" | "registered";
            name: components["schemas"]["DisplayName"];
            /** @description Последнее известное назначение primary на читаемой площадке */
            primary: boolean;
            reason?: components["schemas"]["SafeReason"];
            replication?: components["schemas"]["PeerFrontier"];
            revision: components["schemas"]["Revision"];
        };
        SiteCreate: {
            name: components["schemas"]["DisplayName"];
        };
        /** @enum {string} */
        SiteMode: "connected" | "autonomous" | "manual_rejoin_required";
        SitePage: {
            collectionRevision: components["schemas"]["Revision"];
            items: components["schemas"]["Site"][];
            nextCursor: components["schemas"]["NextCursor"];
        };
        SitePatch: {
            name: components["schemas"]["DisplayName"];
        };
        SiteReplacementRequest: {
            /** @constant */
            externalFenceConfirmed: true;
            name: string;
            /** Format: uri */
            peerEndpoint: string;
            reason: components["schemas"]["SafeReason"];
            replacementSiteId: components["schemas"]["Uuid"];
        };
        /** @description Первая согласованная страница каждой коллекции; последующие страницы привязаны к её generation/cursor */
        Snapshot: {
            buckets: components["schemas"]["BucketPage"];
            capabilities: components["schemas"]["CapabilitySummaryPage"];
            eventCursor: components["schemas"]["OpaqueCursor"];
            generatedAt: components["schemas"]["UtcTimestamp"];
            operations: components["schemas"]["OperationPage"];
            /** @description Поколения семи безопасных коллекций, не каталог object revisions */
            resourceRevisions: components["schemas"]["SafeCollectionRevision"][];
            settings: components["schemas"]["Settings"];
            sites: components["schemas"]["SitePage"];
            sources: components["schemas"]["SourcePage"];
            status: components["schemas"]["Status"];
        };
        /** @description Верхние connection поля — desired; appliedConnection — проверенная конфигурация. Нет credentialId/key/profile. */
        Source: {
            addressingStyle: components["schemas"]["AddressingStyle"];
            appliedConnection: components["schemas"]["SourceConnection"] | null;
            applyState: components["schemas"]["ApplyState"];
            backpressure?: components["schemas"]["SourceBackpressure"];
            bucketName: string;
            capabilityRevision?: components["schemas"]["Revision"];
            endpoint: components["schemas"]["EndpointUrl"];
            health: components["schemas"]["Health"];
            id: components["schemas"]["Uuid"];
            name: components["schemas"]["DisplayName"];
            reason?: components["schemas"]["SafeReason"];
            region: string;
            revision: components["schemas"]["Revision"];
            /** @enum {string} */
            state: "candidate" | "ready" | "blocked" | "disabled";
            /** @constant */
            verifyTls: true;
        };
        /** @description Общее ограничение отправки в источник; normal не доказывает transport health. RetryNotBefore — нижняя граница попытки, не срок завершения. Без provider messages/credentials. */
        SourceBackpressure: {
            /** @enum {string|null} */
            lastErrorCode: "SlowDown" | "InternalError" | "ServiceUnavailable" | "RequestTimeout" | "MalformedCompleteResponse" | "NativeCompleteError" | null;
            lastHttpStatus: number | null;
            maxParallelHeadersPerInstance: number | null;
            /** @enum {string} */
            mode: "normal" | "limited" | "recovering";
            /** @enum {string|null} */
            reason: "temporarily_limited" | "temporarily_unavailable" | null;
            recoverySuccesses: number;
            retryNotBefore: components["schemas"]["UtcTimestamp"] | null;
            /** @constant */
            scope: "site";
        };
        SourceBinding: {
            appliedRevision?: components["schemas"]["Revision"];
            bucketId: components["schemas"]["Uuid"];
            compatibility?: {
                blocked: boolean;
                missing: {
                    feature: string;
                    operation: string;
                    requiredEvidence: string[];
                }[];
            };
            desiredRevision: components["schemas"]["Revision"];
            /** @default true */
            observeExternal: boolean;
            observer?: components["schemas"]["ObserverStatus"];
            /** @description 0 — явно выбранный primary S3; положительные — fallback по рангу; null — auto после ранжированных. Только актуальные копии, строго последовательно без hedging */
            readPriority: number | null;
            reason?: components["schemas"]["SafeReason"];
            revision: components["schemas"]["Revision"];
            /**
             * @description Интервал после завершения предыдущего полного обхода; до365d
             * @default 86400s
             */
            scanInterval: string;
            sourceId: components["schemas"]["Uuid"];
            /** @enum {string} */
            state: "candidate" | "initializing" | "active" | "blocked" | "detached";
        };
        SourceCapabilities: {
            cleanup: components["schemas"]["DiagnosticCleanup"];
            /** @description Только поколение свидетельств, не credential ID/ключ */
            credentialGeneration: components["schemas"]["DecimalUint64"];
            evidence: components["schemas"]["CapabilityEvidence"][];
            revision: components["schemas"]["Revision"];
            sourceId: components["schemas"]["Uuid"];
            sourceRevision: components["schemas"]["Revision"];
        };
        SourceCapabilityConflictError: {
            /** @constant */
            code: "SourceCapabilityConflict";
            /** @description Missing list; неизвестное/forbidden критической функции также считается отсутствующим подтверждением */
            details: components["schemas"]["ErrorDetail"][];
            message: components["schemas"]["SafeReason"];
            requestId: components["schemas"]["Uuid"];
        };
        SourceConnection: {
            addressingStyle: components["schemas"]["AddressingStyle"];
            /** @description Имя уже существующего физического бакета */
            bucketName: string;
            endpoint: components["schemas"]["EndpointUrl"];
            region: string;
            /**
             * @default true
             * @constant
             */
            verifyTls: true;
        };
        SourceCreate: {
            addressingStyle: components["schemas"]["AddressingStyle"];
            bucketName: string;
            /** @description Ссылка на импортированный профиль; никогда не выдаётся в Source DTO */
            credentialId: components["schemas"]["Uuid"];
            endpoint: components["schemas"]["EndpointUrl"];
            name: components["schemas"]["DisplayName"];
            region: string;
            /**
             * @default true
             * @constant
             */
            verifyTls: true;
        };
        SourcePage: {
            collectionRevision: components["schemas"]["Revision"];
            items: components["schemas"]["Source"][];
            nextCursor: components["schemas"]["NextCursor"];
        };
        /**
         * @description Endpoint/bucketName можно изменить только у unbound clean Source.
         *     Любой binding, version mappings, незавершённая probe cleanup, MPU или
         *     repair obligations запрещают in-place смену любого из этих полей:
         *     409 ResourceBusy с объяснением create new Source/add binding/explicit
         *     detach старого после обязательств. Region/addressingStyle/credential
         *     generation меняются через revalidation desired/applied того же
         *     physical identity и не перенаправляют native VersionId в другой bucket.
         */
        SourcePatch: {
            addressingStyle?: components["schemas"]["AddressingStyle"];
            bucketName?: string;
            credentialId?: components["schemas"]["Uuid"];
            endpoint?: components["schemas"]["EndpointUrl"];
            name?: components["schemas"]["DisplayName"];
            region?: string;
            /** @constant */
            verifyTls?: true;
        };
        Status: {
            clock: components["schemas"]["ClockStatus"];
            /** @enum {string} */
            localStore: "healthy" | "degraded" | "unavailable";
            observedAt: components["schemas"]["UtcTimestamp"];
            primarySiteId: components["schemas"]["Uuid"] | null;
            readiness: components["schemas"]["Readiness"];
            reason?: components["schemas"]["SafeReason"];
            replication: components["schemas"]["ReplicationStatus"];
            revision: components["schemas"]["Revision"];
            siteId: components["schemas"]["Uuid"];
            /** @description Локальная оценка свежести UI, не обещание глобальной актуальности под partition */
            stale: boolean;
        };
        StatusEvent: {
            data: components["schemas"]["StatusEventData"];
            eventId: components["schemas"]["OpaqueCursor"];
            /**
             * @description discriminator enum property added by openapi-typescript
             * @enum {string}
             */
            kind: "status";
            /** @constant */
            resourceType: "status";
            revision?: components["schemas"]["Revision"];
            /** @constant */
            schemaVersion: 1;
        };
        /** @description Безопасный агрегат; подробности UI перечитывает по REST */
        StatusEventData: {
            observedAt: components["schemas"]["UtcTimestamp"];
            readiness: components["schemas"]["Readiness"];
            siteMode: components["schemas"]["SiteMode"];
            stale: boolean;
        };
        /** @description Stable UUID отдельного UI-пользователя; password/hash/сессий и OIDC endpoints в DTO нет */
        User: {
            createdAt: components["schemas"]["UtcTimestamp"];
            displayName: components["schemas"]["DisplayName"];
            enabled: boolean;
            id: components["schemas"]["Uuid"];
            login: string;
            revision: components["schemas"]["Revision"];
            role: components["schemas"]["Role"];
        };
        UserCreate: {
            displayName: components["schemas"]["DisplayName"];
            /** @default true */
            enabled: boolean;
            login: string;
            password: components["schemas"]["NewPassword"];
            role: components["schemas"]["Role"];
        };
        UserPage: {
            collectionRevision: components["schemas"]["Revision"];
            items: components["schemas"]["User"][];
            nextCursor: components["schemas"]["NextCursor"];
        };
        UserPatch: {
            displayName?: components["schemas"]["DisplayName"];
            enabled?: boolean;
            login?: string;
            role?: components["schemas"]["Role"];
        };
        /**
         * Format: date-time
         * @description RFC3339 UTC с суффиксом Z
         */
        UtcTimestamp: string;
        /**
         * Format: uuid
         * @description Стабильный UUID; не переиспользуется для другой сущности
         */
        Uuid: string;
        /**
         * @description Один согласованный режим у всех источников; смена не удаляет существующую историю
         * @default disabled
         * @enum {string}
         */
        VersioningMode: "disabled" | "enabled";
    };
    responses: {
        /**
         * @description Долговечная команда принята локально. 202 не означает завершённое
         *     применение на всех источниках/площадках. Поля targets безопасны;
         *     progress/state различают desired/applied, partial и blocked.
         */
        Accepted: {
            headers: {
                "Cache-Control": components["headers"]["NoStore"];
                Location: components["headers"]["Location"];
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Operation"];
            };
        };
        /** @description Смысловой конфликт, ResourceBusy, KeyIdConflict, IdempotencyConflict или недоступный вариант rejoin */
        Conflict: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /**
         * @description Безопасная ошибка JSON. Включает 400 некорректного запроса/обязательного
         *     Idempotency-Key, 401, 403, 404, 409, 412, 413, 422, 428, 429 и 503. Сервер
         *     проверяет роль до чувствительного lookup; read_only всегда получает 403
         *     на full-only endpoint независимо от существования UUID. Нет raw request,
         *     provider response, cursor, токенов, passwords или ключей в message/details.
         */
        Error: {
            headers: {
                "Cache-Control": components["headers"]["NoStore"];
                "X-Request-ID": components["headers"]["RequestId"];
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /** @description Роль/Origin/CSRF не разрешают запрос; sensitive resource lookup не выполняется */
        Forbidden: {
            headers: {
                "Cache-Control": components["headers"]["NoStore"];
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /** @description Команда завершена локально, тела ответа нет */
        NoContent: {
            headers: {
                "Cache-Control": components["headers"]["NoStore"];
                [name: string]: unknown;
            };
            content?: never;
        };
        /** @description 412 StaleRevision; ресурс изменился, требуется GET и новое осознанное действие */
        PreconditionFailed: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /** @description 428 RevisionRequired; обязательный If-Match отсутствует */
        PreconditionRequired: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /** @description Ограничение частоты, в том числе защиты login */
        RateLimited: {
            headers: {
                /** @description Число секунд до повторной попытки */
                "Retry-After"?: string;
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /**
         * @description 413 RequestTooLarge. UTF-8 JSON body превышает инженерный admin-предел
         *     management.maxRequestBodyBytes=262144 (256KiB) либо mutation создаёт
         *     encoded control event больше 262144 байт. Размер body проверяется при
         *     ограниченном чтении независимо от Content-Length/chunked; размер
         *     полностью закодированного control event — до durable acceptance.
         *     Непередаваемая конфигурация/команда не принимается. Encoded peer batch
         *     имеет отдельный предел 1048576 байт (1MiB). Это не лимит S3 upload и
         *     не пользовательский SLO. Ошибка не отражает body или provider payload.
         */
        RequestTooLarge: {
            headers: {
                "Cache-Control": components["headers"]["NoStore"];
                "X-Request-ID": components["headers"]["RequestId"];
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
        /**
         * @description 409 SourceCapabilityConflict. details — непустой missing list функций
         *     с capability/reason/sourceId/action. Включает unsupported, unknown,
         *     forbidden, несовместимую политику/историю. Binding не активируется;
         *     capabilities/политика молча не понижаются. На том же route возможны
         *     обычные 409 IdempotencyConflict/ResourceBusy; они имеют общий Error DTO.
         */
        SourceCapabilityConflict: {
            headers: {
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["SourceCapabilityConflictError"] | (components["schemas"]["Error"] & {
                    code?: unknown;
                });
            };
        };
        /** @description Сессия отсутствует/недействительна; login не раскрывает существование пользователя */
        Unauthorized: {
            headers: {
                "Cache-Control": components["headers"]["NoStore"];
                [name: string]: unknown;
            };
            content: {
                "application/json": components["schemas"]["Error"];
            };
        };
    };
    parameters: {
        /**
         * @description Токен собственной сессии из auth/session/login. Не session token.
         *     Проверяется вместе с точным Origin для всех authenticated mutations;
         *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
         */
        CsrfToken: string;
        /** @description Начальный eventCursor snapshot; Last-Event-ID при reconnect имеет приоритет. */
        EventCursor: components["schemas"]["OpaqueCursor"];
        /** @description Стабильный UUID ресурса */
        Id: components["schemas"]["Uuid"];
        /**
         * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
         *     Повтор той же команды возвращает исходный результат/Operation; другое
         *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
         *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
         *     plaintext sensitive response в idempotency record.
         *     Create-key replay возвращает только прежний Key metadata, без secret.
         *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
         *     Exactly-once между автономными sites не обещан; смена site epoch требует
         *     нового чтения состояния, не слепого автоматического replay мутации.
         */
        IdempotencyKey: components["schemas"]["Uuid"];
        /**
         * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
         *     binding — ETag bucket; для изменения/удаления binding — его revision.
         *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
         *     устаревший — 412. Семантическая проверка актуальных used capabilities
         *     обязательна независимо от precondition.
         */
        IfMatch: string;
        /** @description Последний принятый eventId; на reconnect переопределяет query cursor. */
        LastEventId: components["schemas"]["OpaqueCursor"];
        /**
         * @description Непрозрачное продолжение конкретной коллекции и её collectionRevision.
         *     Не токен авторизации. При истечении — 409 PageCursorExpired; клиент
         *     перечитывает коллекцию/snapshot. Ошибки не отражают значение cursor.
         */
        PageCursor: components["schemas"]["OpaqueCursor"];
        /** @description Инженерный размер страницы, не численный SLO */
        PageSize: number;
        /** @description Стабильный UUID физического источника в binding */
        SourceId: components["schemas"]["Uuid"];
    };
    requestBodies: never;
    headers: {
        /** @description Один сильный quoted ETag соответствующей public revision */
        ETag: string;
        /** @description __Host-hydra_session с Max-Age=0; HttpOnly; Secure; SameSite=Strict; Path=/; без Domain. */
        ExpiredSessionCookie: string;
        /** @description Относительный URI созданного ресурса или /api/v1/operations/{id} для 202 */
        Location: string;
        /** @description Ответ не сохраняется HTTP/browser/proxy кэшами */
        NoStore: "no-store";
        /** @description Безопасный UUID для сопоставления ошибки с журналом */
        RequestId: components["schemas"]["Uuid"];
        /** @description __Host-hydra_session с новым opaque token; HttpOnly; Secure; SameSite=Strict; Path=/; без Domain. */
        SessionCookie: string;
    };
    pathItems: never;
}
export type $defs = Record<string, never>;
export interface operations {
    listAudit: {
        parameters: {
            query?: {
                /**
                 * @description Непрозрачное продолжение конкретной коллекции и её collectionRevision.
                 *     Не токен авторизации. При истечении — 409 PageCursorExpired; клиент
                 *     перечитывает коллекцию/snapshot. Ошибки не отражают значение cursor.
                 */
                cursor?: components["parameters"]["PageCursor"];
                /** @description Инженерный размер страницы, не численный SLO */
                pageSize?: components["parameters"]["PageSize"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Типизированные записи без raw request/response и password hash */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["AuditPage"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    login: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["LoginRequest"];
            };
        };
        responses: {
            /** @description Собственная сессия и CSRF-токен */
            200: {
                headers: {
                    "Cache-Control": components["headers"]["NoStore"];
                    "Set-Cookie": components["headers"]["SessionCookie"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Session"];
                };
            };
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            413: components["responses"]["RequestTooLarge"];
            429: components["responses"]["RateLimited"];
            default: components["responses"]["Error"];
        };
    };
    logout: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Сессия отозвана, cookie удалена с теми же Path/Secure/HttpOnly/SameSite */
            204: {
                headers: {
                    "Cache-Control": components["headers"]["NoStore"];
                    "Set-Cookie": components["headers"]["ExpiredSessionCookie"];
                    [name: string]: unknown;
                };
                content?: never;
            };
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            default: components["responses"]["Error"];
        };
    };
    changeOwnPassword: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["ChangeOwnPassword"];
            };
        };
        responses: {
            204: components["responses"]["NoContent"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    getSession: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Сведения только о собственной сессии; токена cookie в JSON нет */
            200: {
                headers: {
                    "Cache-Control": components["headers"]["NoStore"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Session"];
                };
            };
            401: components["responses"]["Unauthorized"];
            default: components["responses"]["Error"];
        };
    };
    listBuckets: {
        parameters: {
            query?: {
                /**
                 * @description Непрозрачное продолжение конкретной коллекции и её collectionRevision.
                 *     Не токен авторизации. При истечении — 409 PageCursorExpired; клиент
                 *     перечитывает коллекцию/snapshot. Ошибки не отражают значение cursor.
                 */
                cursor?: components["parameters"]["PageCursor"];
                /** @description Инженерный размер страницы, не численный SLO */
                pageSize?: components["parameters"]["PageSize"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Страница логических бакетов */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["BucketPage"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    createBucket: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["BucketCreate"];
            };
        };
        responses: {
            /** @description Логическая конфигурация создана */
            201: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    Location: components["headers"]["Location"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Bucket"];
                };
            };
            409: components["responses"]["Conflict"];
            413: components["responses"]["RequestTooLarge"];
            default: components["responses"]["Error"];
        };
    };
    getBucket: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Конфигурация, readiness и общие возможности */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Bucket"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    deleteBucketConfiguration: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            204: components["responses"]["NoContent"];
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    updateBucket: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["BucketPatch"];
            };
        };
        responses: {
            /** @description Отображаемое имя обновлено */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Bucket"];
                };
            };
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    getBucketPolicy: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Раздельные целевое и фактическое состояния */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["BucketPolicy"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    updateBucketPolicy: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["BucketPolicyPatch"];
            };
        };
        responses: {
            202: components["responses"]["Accepted"];
            409: components["responses"]["SourceCapabilityConflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    listBucketSources: {
        parameters: {
            query?: {
                /**
                 * @description Непрозрачное продолжение конкретной коллекции и её collectionRevision.
                 *     Не токен авторизации. При истечении — 409 PageCursorExpired; клиент
                 *     перечитывает коллекцию/snapshot. Ошибки не отражают значение cursor.
                 */
                cursor?: components["parameters"]["PageCursor"];
                /** @description Инженерный размер страницы, не численный SLO */
                pageSize?: components["parameters"]["PageSize"];
            };
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Страница bindings; ETag содержит bucket revision для добавления */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["BindingPage"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    attachSource: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["BindingCreate"];
            };
        };
        responses: {
            202: components["responses"]["Accepted"];
            409: components["responses"]["SourceCapabilityConflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    getSourceBinding: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
                /** @description Стабильный UUID физического источника в binding */
                sourceId: components["parameters"]["SourceId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Binding с независимым revision и безопасным статусом */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["SourceBinding"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    detachSource: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
                /** @description Стабильный UUID физического источника в binding */
                sourceId: components["parameters"]["SourceId"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            202: components["responses"]["Accepted"];
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    updateSourceBinding: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
                /** @description Стабильный UUID физического источника в binding */
                sourceId: components["parameters"]["SourceId"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["BindingPatch"];
            };
        };
        responses: {
            /** @description Настройки сохранены; статус обхода меняется асинхронно */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["SourceBinding"];
                };
            };
            409: components["responses"]["SourceCapabilityConflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    reconcileSourceBinding: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
                /** @description Стабильный UUID физического источника в binding */
                sourceId: components["parameters"]["SourceId"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": Record<string, never>;
            };
        };
        responses: {
            202: components["responses"]["Accepted"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    listCapabilitySummaries: {
        parameters: {
            query?: {
                /**
                 * @description Непрозрачное продолжение конкретной коллекции и её collectionRevision.
                 *     Не токен авторизации. При истечении — 409 PageCursorExpired; клиент
                 *     перечитывает коллекцию/snapshot. Ошибки не отражают значение cursor.
                 */
                cursor?: components["parameters"]["PageCursor"];
                /** @description Инженерный размер страницы, не численный SLO */
                pageSize?: components["parameters"]["PageSize"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Страница сводок для продолжения snapshot */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["CapabilitySummaryPage"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    listCredentials: {
        parameters: {
            query?: {
                /**
                 * @description Непрозрачное продолжение конкретной коллекции и её collectionRevision.
                 *     Не токен авторизации. При истечении — 409 PageCursorExpired; клиент
                 *     перечитывает коллекцию/snapshot. Ошибки не отражают значение cursor.
                 */
                cursor?: components["parameters"]["PageCursor"];
                /** @description Инженерный размер страницы, не численный SLO */
                pageSize?: components["parameters"]["PageSize"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Только метаданные, без key pair и ciphertext */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["CredentialPage"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    importCredential: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["CredentialCreate"];
            };
        };
        responses: {
            /** @description Профиль импортирован, секрет не отражается в ответе */
            201: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    Location: components["headers"]["Location"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Credential"];
                };
            };
            409: components["responses"]["Conflict"];
            413: components["responses"]["RequestTooLarge"];
            default: components["responses"]["Error"];
        };
    };
    getCredential: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Key pair/ciphertext отсутствуют */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Credential"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    deleteCredential: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            204: components["responses"]["NoContent"];
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    updateCredential: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["CredentialPatch"];
            };
        };
        responses: {
            202: components["responses"]["Accepted"];
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    revealCredential: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["ReasonRequest"];
            };
        };
        responses: {
            /** @description Только explicit full access reveal с аудитом без значения */
            200: {
                headers: {
                    "Cache-Control": components["headers"]["NoStore"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["CredentialSecret"];
                };
            };
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    subscribeEvents: {
        parameters: {
            query?: {
                /** @description Начальный eventCursor snapshot; Last-Event-ID при reconnect имеет приоритет. */
                cursor?: components["parameters"]["EventCursor"];
            };
            header?: {
                /** @description Последний принятый eventId; на reconnect переопределяет query cursor. */
                "Last-Event-ID"?: components["parameters"]["LastEventId"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description SSE frames; схема описывает JSON data каждого сообщения, не весь поток */
            200: {
                headers: {
                    "Cache-Control": components["headers"]["NoStore"];
                    /** @description Прокси не буферизует события */
                    "X-Accel-Buffering"?: "no";
                    [name: string]: unknown;
                };
                content: {
                    "text/event-stream": string;
                };
            };
            400: components["responses"]["Error"];
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            /** @description Достигнут предел активных SSE-подключений */
            429: {
                headers: {
                    "Retry-After"?: number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            /** @description Поток временно недоступен */
            503: {
                headers: {
                    "Retry-After"?: number;
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Error"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    listKeys: {
        parameters: {
            query?: {
                /**
                 * @description Непрозрачное продолжение конкретной коллекции и её collectionRevision.
                 *     Не токен авторизации. При истечении — 409 PageCursorExpired; клиент
                 *     перечитывает коллекцию/snapshot. Ошибки не отражают значение cursor.
                 */
                cursor?: components["parameters"]["PageCursor"];
                /** @description Инженерный размер страницы, не численный SLO */
                pageSize?: components["parameters"]["PageSize"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Метаданные без Secret Key */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["KeyPage"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    createKey: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["KeyCreate"];
            };
        };
        responses: {
            /** @description Идемпотентный replay; тот же Key ID и только metadata, для секрета нужен explicit reveal */
            200: {
                headers: {
                    "Cache-Control": components["headers"]["NoStore"];
                    ETag: components["headers"]["ETag"];
                    Location: components["headers"]["Location"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Key"];
                };
            };
            /** @description Ключ и чувствительная однократная выдача секрета */
            201: {
                headers: {
                    "Cache-Control": components["headers"]["NoStore"];
                    ETag: components["headers"]["ETag"];
                    Location: components["headers"]["Location"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["KeyCreated"];
                };
            };
            409: components["responses"]["Conflict"];
            413: components["responses"]["RequestTooLarge"];
            default: components["responses"]["Error"];
        };
    };
    getKey: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Секрета нет */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Key"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    revokeKey: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            204: components["responses"]["NoContent"];
            412: components["responses"]["PreconditionFailed"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    updateKey: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["KeyPatch"];
            };
        };
        responses: {
            /** @description Безопасные metadata ключа с новой revision; секрета нет */
            200: {
                headers: {
                    "Cache-Control": components["headers"]["NoStore"];
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Key"];
                };
            };
            400: components["responses"]["Error"];
            401: components["responses"]["Unauthorized"];
            403: components["responses"]["Forbidden"];
            404: components["responses"]["Error"];
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    revealKey: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["ReasonRequest"];
            };
        };
        responses: {
            /** @description Чувствительный ответ только явного reveal */
            200: {
                headers: {
                    "Cache-Control": components["headers"]["NoStore"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["KeySecret"];
                };
            };
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    listOperations: {
        parameters: {
            query?: {
                /**
                 * @description Непрозрачное продолжение конкретной коллекции и её collectionRevision.
                 *     Не токен авторизации. При истечении — 409 PageCursorExpired; клиент
                 *     перечитывает коллекцию/snapshot. Ошибки не отражают значение cursor.
                 */
                cursor?: components["parameters"]["PageCursor"];
                /** @description Инженерный размер страницы, не численный SLO */
                pageSize?: components["parameters"]["PageSize"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Ограниченная страница, а не вся очередь */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OperationPage"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    getOperation: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Без секретов, provider payload и чувствительных идентификаторов */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Operation"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    getOverviewAttention: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Безопасные ссылки на источники, площадки и операции */
            200: {
                headers: {
                    "Cache-Control": components["headers"]["NoStore"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["OverviewAttention"];
                };
            };
            401: components["responses"]["Unauthorized"];
            default: components["responses"]["Error"];
        };
    };
    listPrincipals: {
        parameters: {
            query?: {
                /**
                 * @description Непрозрачное продолжение конкретной коллекции и её collectionRevision.
                 *     Не токен авторизации. При истечении — 409 PageCursorExpired; клиент
                 *     перечитывает коллекцию/snapshot. Ошибки не отражают значение cursor.
                 */
                cursor?: components["parameters"]["PageCursor"];
                /** @description Инженерный размер страницы, не численный SLO */
                pageSize?: components["parameters"]["PageSize"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description S3-права; это отдельные сущности от операторов UI */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["PrincipalPage"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    createPrincipal: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["PrincipalCreate"];
            };
        };
        responses: {
            /** @description Принципал создан */
            201: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    Location: components["headers"]["Location"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Principal"];
                };
            };
            409: components["responses"]["Conflict"];
            413: components["responses"]["RequestTooLarge"];
            default: components["responses"]["Error"];
        };
    };
    getPrincipal: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Метаданные и grants */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Principal"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    deletePrincipal: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            204: components["responses"]["NoContent"];
            412: components["responses"]["PreconditionFailed"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    updatePrincipal: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["PrincipalPatch"];
            };
        };
        responses: {
            /** @description Локальные права обновлены; удалённая автономная площадка узнает их после обмена */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Principal"];
                };
            };
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    getRecoveryCompaction: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Ограниченные счётчики и minimum safe replay retention */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RecoveryCompaction"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    runRecoveryCompaction: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["RecoveryCompactionRequest"];
            };
        };
        responses: {
            202: components["responses"]["Accepted"];
            409: components["responses"]["Conflict"];
            413: components["responses"]["RequestTooLarge"];
            default: components["responses"]["Error"];
        };
    };
    getS3ReconstructionStatus: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Инертность сохраняется в PG; management-ready отдельно от S3-ready */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["S3ReconstructionStatus"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    createS3RecoveryPreview: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["S3RecoveryPreviewRequest"];
            };
        };
        responses: {
            202: components["responses"]["Accepted"];
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    getS3RecoveryPreview: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Счётчики ограничены1000; countsLowerBound исключает ложный точный процент */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["S3RecoveryPreview"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    applyS3RecoveryPreview: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["S3RecoveryApply"];
            };
        };
        responses: {
            202: components["responses"]["Accepted"];
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    listS3RecoveryConflicts: {
        parameters: {
            query?: {
                /**
                 * @description Непрозрачное продолжение конкретной коллекции и её collectionRevision.
                 *     Не токен авторизации. При истечении — 409 PageCursorExpired; клиент
                 *     перечитывает коллекцию/snapshot. Ошибки не отражают значение cursor.
                 */
                cursor?: components["parameters"]["PageCursor"];
                /** @description Инженерный размер страницы, не численный SLO */
                pageSize?: components["parameters"]["PageSize"];
            };
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Keyset pagination привязана к revision preview */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["S3RecoveryConflictPage"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    resolveS3RecoveryConflict: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["S3RecoveryResolution"];
            };
        };
        responses: {
            /** @description Новый статус preview; решение и аудит зафиксированы атомарно */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["S3RecoveryPreview"];
                };
            };
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    getSettings: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Нет deployment/secret/Vault значений */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Settings"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    updateSettings: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["SettingsPatch"];
            };
        };
        responses: {
            /** @description Локальные настройки приняты */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Settings"];
                };
            };
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    listSites: {
        parameters: {
            query?: {
                /**
                 * @description Непрозрачное продолжение конкретной коллекции и её collectionRevision.
                 *     Не токен авторизации. При истечении — 409 PageCursorExpired; клиент
                 *     перечитывает коллекцию/snapshot. Ошибки не отражают значение cursor.
                 */
                cursor?: components["parameters"]["PageCursor"];
                /** @description Инженерный размер страницы, не численный SLO */
                pageSize?: components["parameters"]["PageSize"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Страница площадок */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["SitePage"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    createSite: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["SiteCreate"];
            };
        };
        responses: {
            /** @description Площадка зарегистрирована */
            201: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    Location: components["headers"]["Location"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Site"];
                };
            };
            409: components["responses"]["Conflict"];
            413: components["responses"]["RequestTooLarge"];
            default: components["responses"]["Error"];
        };
    };
    getSite: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Стабильная площадка, а не экземпляр или физический bucket */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Site"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    updateSite: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["SitePatch"];
            };
        };
        responses: {
            /** @description Новое локально принятое имя */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Site"];
                };
            };
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    assignPrimarySite: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["ReasonRequest"];
            };
        };
        responses: {
            202: components["responses"]["Accepted"];
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    getRejoinOptions: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Варианты, причины и текущая revision площадки */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RejoinOptions"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    chooseRejoin: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["RejoinRequest"];
            };
        };
        responses: {
            202: components["responses"]["Accepted"];
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    replaceDiscardedPeerDatabase: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["SiteReplacementRequest"];
            };
        };
        responses: {
            202: components["responses"]["Accepted"];
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    getSnapshot: {
        parameters: {
            query?: {
                /** @description Инженерный размер страницы, не численный SLO */
                pageSize?: components["parameters"]["PageSize"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Начальное безопасное состояние и cursor */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Snapshot"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    listRecoverySnapshots: {
        parameters: {
            query?: {
                /**
                 * @description Непрозрачное продолжение конкретной коллекции и её collectionRevision.
                 *     Не токен авторизации. При истечении — 409 PageCursorExpired; клиент
                 *     перечитывает коллекцию/snapshot. Ошибки не отражают значение cursor.
                 */
                cursor?: components["parameters"]["PageCursor"];
                /** @description Инженерный размер страницы, не численный SLO */
                pageSize?: components["parameters"]["PageSize"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Страница metadata без chunks, grants и credentials */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RecoverySnapshotPage"];
                };
            };
            409: components["responses"]["Conflict"];
            default: components["responses"]["Error"];
        };
    };
    createRecoverySnapshot: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["RecoverySnapshotCreate"];
            };
        };
        responses: {
            202: components["responses"]["Accepted"];
            409: components["responses"]["Conflict"];
            413: components["responses"]["RequestTooLarge"];
            default: components["responses"]["Error"];
        };
    };
    getRecoverySnapshot: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Public revision меняется при изменении публичного статуса */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["RecoverySnapshot"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    listSources: {
        parameters: {
            query?: {
                /**
                 * @description Непрозрачное продолжение конкретной коллекции и её collectionRevision.
                 *     Не токен авторизации. При истечении — 409 PageCursorExpired; клиент
                 *     перечитывает коллекцию/snapshot. Ошибки не отражают значение cursor.
                 */
                cursor?: components["parameters"]["PageCursor"];
                /** @description Инженерный размер страницы, не численный SLO */
                pageSize?: components["parameters"]["PageSize"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Нет credential ID, ключей и provider profiles */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["SourcePage"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    createSource: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["SourceCreate"];
            };
        };
        responses: {
            202: components["responses"]["Accepted"];
            409: components["responses"]["Conflict"];
            413: components["responses"]["RequestTooLarge"];
            default: components["responses"]["Error"];
        };
    };
    getSource: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Только endpoint/bucket/region/addressing, здоровье и ревизии */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Source"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    updateSource: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["SourcePatch"];
            };
        };
        responses: {
            202: components["responses"]["Accepted"];
            409: components["responses"]["SourceCapabilityConflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    getSourceCapabilities: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Сеть/403 и unsupported разделены; секретов и raw provider response нет */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["SourceCapabilities"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    rerunSourceDiagnostics: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            202: components["responses"]["Accepted"];
            412: components["responses"]["PreconditionFailed"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    getStatus: {
        parameters: {
            query?: never;
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Состояние площадки; readiness не означает полную репликацию */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["Status"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    getMultipartOwnership: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Logical upload, owner epoch и причина ожидания; без native IDs и credentials */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["MultipartOwnership"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    handoffMultipartOwnership: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["MultipartHandoffRequest"];
            };
        };
        responses: {
            202: components["responses"]["Accepted"];
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    listUsers: {
        parameters: {
            query?: {
                /**
                 * @description Непрозрачное продолжение конкретной коллекции и её collectionRevision.
                 *     Не токен авторизации. При истечении — 409 PageCursorExpired; клиент
                 *     перечитывает коллекцию/snapshot. Ошибки не отражают значение cursor.
                 */
                cursor?: components["parameters"]["PageCursor"];
                /** @description Инженерный размер страницы, не численный SLO */
                pageSize?: components["parameters"]["PageSize"];
            };
            header?: never;
            path?: never;
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Стабильные UUID пользователей без password/hash/сессий */
            200: {
                headers: {
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["UserPage"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    createUser: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path?: never;
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["UserCreate"];
            };
        };
        responses: {
            /** @description Оператор создан */
            201: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    Location: components["headers"]["Location"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["User"];
                };
            };
            409: components["responses"]["Conflict"];
            413: components["responses"]["RequestTooLarge"];
            default: components["responses"]["Error"];
        };
    };
    getUser: {
        parameters: {
            query?: never;
            header?: never;
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody?: never;
        responses: {
            /** @description Без пароля/hash/сессий */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["User"];
                };
            };
            default: components["responses"]["Error"];
        };
    };
    updateUser: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["UserPatch"];
            };
        };
        responses: {
            /** @description Оператор обновлён */
            200: {
                headers: {
                    ETag: components["headers"]["ETag"];
                    [name: string]: unknown;
                };
                content: {
                    "application/json": components["schemas"]["User"];
                };
            };
            409: components["responses"]["Conflict"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
    resetUserPassword: {
        parameters: {
            query?: never;
            header: {
                /**
                 * @description Случайный UUID команды, scoped к site/организации/оператору/методу/path.
                 *     Повтор той же команды возвращает исходный результат/Operation; другое
                 *     содержимое с тем же ключом — 409 IdempotencyConflict. Свежая авторизация
                 *     обязательна и на replay. Нельзя сохранять raw password/secret/CSRF или
                 *     plaintext sensitive response в idempotency record.
                 *     Create-key replay возвращает только прежний Key metadata, без secret.
                 *     Completed retention default 24h; pending/неоднозначные исходы не GC по TTL.
                 *     Exactly-once между автономными sites не обещан; смена site epoch требует
                 *     нового чтения состояния, не слепого автоматического replay мутации.
                 */
                "Idempotency-Key": components["parameters"]["IdempotencyKey"];
                /**
                 * @description Ровно один сильный quoted ETag текущего изменяемого ресурса. Для добавления
                 *     binding — ETag bucket; для изменения/удаления binding — его revision.
                 *     Wildcard, weak ETag и список не допускаются. Нет заголовка — 428,
                 *     устаревший — 412. Семантическая проверка актуальных used capabilities
                 *     обязательна независимо от precondition.
                 */
                "If-Match": components["parameters"]["IfMatch"];
                /**
                 * @description Токен собственной сессии из auth/session/login. Не session token.
                 *     Проверяется вместе с точным Origin для всех authenticated mutations;
                 *     не записывается в logs/audit/SSE. SameSite cookie не заменяет проверку.
                 */
                "X-CSRF-Token": components["parameters"]["CsrfToken"];
            };
            path: {
                /** @description Стабильный UUID ресурса */
                id: components["parameters"]["Id"];
            };
            cookie?: never;
        };
        requestBody: {
            content: {
                "application/json": components["schemas"]["ResetPassword"];
            };
        };
        responses: {
            204: components["responses"]["NoContent"];
            412: components["responses"]["PreconditionFailed"];
            413: components["responses"]["RequestTooLarge"];
            428: components["responses"]["PreconditionRequired"];
            default: components["responses"]["Error"];
        };
    };
}
