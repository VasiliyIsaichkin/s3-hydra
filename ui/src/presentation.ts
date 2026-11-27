const labels: Record<string, string> = {
	ready                  : 'Готово',
	healthy                : 'Работает',
	degraded               : 'Деградация',
	blocked                : 'Заблокировано',
	unavailable            : 'Недоступно',
	unsupported            : 'Не поддерживается',
	forbidden              : 'Нет прав',
	unknown                : 'Не проверено',
	supported              : 'Подтверждено',
	initializing           : 'Инициализация',
	candidate              : 'Проверяется',
	disabled               : 'Отключено',
	active                 : 'Подключён',
	detached               : 'Отключён',
	applied                : 'Применено',
	pending                : 'Ожидает',
	partial                : 'Частично',
	running                : 'В работе',
	succeeded              : 'Завершено',
	failed                 : 'Ошибка',
	complete               : 'Завершено',
	not_needed             : 'Не требуется',
	connected              : 'На связи',
	autonomous             : 'Автономно',
	manual_rejoin_required : 'Нужен ручной возврат',
	registered             : 'Зарегистрирована',
	limited                : 'Ограничение запросов',
	recovering             : 'Восстановление',
	normal                 : 'Без ограничения',
	idle                   : 'Ожидает обхода',
	baseline               : 'Новая база наблюдения',
	scan                   : 'Обход',
	source_create          : 'Подключение источника',
	source_update          : 'Обновление источника',
	source_diagnostics     : 'Диагностика источника',
	source_attach          : 'Добавление привязки',
	source_detach          : 'Снятие привязки',
	source_reconcile       : 'Сверка источника',
	binding_update         : 'Изменение привязки',
	bucket_policy_apply    : 'Применение политики',
	site_primary           : 'Назначение primary',
	site_rejoin            : 'Возврат площадки',
	credential_update      : 'Ротация профиля',
	multipart_handoff      : 'Передача multipart',
	snapshot_export        : 'Создание снимка',
	journal_export         : 'Экспорт журнала',
	rejoin_journal         : 'Возврат по журналу',
	rejoin_snapshot        : 'Возврат по снимку',
	bootstrap              : 'Подготовка установки',
	replacement            : 'Замена площадки',
	s3_preview             : 'Предварительная проверка S3',
	s3_apply               : 'Восстановление из S3',
	compaction             : 'Компактизация журнала',
	accepted               : 'Принято',
	probing                : 'Диагностика',
	admission              : 'Проверка совместимости',
	applying               : 'Применение',
	reconciling            : 'Сверка',
	catchup                : 'Догрузка',
	cleanup                : 'Очистка',
	completed              : 'Завершено',
	waiting                : 'Ожидание',
	queued                 : 'В очереди',
	prepare                : 'Подготовка',
	offer                  : 'Согласование',
	export                 : 'Экспорт',
	transfer               : 'Передача',
	verify                 : 'Проверка',
	overlay                : 'Локальные изменения',
	switch                 : 'Переключение',
	reconcile              : 'Сверка',
	checkpoint             : 'Точка восстановления',
	SlowDown               : 'S3 ограничивает запросы',
	SourceUnavailable      : 'Источник временно недоступен',
	SourceCleanupRequired  : 'Источник ожидает очистки',
	ManualRejoinRequired   : 'Нужен ручной возврат площадки',
	SiteDisconnected       : 'Площадка работает автономно',
	OperationBlocked       : 'Операция заблокирована',
	OperationPartial       : 'Применено частично',
	OperationFailed        : 'Операция завершилась ошибкой',
	OperationRetryPending  : 'Операция ожидает повторной попытки',
	own_only               : 'Собственные ключи',
	provider_only          : 'Ключи провайдеров',
	both                   : 'Оба вида ключей',
};

export function label(value: string) {
	return labels[value] ?? value;
}

const date = new Intl.DateTimeFormat('ru-RU', { dateStyle: 'short', timeStyle: 'medium' });
const number = new Intl.NumberFormat('ru-RU');

export function time(value?: string | number | null) {
	if (value == null) return 'Нет данных';

	const parsed = typeof value === 'string' ? Date.parse(value) : value;

	return Number.isFinite(parsed) ? date.format(parsed) : 'Нет данных';
}

export function count(value?: string, lowerBound = false) {
	if (value === undefined || !/^\d+$/.test(value)) return '—';
	return (lowerBound ? '≥ ' : '') + number.format(BigInt(value));
}

export function percent(done: string, total?: string) {
	if (!/^\d+$/.test(done) || !total || !/^\d+$/.test(total) || BigInt(total) === 0n) return null;

	const result = (BigInt(done) * 100n) / BigInt(total);

	return Number(result > 100n ? 100n : result);
}
