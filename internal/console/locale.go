package console

func (m *model) text(value string) string {
	if m.ru {
		if translated, ok := russian[value]; ok {
			return translated
		}
	}
	return value
}

var russian = map[string]string{
	"Service configuration retained": "Конфигурация службы сохранена",
	"Tab: screen  ↑↓  Enter  R  Q":   "Tab — экран  ↑↓  Enter  R  Q",
	"Tab: field  Enter  Esc":         "Tab — поле  Enter  Esc",

	"Directory access": "Права на каталог",
	"ok":               "доступен", "warning": "требует внимания", "unknown": "не проверен",

	"Update phase": "Этап обновления", "preparing": "подготовка", "draining": "завершение текущих доставок",
	"replacing": "замена программы", "starting": "запуск", "verifying": "проверка запуска",
	"draining_rolled_back":  "сбой остановки, восстановлена прежняя версия",
	"replacing_rolled_back": "сбой замены, восстановлена прежняя версия",
	"starting_rolled_back":  "сбой запуска, восстановлена прежняя версия",
	"verifying_rolled_back": "сбой проверки, восстановлена прежняя версия",
	"recovery_required":     "требуется восстановление",

	"back": "назад", "next": "дальше", "submit": "подтвердить", "select": "выбрать", "up": "вверх", "down": "вниз",
	"toggle":                                   "переключить",
	"directory_target_fenced":                  "Путь закреплён за другой установкой или другим регистром имени",
	"directory_delivery_superseded":            "Уже принята более новая доставка",
	"directory_target_exists":                  "Папка уже существует",
	"directory_atomic_replacement_unsupported": "Файловая система не поддерживает атомарную замену",
	"directory_path_invalid":                   "Dataset не подходит под выбранный шаблон пути",

	"No new results":           "Новых результатов пока нет",
	"Service stopped":          "Служба остановлена",
	"Last observed deliveries": "Последние наблюдавшиеся доставки",
	"Platform unavailable":     "Платформа недоступна",
	"Next field":               "Следующее поле", "Previous field": "Предыдущее поле", "Confirm": "Подтвердить",

	"Update queued on the host. Check its progress here.":     "Обновление передано системе. Ход операции доступен на этом экране.",
	"Program updated. Reopen the TUI to use the new version.": "Программа обновлена. Откройте TUI заново, чтобы использовать новую версию.",
	"Last update": "Последнее обновление", "queued": "в очереди", "in_progress": "в процессе", "succeeded": "успешно",
	"Overview": "Обзор", "Settings": "Настройки", "Deliveries": "Доставки", "Diagnostics": "Диагностика", "Maintenance": "Обслуживание",
	"Tab: screen  ↑↓: select/scroll  Enter: open  R: refresh  Q: exit": "Tab — экран  ↑↓ — выбор  Enter — открыть  R — обновить  Q — выход",
	"Tab: next field  Enter: confirm  Esc: back":                       "Tab — следующее поле  Enter — подтвердить  Esc — назад",
	"Inspect installed service":                                        "Прочитать состояние установленной службы",
	"Connect and enroll node":                                          "Подключить и зарегистрировать ноду", "Edit output settings": "Настроить сохранение",
	"Check connection": "Проверить подключение", "Test local delivery": "Проверить локальную доставку",
	"Read service journal": "Посмотреть журнал службы", "Save diagnostic report": "Сохранить диагностический отчёт",
	"Install service": "Установить службу", "Start service": "Запустить службу", "Stop service": "Остановить службу",
	"Restart service": "Перезапустить службу", "Enable autostart": "Включить автозапуск", "Disable autostart": "Отключить автозапуск",
	"Remove service": "Удалить службу", "Verify update artifact": "Проверить пакет обновления", "Apply update": "Установить обновление",
	"Recover interrupted update": "Восстановить обновление", "Run manually": "Запустить вручную",
	"Operation in progress": "Операция выполняется", "Operation failed": "Операция завершилась ошибкой", "Operation completed": "Операция завершена",
	"Administrator action canceled or denied":                     "Права администратора не получены",
	"Unable to inspect Siphon":                                    "Не удалось прочитать состояние Siphon",
	"Node enrolled. Check the connection or install the service.": "Нода зарегистрирована. Можно проверить подключение или установить службу.",
	"Settings saved. Start the service to apply them.":            "Настройки сохранены. Запустите службу, чтобы применить их.",
	"Report saved": "Отчёт сохранён", "Isolated test path": "Фактический путь теста", "Equivalent output path": "Соответствующий путь результата",
	"Test files are removed. Publish a test Dataset on a separate Feed to verify network delivery.": "Тестовые файлы удаляются. Для проверки доставки по сети опубликуйте проверочный Dataset в отдельной ленте.",
	"Stop accepting deliveries, wait for drain, replace the binary and verify the service.":         "Остановить приём доставок, дождаться текущих передач, заменить программу и проверить службу.",
	"Service": "Служба", "systemd unavailable": "systemd недоступен", "Not installed": "Не установлена", "Autostart": "Автозапуск",
	"Platform": "Платформа", "Node": "Нода", "Delivery route": "Маршрут доставки", "Managed by Platform": "Версия настроек платформы",
	"No readable node registration": "Регистрация ноды недоступна", "Observed at": "Обновлено", "Platform connection": "Связь с платформой",
	"Applied configuration": "Применённая конфигурация", "Downloading": "Загрузки", "Last sink acceptance": "Последний принятый результат",
	"Saved locally": "Сохранено локально", "Path template": "Шаблон пути", "On conflict": "При совпадении", "Output access": "Доступ к результатам",
	"Sink mode and polling policy are managed by Platform.": "Режим доставки и опрос задаёт платформа.",
	"No observed deliveries":                                "Нет наблюдаемых доставок", "ACK confirms acceptance by Siphon. Consumer processing has its own status.": "ACK подтверждает принятие Siphon. Обработка получателем имеет отдельный статус.",
	"Free output space": "Свободное место", "systemd is unavailable. Manual run is available.": "systemd недоступен. Можно запустить Siphon вручную.",
	"The previous update needs recovery.": "Предыдущее обновление требует восстановления.", "Legacy path": "Прежний формат",
	"Platform URL": "Адрес платформы", "One-time enrollment token": "Одноразовый токен регистрации", "Enroll this workspace first": "Сначала зарегистрируйте ноду",
	"Yes": "Да", "No": "Нет", "New report path": "Путь к новому файлу отчёта", "HTTPS artifact URL or local file": "HTTPS-адрес пакета или локальный файл",
	"Trusted SHA-256 checksum": "Доверенная контрольная сумма SHA-256",
	"Run an isolated test on the output filesystem. No working deliveries are claimed.": "Проверить запись в изолированном каталоге на том же диске. Рабочие доставки не забираются.",
	"Keep configuration, enrollment, delivery journal and results.":                     "Сохранить настройки, регистрацию, журнал и результаты.",
	"Output directory": "Корневой каталог", "Relative directory template": "Шаблон относительного пути",
	"Empty uses the legacy path. {source_key} and {dataset_name} come from the Dataset.": "Пустое значение сохраняет прежний формат. {source_key} и {dataset_name} берутся из Dataset.",
	"reject": "Отклонить", "replace": "Заменить папку целиком", "private": "Только пользователь службы", "group": "Общий доступ через группу",
	"Review operation": "Проверка плана", "Continue with this plan?": "Выполнить этот план?", "Execute": "Выполнить", "Back": "Назад",
	"Current": "Сейчас", "Proposed": "Предлагается", "Preview": "Пример",
	"Check directory access before starting. Settings require service restart.": "Перед запуском проверьте доступ к каталогу. Для применения нужен перезапуск службы.",
	"connected": "доступна", "connecting": "подключение", "unavailable": "недоступна", "active": "активна", "inactive": "остановлена",
	"running": "работает", "failed": "ошибка", "dead": "остановлена", "enabled": "включён", "disabled": "выключен",
	"awaiting_ack": "ожидает подтверждения", "downloading": "загружается", "accepted": "подтверждена", "save_error": "ошибка сохранения",
	"interrupted": "прервана", "rejected": "отклонена", "error": "ошибка",
	"platform_configuration_unavailable": "Конфигурация платформы недоступна", "authorization_failed": "Авторизация отклонена",
	"readiness_failed": "Проверка готовности завершилась ошибкой",
}
