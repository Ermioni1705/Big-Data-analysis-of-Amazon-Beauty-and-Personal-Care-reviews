# Beauty Reviews Big Data

Режимы pilot, full и demo хранят данные раздельно. Исследовательские результаты Amazon не включены.

## Установка на Windows через Docker

1. Распакуйте архив в C:\Projects\beauty_reviews. Не помещайте большие данные в OneDrive.
2. Установите Docker Desktop по https://docs.docker.com/desktop/setup/install/windows-install/ .
   Используйте Linux containers и WSL 2 backend. Если требуется WSL, выполните wsl --install
   в PowerShell администратора и перезагрузите компьютер. Затем запустите Docker Desktop.
3. Проверьте docker version и docker compose version: нужен работающий сервер Docker.
4. Запустите setup.bat: он соберёт образ и проверит Spark. Образ содержит Python 3.11 и Java 17.
   Java 25 в Windows контейнер не использует.
5. Запустите start.bat, пункт 1. HTML появится в results/demo/report.html.
   Это синтетическая проверка установки, не результаты Amazon.

Рекомендация по ресурсам: компьютер от 16 ГБ RAM, Docker порядка 10 ГБ;
40–60 ГБ свободного диска для полного прогона. Это проектный запас для архивов, JSONL, Parquet,
Docker и временных файлов, не измеренные требования. Для пилота нужно меньше.
Можно остановить ES/Kibana на время обработки в Spark.
Windows BAT и Docker Compose здесь не исполнялись: Docker недоступен.

## Реальные данные

Команды PowerShell из корня проекта:

    docker compose run --rm app --mode pilot download --limit 20000
    docker compose run --rm app --mode pilot prepare
    docker compose run --rm app --mode pilot analyze
    docker compose run --rm app --mode pilot report

Откройте results/pilot/report.html.
Пилот читает первые N отзывов, сканирует до pilot_meta_scan строк карточек и сохраняет совпавшие товары.
Если карточка не найдена, категория unknown; охват указан в quality.json.
При малом охвате увеличьте pilot_meta_scan в config/settings.json или используйте полный режим.
Первые N строк могут принадлежать узкой группе товаров и не репрезентативны.
Недостаточно месяцев или нет обоих классов в одной части — задача 5 записывает skipped.

Полный режим:

    docker compose run --rm app --mode full download
    docker compose run --rm app --mode full prepare
    docker compose run --rm app --mode full analyze --tasks 1,2,3,4,5 --max-training-rows 200000
    docker compose run --rm app --mode full report



## Нативный запуск

Установите Python 3.11 с https://www.python.org/downloads/ и JDK 21 с https://adoptium.net/ .
Проверьте py -0p и java -version.
Запустите setup_native.ps1 -JdkPath с реальным каталогом JDK 21.
Затем используйте .venv\Scripts\python.exe main.py вместо docker compose run --rm app.
Если запуск локального PowerShell-скрипта блокируется, выполните его команды вручную.
Активация venv не нужна. JDK из setup_native.ps1 выбирается для текущей PowerShell-сессии.
В новом терминале снова задайте JAVA_HOME и добавьте его bin в начало PATH.
Python 3.13/3.14 здесь не проверялись.
При Windows NativeIO/winutils используйте контейнер, не случайные DLL.
requirements.txt фиксирует Spark 4.0.1; Spark 3.5 из старого плана не используется.

## Ошибки

- Docker daemon недоступен: запустите Docker Desktop, дождитесь готовности.
- Порт занят: проверьте docker compose ps; остановите прежний стенд либо измените опубликованные порты.
- Источник не отвечает: повторите download, проверьте доступ из вашей сети; full можно загрузить браузером.
- Битый GZip: проверьте файл; удалите только повреждённый архив и повторите загрузку.
- Out of memory: остановите ES/Kibana, уменьшите число потоков и max-training-rows, начните с пилота.
  Для полного массива нужен диск под spill.
- Нет категорий: проверьте metadata_coverage и minimum_category_reviews.
- Нет аномалий: допустимый результат; метод требует достаточного числа отзывов и исторических месяцев.
- Классификация skipped: посмотрите classification.json; нужны ≥5 месяцев и оба класса в каждой части.
- Ошибка Bulk: алиас не переключается на неполную витрину; исправьте ошибку и повторите публикацию.

## Ограничения методов

Звёзды — слабая метка, не подтверждение качества и безопасности средства.
Словарь аспектов ищет упоминания, не причины недовольства.
Интервалы Уилсона не учитывают зависимость отзывов по товарам.
Аномалии — скрининговые сигналы; поправка на множественные проверки не реализована.
Дубли текста исключаются до временного разделения. Продукты и пользователи могут повторяться
между частями — перенос на новые товары и пользователей здесь не проверяется.
manual_review_sample содержит локальные фрагменты текста для проверки. Не публикуйте её вместе с user_id.
Публикуемый модуль передаёт только агрегаты.

## Источники

- Pasted text(5).txt — новые требования, предоставленные пользователем.
- https://amazon-reviews-2023.github.io/
- https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023
- https://arxiv.org/abs/2403.03952
- https://spark.apache.org/docs/4.0.1/
- https://spark.apache.org/docs/4.0.1/ml-classification-regression.html
- https://docs.docker.com/desktop/setup/install/windows-install/
- https://www.elastic.co/docs/api/doc/kibana/operation/operation-post-saved-objects-import
- https://www.elastic.co/docs/explore-analyze/visualize/custom-visualizations-with-vega
