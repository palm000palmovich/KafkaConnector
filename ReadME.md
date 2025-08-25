1) Подымаем систему: `docker compose up`
2) Смотрим состояние коннектора: `curl http://localhost:8083/connectors`
Если видим пустой список: [], то надо зарегистировать новый коннектор:
   `curl -X POST -H "Content-Type: application/json" \
   --data @register-connector.json \
   http://localhost:8083/connectors`

После этого вновь вводим `curl http://localhost:8083/connectors`, получаем:
   `["postgres-connector"]%`

Это значит, что все ок, и наш коннектор успешно создан, проверим статус коннектора:
`curl http://localhost:8083/connectors/postgres-connector/status`
показателем успеха будет, если мы увидим строчку:
   **"state": "RUNNING"**

Перейдем к остальным сервисам:
1) Посмотрим нашу БД:
`docker exec -it postgres-db psql -U user -d mydb`
Введем селект-запросы для просмотра содержимого:
SELECT * FROM users; 
SELECT * FROM orders;
*Должны появиться заполненные таблицы.

2) Теперь посмотрим содержимое брокеров:
`docker exec -it kafka-0 bash`
Посмотрим имеющиеся топики:
`kafka-topics.sh --bootstrap-server localhost:9092 --list`
Получаем:
   `__consumer_offsets
   connect-configs
   connect-offsets
   connect-status
   mydb.public.orders
   mydb.public.users`

Посмотрим данные из топика users:
`kafka-console-consumer.sh --bootstrap-server localhost:9092 \
--topic mydb.public.users --from-beginning`
*увидим начальные данные, которые были добавлены из
init.sql
Аналогично проделаем с топиком orders:
`kafka-console-consumer.sh --bootstrap-server localhost:9092 \
--topic mydb.public.orders --from-beginning`
*Также наблюдаем начальные данные заказов из init.sql

3) Протестим CDC:
а) Войдем в контейнер PostgreSQL и закинем туда пару insert и update запросов:
   Вход: `docker exec -it postgres-db psql -U user -d mydb`
   Запросы: `INSERT INTO users (name, email) VALUES ('someName', 'someEmail');`
            `UPDATE users SET email = 'johnDodik@dodik.com' where id = 1;`
   Введя SELECT-запрос, убедимся, что изменения в БД действительно произошли.
б) Войдем в брокер и посмотрим содержимое топика mydb.public.users:
    Вход: `docker exec -it kafka-0 bash`
    Просмотр топика mydb.public.users: `kafka-console-consumer.sh --bootstrap-server localhost:9092   --topic mydb.public.users --from-beginning`
Подтверждение того, что CDC работает корректно:
![Кафка-ТопикUsers.jpg](%D0%9A%D0%B0%D1%84%D0%BA%D0%B0-%D0%A2%D0%BE%D0%BF%D0%B8%D0%BAUsers.jpg)
Из скриншота видно, что UPDATE и INSERT запросы для таблицы users были отображены в топике mydb.public.users

в) Проверим то же самое с таблицей orders:
Находясь в интерактивном режиме внутри контейнера с PostgreSQL, введем
`INSERT-запрос: INSERT INTO orders (product_name, quantity) VALUES ('Product F',10);`
Введя SELECT-запрос на все поля таблицы orders, убедимся, что изменения отобразились в таблице.

г) Проверим топик mydb.public.orders:
Вход: `docker exec -it kafka-0 bash`
Проверка топика: `kafka-console-consumer.sh --bootstrap-server localhost:9092   --topic mydb.public.orders --from-beginning`
Подтверждение, что изменения действительно отобразились в топике: 
![Кафка-ТопикOrders.jpeg](%D0%9A%D0%B0%D1%84%D0%BA%D0%B0-%D0%A2%D0%BE%D0%BF%D0%B8%D0%BAOrders.jpeg)

