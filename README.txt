postgreen 表结构如下

CREATE TABLE "public"."leigan_sleep_monitoring_data_day" (
  "id" varchar(100) COLLATE "pg_catalog"."default" NOT NULL DEFAULT gen_random_uuid(),
  "device_name" varchar(255) COLLATE "pg_catalog"."default",
  "deep_sleep_d" int4,
  "light_sleep_d" int4,
  "sleep_cnt_d" int4,
  "move_cnt_d" int4,
  "offbed6min_cnt_d" int4,
  "resp_abn_cnt_d" int4,
  "avg_heart_rate_d" numeric(5,2),
  "avg_resp_rate_d" numeric(5,2),
  "sleep_qual_score_d" numeric(5,2),
  "risk_score_d" numeric(5,2),
  "d_reserve1" varchar(255) COLLATE "pg_catalog"."default",
  "d_reserve2" varchar(255) COLLATE "pg_catalog"."default",
  "d_reserve3" varchar(255) COLLATE "pg_catalog"."default",
  "d_reserve4" varchar(255) COLLATE "pg_catalog"."default",
  "d_reserve5" varchar(255) COLLATE "pg_catalog"."default",
  "d_reserve6" varchar(255) COLLATE "pg_catalog"."default",
  "d_reserve7" varchar(255) COLLATE "pg_catalog"."default",
  "d_reserve8" varchar(255) COLLATE "pg_catalog"."default",
  "d_reserve9" varchar(255) COLLATE "pg_catalog"."default",
  "d_reserve10" varchar(255) COLLATE "pg_catalog"."default",
  "d_reserve11" varchar(255) COLLATE "pg_catalog"."default",
  "d_reserve12" varchar(255) COLLATE "pg_catalog"."default",
  "d_reserve13" int4,
  "d_reserve14" int4,
  "d_reserve15" int4,
  "d_reserve16" int4,
  "d_reserve17" int4,
  "d_reserve18" numeric(5,2),
  "d_reserve19" numeric(5,2),
  "d_reserve20" numeric(5,2),
  "d_reserve21" numeric(5,2),
  "d_reserve22" date,
  "d_reserve23" date,
  "phone" varchar(32) COLLATE "pg_catalog"."default",
  "data_time" varchar(32) COLLATE "pg_catalog"."default"
)
;



mqtt中的数据如下：
{
  "device_name": "FS611A-a15e8632",
  "dataTime": "2026-02-24 15:49:50",
  "phone": "15013655343",
  "deep_sleep_d": 164,
  "light_sleep_d": 265,
  "sleep_cnt_d": 3,
  "move_cnt_d": 8,
  "offbed6min_cnt_d": 0,
  "resp_abn_cnt_d": 17,
  "avg_heart_rate_d": 82.98,
  "avg_resp_rate_d": 16.21,
  "sleep_qual_score_d": 51,
  "risk_score_d": 20,
  "d_reserve1": null,
  "d_reserve2": null,
  "d_reserve3": null,
  "d_reserve4": null,
  "d_reserve5": null,
  "d_reserve6": null,
  "d_reserve7": null,
  "d_reserve9": null,
  "d_reserve10": null,
  "d_reserve11": null,
  "d_reserve12": "unknown",
  "d_reserve13": 0,
  "d_reserve14": 0,
  "d_reserve15": 0,
  "d_reserve16": 0,
  "d_reserve17": 0,
  "d_reserve18": 0,
  "d_reserve19": 0,
  "d_reserve20": 0,
  "d_reserve21": 0,
  "d_reserve22": null,
  "d_reserve23": null
}

配置信息如下：
  val postgresUrl = sys.env.getOrElse("POSTGRES_JDBC_URL", "jdbc:postgresql://localhost:5432/saylove02")
  val postgresUsername = sys.env.getOrElse("POSTGRES_USER", "postgres")
  val postgresPassword = sys.env.getOrElse("POSTGRES_PASSWORD", "")
  val tableName = "leigan_data"

  val mqttBroker = sys.env.getOrElse("MQTT_BROKER", "tcp://localhost:1883")
  val inputTopic = "leigan_sleep_monitoring_data"
  val username = sys.env.getOrElse("MQTT_USERNAME", "")
  val password = sys.env.getOrElse("MQTT_PASSWORD", "")
  

