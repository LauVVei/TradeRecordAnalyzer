-- 创建周维度睡眠质量监测数据表
CREATE TABLE "public"."leigan_sleep_monitoring_data_week" (
  "id" varchar(100) COLLATE "pg_catalog"."default" NOT NULL DEFAULT gen_random_uuid(),
  "device_name" varchar(255) COLLATE "pg_catalog"."default",
  "deep_sleep_w" int4,
  "light_sleep_w" int4,
  "sleep_cnt_w" int4,
  "move_cnt_w" int4,
  "offbed6min_cnt_w" int4,
  "resp_abn_cnt_w" int4,
  "avg_heart_rate_w" numeric(5,2),
  "avg_resp_rate_w" numeric(5,2),
  "sleep_qual_score_w" numeric(5,2),
  "risk_score_w" numeric(5,2),
  "w_reserve1" varchar(255) COLLATE "pg_catalog"."default",
  "w_reserve2" varchar(255) COLLATE "pg_catalog"."default",
  "w_reserve3" varchar(255) COLLATE "pg_catalog"."default",
  "w_reserve4" varchar(255) COLLATE "pg_catalog"."default",
  "w_reserve5" varchar(255) COLLATE "pg_catalog"."default",
  "w_reserve6" varchar(255) COLLATE "pg_catalog"."default",
  "w_reserve7" varchar(255) COLLATE "pg_catalog"."default",
  "w_reserve8" varchar(255) COLLATE "pg_catalog"."default",
  "w_reserve9" varchar(255) COLLATE "pg_catalog"."default",
  "w_reserve10" varchar(255) COLLATE "pg_catalog"."default",
  "w_reserve11" varchar(255) COLLATE "pg_catalog"."default",
  "w_reserve12" varchar(255) COLLATE "pg_catalog"."default",
  "w_reserve13" int4,
  "w_reserve14" int4,
  "w_reserve15" int4,
  "w_reserve16" int4,
  "w_reserve17" int4,
  "w_reserve18" numeric(5,2),
  "w_reserve19" numeric(5,2),
  "w_reserve20" numeric(5,2),
  "w_reserve21" numeric(5,2),
  "w_reserve22" date,
  "w_reserve23" date,
  "phone" varchar(32) COLLATE "pg_catalog"."default",
  "data_time" varchar(32) COLLATE "pg_catalog"."default",
  CONSTRAINT "leigan_sleep_monitoring_data_week_pkey" PRIMARY KEY ("id")
);

-- 添加注释
COMMENT ON TABLE "public"."leigan_sleep_monitoring_data_week" IS '周维度睡眠质量监测数据表';

COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."id" IS '主键 ID';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."device_name" IS '设备名称';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."deep_sleep_w" IS '周深睡时长（分钟）';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."light_sleep_w" IS '周浅睡时长（分钟）';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."sleep_cnt_w" IS '周睡眠次数';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."move_cnt_w" IS '周体动次数';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."offbed6min_cnt_w" IS '周离床次数（超过 6 分钟）';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."resp_abn_cnt_w" IS '周呼吸异常次数';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."avg_heart_rate_w" IS '周平均心率';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."avg_resp_rate_w" IS '周平均呼吸率';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."sleep_qual_score_w" IS '周睡眠质量评分';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."risk_score_w" IS '周风险评分';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve1" IS '周保留字段 1';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve2" IS '周保留字段 2';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve3" IS '周保留字段 3';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve4" IS '周保留字段 4';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve5" IS '周保留字段 5';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve6" IS '周保留字段 6';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve7" IS '周保留字段 7';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve8" IS '周保留字段 8';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve9" IS '周保留字段 9';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve10" IS '周保留字段 10';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve11" IS '周保留字段 11';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve12" IS '周保留字段 12（年度第几周，格式：yyyy-Www）';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve13" IS '周保留字段 13（有效天数）';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve14" IS '周保留字段 14';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve15" IS '周保留字段 15';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve16" IS '周保留字段 16';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve17" IS '周保留字段 17';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve18" IS '周保留字段 18';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve19" IS '周保留字段 19';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve20" IS '周保留字段 20';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve21" IS '周保留字段 21';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve22" IS '周保留字段 22';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."w_reserve23" IS '周保留字段 23';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."phone" IS '手机号';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_week"."data_time" IS '数据生成时间';

-- 创建索引以提高查询性能
CREATE INDEX "idx_week_device_name" ON "public"."leigan_sleep_monitoring_data_week" USING btree ("device_name");
CREATE INDEX "idx_week_w_reserve12" ON "public"."leigan_sleep_monitoring_data_week" USING btree ("w_reserve12");
CREATE INDEX "idx_week_phone" ON "public"."leigan_sleep_monitoring_data_week" USING btree ("phone");
