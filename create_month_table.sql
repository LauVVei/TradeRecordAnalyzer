-- 创建月维度睡眠质量监测数据表
CREATE TABLE "public"."leigan_sleep_monitoring_data_month" (
  "id" varchar(100) COLLATE "pg_catalog"."default" NOT NULL DEFAULT gen_random_uuid(),
  "device_name" varchar(255) COLLATE "pg_catalog"."default",
  "deep_sleep_m" int4,
  "light_sleep_m" int4,
  "sleep_cnt_m" int4,
  "move_cnt_m" int4,
  "offbed6min_cnt_m" int4,
  "resp_abn_cnt_m" int4,
  "avg_heart_rate_m" numeric(5,2),
  "avg_resp_rate_m" numeric(5,2),
  "sleep_qual_score_m" numeric(5,2),
  "risk_score_m" numeric(5,2),
  "m_reserve1" varchar(255) COLLATE "pg_catalog"."default",
  "m_reserve2" varchar(255) COLLATE "pg_catalog"."default",
  "m_reserve3" varchar(255) COLLATE "pg_catalog"."default",
  "m_reserve4" varchar(255) COLLATE "pg_catalog"."default",
  "m_reserve5" varchar(255) COLLATE "pg_catalog"."default",
  "m_reserve6" varchar(255) COLLATE "pg_catalog"."default",
  "m_reserve7" varchar(255) COLLATE "pg_catalog"."default",
  "m_reserve8" varchar(255) COLLATE "pg_catalog"."default",
  "m_reserve9" varchar(255) COLLATE "pg_catalog"."default",
  "m_reserve10" varchar(255) COLLATE "pg_catalog"."default",
  "m_reserve11" varchar(255) COLLATE "pg_catalog"."default",
  "m_reserve12" varchar(255) COLLATE "pg_catalog"."default",
  "m_reserve13" int4,
  "m_reserve14" int4,
  "m_reserve15" int4,
  "m_reserve16" int4,
  "m_reserve17" int4,
  "m_reserve18" numeric(5,2),
  "m_reserve19" numeric(5,2),
  "m_reserve20" numeric(5,2),
  "m_reserve21" numeric(5,2),
  "m_reserve22" date,
  "m_reserve23" date,
  "phone" varchar(32) COLLATE "pg_catalog"."default",
  "data_time" varchar(32) COLLATE "pg_catalog"."default",
  CONSTRAINT "leigan_sleep_monitoring_data_month_pkey" PRIMARY KEY ("id")
);

-- 添加注释
COMMENT ON TABLE "public"."leigan_sleep_monitoring_data_month" IS '月维度睡眠质量监测数据表';

COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."id" IS '主键 ID';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."device_name" IS '设备名称';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."deep_sleep_m" IS '月深睡时长（分钟）';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."light_sleep_m" IS '月浅睡时长（分钟）';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."sleep_cnt_m" IS '月睡眠次数';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."move_cnt_m" IS '月体动次数';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."offbed6min_cnt_m" IS '月离床次数（超过 6 分钟）';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."resp_abn_cnt_m" IS '月呼吸异常次数';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."avg_heart_rate_m" IS '月平均心率';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."avg_resp_rate_m" IS '月平均呼吸率';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."sleep_qual_score_m" IS '月睡眠质量评分';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."risk_score_m" IS '月风险评分';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve1" IS '月保留字段 1';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve2" IS '月保留字段 2';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve3" IS '月保留字段 3';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve4" IS '月保留字段 4';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve5" IS '月保留字段 5';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve6" IS '月保留字段 6';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve7" IS '月保留字段 7';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve8" IS '月保留字段 8';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve9" IS '月保留字段 9';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve10" IS '月保留字段 10';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve11" IS '月保留字段 11';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve12" IS '月保留字段 12（年度第几月，格式：yyyy-MM）';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve13" IS '月保留字段 13（有效天数）';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve14" IS '月保留字段 14';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve15" IS '月保留字段 15';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve16" IS '月保留字段 16';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve17" IS '月保留字段 17';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve18" IS '月保留字段 18';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve19" IS '月保留字段 19';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve20" IS '月保留字段 20';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve21" IS '月保留字段 21';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve22" IS '月保留字段 22';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."m_reserve23" IS '月保留字段 23';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."phone" IS '手机号';
COMMENT ON COLUMN "public"."leigan_sleep_monitoring_data_month"."data_time" IS '数据生成时间';

-- 创建索引以提高查询性能
CREATE INDEX "idx_month_device_name" ON "public"."leigan_sleep_monitoring_data_month" USING btree ("device_name");
CREATE INDEX "idx_month_m_reserve12" ON "public"."leigan_sleep_monitoring_data_month" USING btree ("m_reserve12");
CREATE INDEX "idx_month_phone" ON "public"."leigan_sleep_monitoring_data_month" USING btree ("phone");
