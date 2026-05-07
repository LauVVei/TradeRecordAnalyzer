-- ============================================================
-- 股票分析结果表
-- 用于存储 Flink 实时计算的股票分析结果
-- ============================================================

DROP TABLE IF EXISTS stock_analysis_result;

CREATE TABLE stock_analysis_result (
    -- ==================== 主键和基本信息 ====================
    id                  VARCHAR(50) NOT NULL,                            -- 复合主键：stock_code_trade_date_trade_time，如：300251_2026-03-02_09:35:00
    stock_code          VARCHAR(20) NOT NULL,                            -- 股票代码，如：300251
    stock_name          VARCHAR(100),                                    -- 股票名称，如：光线传媒
    trade_date          DATE NOT NULL,                                   -- 交易日期，如：2026-03-02
    trade_time          TIME NOT NULL,                                   -- 交易时间，如：09:35:00

    -- ==================== 5 分钟周期数据 (p5_*) ====================
    p5_open             DECIMAL(10,4),                                   -- 5 分钟周期 - 开盘价
    p5_close            DECIMAL(10,4),                                   -- 5 分钟周期 - 收盘价
    p5_high             DECIMAL(10,4),                                   -- 5 分钟周期 - 最高价
    p5_low              DECIMAL(10,4),                                   -- 5 分钟周期 - 最低价
    p5_change_rate      DECIMAL(10,4),                                   -- 5 分钟周期 - 涨跌幅 (%)
    p5_volume           BIGINT,                                          -- 5 分钟周期 - 成交量 (股)
    p5_volume_ratio     DECIMAL(10,2),                                   -- 5 分钟周期 - 量比
    p5_amplitude        DECIMAL(10,4),                                   -- 5 分钟周期 - 振幅 (%)
    p5_upper_shadow     DECIMAL(10,4),                                   -- 5 分钟周期 - 上影线长度
    p5_lower_shadow     DECIMAL(10,4),                                   -- 5 分钟周期 - 下影线长度
    p5_body             DECIMAL(10,4),                                   -- 5 分钟周期 - K 线实体长度
    p5_consecutive_yang INT,                                             -- 5 分钟周期 - 连续阳线天数
    p5_consecutive_yin  INT,                                             -- 5 分钟周期 - 连续阴线天数
    p5_ma5              DECIMAL(10,4),                                   -- 5 分钟周期 - 5 日均线
    p5_break5           INT,                                             -- 5 分钟周期 - 是否突破 5 日均线 (1=是，0=否)
    p5_ma10             DECIMAL(10,4),                                   -- 5 分钟周期 - 10 日均线
    p5_break10          INT,                                             -- 5 分钟周期 - 是否突破 10 日均线 (1=是，0=否)
    p5_ma20             DECIMAL(10,4),                                   -- 5 分钟周期 - 20 日均线
    p5_break20          INT,                                             -- 5 分钟周期 - 是否突破 20 日均线 (1=是，0=否)
    p5_ma30             DECIMAL(10,4),                                   -- 5 分钟周期 - 30 日均线
    p5_break30          INT,                                             -- 5 分钟周期 - 是否突破 30 日均线 (1=是，0=否)
    p5_ma60             DECIMAL(10,4),                                   -- 5 分钟周期 - 60 日均线
    p5_break60          INT,                                             -- 5 分钟周期 - 是否突破 60 日均线 (1=是，0=否)
    p5_ma120            DECIMAL(10,4),                                   -- 5 分钟周期 - 120 日均线
    p5_break120         INT,                                             -- 5 分钟周期 - 是否突破 120 日均线 (1=是，0=否)
    p5_has_low_point    INT,                                             -- 5 分钟周期 - 是否出现低点 (1=是，0=否)
    p5_consecutive_low_point INT,                                        -- 5 分钟周期 - 连续低点天数
    p5_has_high_point   INT,                                             -- 5 分钟周期 - 是否出现高点 (1=是，0=否)
    p5_consecutive_high_point INT,                                       -- 5 分钟周期 - 连续高点天数
    p5_magic_nine       INT,                                             -- 5 分钟周期 - 神奇九转信号 (1-9)
    p5_limit_up         INT,                                             -- 5 分钟周期 - 涨停标志 (1=涨停)
    p5_limit_down       INT,                                             -- 5 分钟周期 - 跌停标志 (1=跌停)
    
    -- ==================== 10 分钟周期数据 (p10_*) ====================
    p10_open            DECIMAL(10,4),                                   -- 10 分钟周期 - 开盘价
    p10_close           DECIMAL(10,4),                                   -- 10 分钟周期 - 收盘价
    p10_high            DECIMAL(10,4),                                   -- 10 分钟周期 - 最高价
    p10_low             DECIMAL(10,4),                                   -- 10 分钟周期 - 最低价
    p10_change_rate     DECIMAL(10,4),                                   -- 10 分钟周期 - 涨跌幅 (%)
    p10_volume          BIGINT,                                          -- 10 分钟周期 - 成交量 (股)
    p10_volume_ratio    DECIMAL(10,2),                                   -- 10 分钟周期 - 量比
    p10_amplitude       DECIMAL(10,4),                                   -- 10 分钟周期 - 振幅 (%)
    p10_upper_shadow    DECIMAL(10,4),                                   -- 10 分钟周期 - 上影线长度
    p10_lower_shadow    DECIMAL(10,4),                                   -- 10 分钟周期 - 下影线长度
    p10_body            DECIMAL(10,4),                                   -- 10 分钟周期 - K 线实体长度
    p10_consecutive_yang INT,                                            -- 10 分钟周期 - 连续阳线天数
    p10_consecutive_yin INT,                                             -- 10 分钟周期 - 连续阴线天数
    p10_ma5             DECIMAL(10,4),                                   -- 10 分钟周期 - 5 日均线
    p10_break5          INT,                                             -- 10 分钟周期 - 是否突破 5 日均线 (1=是，0=否)
    p10_ma10            DECIMAL(10,4),                                   -- 10 分钟周期 - 10 日均线
    p10_break10         INT,                                             -- 10 分钟周期 - 是否突破 10 日均线 (1=是，0=否)
    p10_ma20            DECIMAL(10,4),                                   -- 10 分钟周期 - 20 日均线
    p10_break20         INT,                                             -- 10 分钟周期 - 是否突破 20 日均线 (1=是，0=否)
    p10_ma30            DECIMAL(10,4),                                   -- 10 分钟周期 - 30 日均线
    p10_break30         INT,                                             -- 10 分钟周期 - 是否突破 30 日均线 (1=是，0=否)
    p10_ma60            DECIMAL(10,4),                                   -- 10 分钟周期 - 60 日均线
    p10_break60         INT,                                             -- 10 分钟周期 - 是否突破 60 日均线 (1=是，0=否)
    p10_ma120           DECIMAL(10,4),                                   -- 10 分钟周期 - 120 日均线
    p10_break120        INT,                                             -- 10 分钟周期 - 是否突破 120 日均线 (1=是，0=否)
    p10_has_low_point   INT,                                             -- 10 分钟周期 - 是否出现低点 (1=是，0=否)
    p10_consecutive_low_point INT,                                       -- 10 分钟周期 - 连续低点天数
    p10_has_high_point  INT,                                             -- 10 分钟周期 - 是否出现高点 (1=是，0=否)
    p10_consecutive_high_point INT,                                      -- 10 分钟周期 - 连续高点天数
    p10_magic_nine      INT,                                             -- 10 分钟周期 - 神奇九转信号 (1-9)
    p10_limit_up        INT,                                             -- 10 分钟周期 - 涨停标志 (1=涨停)
    p10_limit_down      INT,                                             -- 10 分钟周期 - 跌停标志 (1=跌停)
    
    -- ==================== 30 分钟周期数据 (p30_*) ====================
    p30_open            DECIMAL(10,4),                                   -- 30 分钟周期 - 开盘价
    p30_close           DECIMAL(10,4),                                   -- 30 分钟周期 - 收盘价
    p30_high            DECIMAL(10,4),                                   -- 30 分钟周期 - 最高价
    p30_low             DECIMAL(10,4),                                   -- 30 分钟周期 - 最低价
    p30_change_rate     DECIMAL(10,4),                                   -- 30 分钟周期 - 涨跌幅 (%)
    p30_volume          BIGINT,                                          -- 30 分钟周期 - 成交量 (股)
    p30_volume_ratio    DECIMAL(10,2),                                   -- 30 分钟周期 - 量比
    p30_amplitude       DECIMAL(10,4),                                   -- 30 分钟周期 - 振幅 (%)
    p30_upper_shadow    DECIMAL(10,4),                                   -- 30 分钟周期 - 上影线长度
    p30_lower_shadow    DECIMAL(10,4),                                   -- 30 分钟周期 - 下影线长度
    p30_body            DECIMAL(10,4),                                   -- 30 分钟周期 - K 线实体长度
    p30_consecutive_yang INT,                                            -- 30 分钟周期 - 连续阳线天数
    p30_consecutive_yin INT,                                             -- 30 分钟周期 - 连续阴线天数
    p30_ma5             DECIMAL(10,4),                                   -- 30 分钟周期 - 5 日均线
    p30_break5          INT,                                             -- 30 分钟周期 - 是否突破 5 日均线 (1=是，0=否)
    p30_ma10            DECIMAL(10,4),                                   -- 30 分钟周期 - 10 日均线
    p30_break10         INT,                                             -- 30 分钟周期 - 是否突破 10 日均线 (1=是，0=否)
    p30_ma20            DECIMAL(10,4),                                   -- 30 分钟周期 - 20 日均线
    p30_break20         INT,                                             -- 30 分钟周期 - 是否突破 20 日均线 (1=是，0=否)
    p30_ma30            DECIMAL(10,4),                                   -- 30 分钟周期 - 30 日均线
    p30_break30         INT,                                             -- 30 分钟周期 - 是否突破 30 日均线 (1=是，0=否)
    p30_ma60            DECIMAL(10,4),                                   -- 30 分钟周期 - 60 日均线
    p30_break60         INT,                                             -- 30 分钟周期 - 是否突破 60 日均线 (1=是，0=否)
    p30_ma120           DECIMAL(10,4),                                   -- 30 分钟周期 - 120 日均线
    p30_break120        INT,                                             -- 30 分钟周期 - 是否突破 120 日均线 (1=是，0=否)
    p30_has_low_point   INT,                                             -- 30 分钟周期 - 是否出现低点 (1=是，0=否)
    p30_consecutive_low_point INT,                                       -- 30 分钟周期 - 连续低点天数
    p30_has_high_point  INT,                                             -- 30 分钟周期 - 是否出现高点 (1=是，0=否)
    p30_consecutive_high_point INT,                                      -- 30 分钟周期 - 连续高点天数
    p30_magic_nine      INT,                                             -- 30 分钟周期 - 神奇九转信号 (1-9)
    p30_limit_up        INT,                                             -- 30 分钟周期 - 涨停标志 (1=涨停)
    p30_limit_down      INT,                                             -- 30 分钟周期 - 跌停标志 (1=跌停)
    
    -- ==================== 60 分钟周期数据 (p60_*) ====================
    p60_open            DECIMAL(10,4),                                   -- 60 分钟周期 - 开盘价
    p60_close           DECIMAL(10,4),                                   -- 60 分钟周期 - 收盘价
    p60_high            DECIMAL(10,4),                                   -- 60 分钟周期 - 最高价
    p60_low             DECIMAL(10,4),                                   -- 60 分钟周期 - 最低价
    p60_change_rate     DECIMAL(10,4),                                   -- 60 分钟周期 - 涨跌幅 (%)
    p60_volume          BIGINT,                                          -- 60 分钟周期 - 成交量 (股)
    p60_volume_ratio    DECIMAL(10,2),                                   -- 60 分钟周期 - 量比
    p60_amplitude       DECIMAL(10,4),                                   -- 60 分钟周期 - 振幅 (%)
    p60_upper_shadow    DECIMAL(10,4),                                   -- 60 分钟周期 - 上影线长度
    p60_lower_shadow    DECIMAL(10,4),                                   -- 60 分钟周期 - 下影线长度
    p60_body            DECIMAL(10,4),                                   -- 60 分钟周期 - K 线实体长度
    p60_consecutive_yang INT,                                            -- 60 分钟周期 - 连续阳线天数
    p60_consecutive_yin INT,                                             -- 60 分钟周期 - 连续阴线天数
    p60_ma5             DECIMAL(10,4),                                   -- 60 分钟周期 - 5 日均线
    p60_break5          INT,                                             -- 60 分钟周期 - 是否突破 5 日均线 (1=是，0=否)
    p60_ma10            DECIMAL(10,4),                                   -- 60 分钟周期 - 10 日均线
    p60_break10         INT,                                             -- 60 分钟周期 - 是否突破 10 日均线 (1=是，0=否)
    p60_ma20            DECIMAL(10,4),                                   -- 60 分钟周期 - 20 日均线
    p60_break20         INT,                                             -- 60 分钟周期 - 是否突破 20 日均线 (1=是，0=否)
    p60_ma30            DECIMAL(10,4),                                   -- 60 分钟周期 - 30 日均线
    p60_break30         INT,                                             -- 60 分钟周期 - 是否突破 30 日均线 (1=是，0=否)
    p60_ma60            DECIMAL(10,4),                                   -- 60 分钟周期 - 60 日均线
    p60_break60         INT,                                             -- 60 分钟周期 - 是否突破 60 日均线 (1=是，0=否)
    p60_ma120           DECIMAL(10,4),                                   -- 60 分钟周期 - 120 日均线
    p60_break120        INT,                                             -- 60 分钟周期 - 是否突破 120 日均线 (1=是，0=否)
    p60_has_low_point   INT,                                             -- 60 分钟周期 - 是否出现低点 (1=是，0=否)
    p60_consecutive_low_point INT,                                       -- 60 分钟周期 - 连续低点天数
    p60_has_high_point  INT,                                             -- 60 分钟周期 - 是否出现高点 (1=是，0=否)
    p60_consecutive_high_point INT,                                      -- 60 分钟周期 - 连续高点天数
    p60_magic_nine      INT,                                             -- 60 分钟周期 - 神奇九转信号 (1-9)
    p60_limit_up        INT,                                             -- 60 分钟周期 - 涨停标志 (1=涨停)
    p60_limit_down      INT,                                             -- 60 分钟周期 - 跌停标志 (1=跌停)
    
    -- ==================== 120 分钟周期数据 (p120_*) ====================
    p120_open           DECIMAL(10,4),                                   -- 120 分钟周期 - 开盘价
    p120_close          DECIMAL(10,4),                                   -- 120 分钟周期 - 收盘价
    p120_high           DECIMAL(10,4),                                   -- 120 分钟周期 - 最高价
    p120_low            DECIMAL(10,4),                                   -- 120 分钟周期 - 最低价
    p120_change_rate    DECIMAL(10,4),                                   -- 120 分钟周期 - 涨跌幅 (%)
    p120_volume         BIGINT,                                          -- 120 分钟周期 - 成交量 (股)
    p120_volume_ratio   DECIMAL(10,2),                                   -- 120 分钟周期 - 量比
    p120_amplitude      DECIMAL(10,4),                                   -- 120 分钟周期 - 振幅 (%)
    p120_upper_shadow   DECIMAL(10,4),                                   -- 120 分钟周期 - 上影线长度
    p120_lower_shadow   DECIMAL(10,4),                                   -- 120 分钟周期 - 下影线长度
    p120_body           DECIMAL(10,4),                                   -- 120 分钟周期 - K 线实体长度
    p120_consecutive_yang INT,                                           -- 120 分钟周期 - 连续阳线天数
    p120_consecutive_yin INT,                                            -- 120 分钟周期 - 连续阴线天数
    p120_ma5            DECIMAL(10,4),                                   -- 120 分钟周期 - 5 日均线
    p120_break5         INT,                                             -- 120 分钟周期 - 是否突破 5 日均线 (1=是，0=否)
    p120_ma10           DECIMAL(10,4),                                   -- 120 分钟周期 - 10 日均线
    p120_break10        INT,                                             -- 120 分钟周期 - 是否突破 10 日均线 (1=是，0=否)
    p120_ma20           DECIMAL(10,4),                                   -- 120 分钟周期 - 20 日均线
    p120_break20        INT,                                             -- 120 分钟周期 - 是否突破 20 日均线 (1=是，0=否)
    p120_ma30           DECIMAL(10,4),                                   -- 120 分钟周期 - 30 日均线
    p120_break30        INT,                                             -- 120 分钟周期 - 是否突破 30 日均线 (1=是，0=否)
    p120_ma60           DECIMAL(10,4),                                   -- 120 分钟周期 - 60 日均线
    p120_break60        INT,                                             -- 120 分钟周期 - 是否突破 60 日均线 (1=是，0=否)
    p120_ma120          DECIMAL(10,4),                                   -- 120 分钟周期 - 120 日均线
    p120_break120       INT,                                             -- 120 分钟周期 - 是否突破 120 日均线 (1=是，0=否)
    p120_has_low_point  INT,                                             -- 120 分钟周期 - 是否出现低点 (1=是，0=否)
    p120_consecutive_low_point INT,                                      -- 120 分钟周期 - 连续低点天数
    p120_has_high_point INT,                                             -- 120 分钟周期 - 是否出现高点 (1=是，0=否)
    p120_consecutive_high_point INT,                                     -- 120 分钟周期 - 连续高点天数
    p120_magic_nine     INT,                                             -- 120 分钟周期 - 神奇九转信号 (1-9)
    p120_limit_up       INT,                                             -- 120 分钟周期 - 涨停标志 (1=涨停)
    p120_limit_down     INT,                                             -- 120 分钟周期 - 跌停标志 (1=跌停)
    
    -- ==================== 日周期数据 (pday_*) ====================
    pday_open           DECIMAL(10,4),                                   -- 日周期 - 开盘价
    pday_close          DECIMAL(10,4),                                   -- 日周期 - 收盘价
    pday_high           DECIMAL(10,4),                                   -- 日周期 - 最高价
    pday_low            DECIMAL(10,4),                                   -- 日周期 - 最低价
    pday_change_rate    DECIMAL(10,4),                                   -- 日周期 - 涨跌幅 (%)
    pday_volume         BIGINT,                                          -- 日周期 - 成交量 (股)
    pday_volume_ratio   DECIMAL(10,2),                                   -- 日周期 - 量比
    pday_amplitude      DECIMAL(10,4),                                   -- 日周期 - 振幅 (%)
    pday_upper_shadow   DECIMAL(10,4),                                   -- 日周期 - 上影线长度
    pday_lower_shadow   DECIMAL(10,4),                                   -- 日周期 - 下影线长度
    pday_body           DECIMAL(10,4),                                   -- 日周期 - K 线实体长度
    pday_consecutive_yang INT,                                           -- 日周期 - 连续阳线天数
    pday_consecutive_yin INT,                                            -- 日周期 - 连续阴线天数
    pday_ma5            DECIMAL(10,4),                                   -- 日周期 - 5 日均线
    pday_break5         INT,                                             -- 日周期 - 是否突破 5 日均线 (1=是，0=否)
    pday_ma10           DECIMAL(10,4),                                   -- 日周期 - 10 日均线
    pday_break10        INT,                                             -- 日周期 - 是否突破 10 日均线 (1=是，0=否)
    pday_ma20           DECIMAL(10,4),                                   -- 日周期 - 20 日均线
    pday_break20        INT,                                             -- 日周期 - 是否突破 20 日均线 (1=是，0=否)
    pday_ma30           DECIMAL(10,4),                                   -- 日周期 - 30 日均线
    pday_break30        INT,                                             -- 日周期 - 是否突破 30 日均线 (1=是，0=否)
    pday_ma60           DECIMAL(10,4),                                   -- 日周期 - 60 日均线
    pday_break60        INT,                                             -- 日周期 - 是否突破 60 日均线 (1=是，0=否)
    pday_ma120          DECIMAL(10,4),                                   -- 日周期 - 120 日均线
    pday_break120       INT,                                             -- 日周期 - 是否突破 120 日均线 (1=是，0=否)
    pday_has_low_point  INT,                                             -- 日周期 - 是否出现低点 (1=是，0=否)
    pday_consecutive_low_point INT,                                      -- 日周期 - 连续低点天数
    pday_has_high_point INT,                                             -- 日周期 - 是否出现高点 (1=是，0=否)
    pday_consecutive_high_point INT,                                     -- 日周期 - 连续高点天数
    pday_magic_nine     INT,                                             -- 日周期 - 神奇九转信号 (1-9)
    pday_limit_up       INT,                                             -- 日周期 - 涨停标志 (1=涨停)
    pday_limit_down     INT,                                             -- 日周期 - 跌停标志 (1=跌停)
    
    -- ==================== 分析指标 ====================
    buy_target_05       INT,                                             -- 买入目标位 0.5%: 该时刻后最高价是否超过当前最高价 0.5% (1=是，0=否)
    buy_target_1        INT,                                             -- 买入目标位 1%: 该时刻后最高价是否超过当前最高价 1% (1=是，0=否)
    buy_target_15       INT,                                             -- 买入目标位 1.5%: 该时刻后最高价是否超过当前最高价 1.5% (1=是，0=否)
    sell_target_05      INT,                                             -- 卖出目标位 0.5%: 该时刻后最低价是否低于当前最低价 0.5% (1=是，0=否)
    sell_target_1       INT,                                             -- 卖出目标位 1%: 该时刻后最低价是否低于当前最低价 1% (1=是，0=否)
    sell_target_15      INT,                                             -- 卖出目标位 1.5%: 该时刻后最低价是否低于当前最低价 1.5% (1=是，0=否)
    subsequent_high     DECIMAL(10,4),                                   -- 后续最高价：从该时刻到收盘的最高价
    subsequent_low      DECIMAL(10,4),                                   -- 后续最低价：从该时刻到收盘的最低价
    
    -- ==================== 系统字段 ====================
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,             -- 记录创建时间
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,             -- 记录更新时间

    -- ==================== 约束 ====================
    PRIMARY KEY (id)                                                     -- 主键：id = stock_code_trade_date_trade_time
    -- CONSTRAINT uk_stock_id UNIQUE (id)                                -- 唯一约束：同一记录只能有一条 (主键已保证唯一)
);

-- ============================================================
-- 索引创建
-- ============================================================

-- 主键索引 (id)
CREATE INDEX idx_id ON stock_analysis_result(id);

-- 股票代码索引 (常用查询条件)
CREATE INDEX idx_stock_code ON stock_analysis_result(stock_code);

-- 交易日期索引 (按日期查询)
CREATE INDEX idx_trade_date ON stock_analysis_result(trade_date);

-- 创建时间索引 (按导入时间查询)
CREATE INDEX idx_created_at ON stock_analysis_result(created_at);

-- ============================================================
-- 字段注释
-- ============================================================

COMMENT ON TABLE stock_analysis_result IS '股票分析结果表 - 存储 Flink 实时计算的股票技术指标和分析结果';

-- ==================== 主键和基本信息 ====================
COMMENT ON COLUMN stock_analysis_result.id IS '复合主键，由 stock_code_trade_date_trade_time 拼接而成，如：300251_2026-03-02_09:35:00';
COMMENT ON COLUMN stock_analysis_result.stock_code IS '股票代码，如：300251';
COMMENT ON COLUMN stock_analysis_result.stock_name IS '股票名称，如：光线传媒';
COMMENT ON COLUMN stock_analysis_result.trade_date IS '交易日期，如：2026-03-02';
COMMENT ON COLUMN stock_analysis_result.trade_time IS '交易时间，如：09:35:00';

-- ==================== 5 分钟周期数据 (p5_*) ====================
COMMENT ON COLUMN stock_analysis_result.p5_open IS '5 分钟周期 - 开盘价';
COMMENT ON COLUMN stock_analysis_result.p5_close IS '5 分钟周期 - 收盘价';
COMMENT ON COLUMN stock_analysis_result.p5_high IS '5 分钟周期 - 最高价';
COMMENT ON COLUMN stock_analysis_result.p5_low IS '5 分钟周期 - 最低价';
COMMENT ON COLUMN stock_analysis_result.p5_change_rate IS '5 分钟周期 - 涨跌幅 (%)';
COMMENT ON COLUMN stock_analysis_result.p5_volume IS '5 分钟周期 - 成交量 (股)';
COMMENT ON COLUMN stock_analysis_result.p5_volume_ratio IS '5 分钟周期 - 量比';
COMMENT ON COLUMN stock_analysis_result.p5_amplitude IS '5 分钟周期 - 振幅 (%)';
COMMENT ON COLUMN stock_analysis_result.p5_upper_shadow IS '5 分钟周期 - 上影线长度';
COMMENT ON COLUMN stock_analysis_result.p5_lower_shadow IS '5 分钟周期 - 下影线长度';
COMMENT ON COLUMN stock_analysis_result.p5_body IS '5 分钟周期 - K 线实体长度';
COMMENT ON COLUMN stock_analysis_result.p5_consecutive_yang IS '5 分钟周期 - 连续阳线天数';
COMMENT ON COLUMN stock_analysis_result.p5_consecutive_yin IS '5 分钟周期 - 连续阴线天数';
COMMENT ON COLUMN stock_analysis_result.p5_ma5 IS '5 分钟周期 - 5 日均线';
COMMENT ON COLUMN stock_analysis_result.p5_break5 IS '5 分钟周期 - 是否突破 5 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p5_ma10 IS '5 分钟周期 - 10 日均线';
COMMENT ON COLUMN stock_analysis_result.p5_break10 IS '5 分钟周期 - 是否突破 10 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p5_ma20 IS '5 分钟周期 - 20 日均线';
COMMENT ON COLUMN stock_analysis_result.p5_break20 IS '5 分钟周期 - 是否突破 20 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p5_ma30 IS '5 分钟周期 - 30 日均线';
COMMENT ON COLUMN stock_analysis_result.p5_break30 IS '5 分钟周期 - 是否突破 30 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p5_ma60 IS '5 分钟周期 - 60 日均线';
COMMENT ON COLUMN stock_analysis_result.p5_break60 IS '5 分钟周期 - 是否突破 60 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p5_ma120 IS '5 分钟周期 - 120 日均线';
COMMENT ON COLUMN stock_analysis_result.p5_break120 IS '5 分钟周期 - 是否突破 120 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p5_has_low_point IS '5 分钟周期 - 是否出现低点 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p5_consecutive_low_point IS '5 分钟周期 - 连续低点天数';
COMMENT ON COLUMN stock_analysis_result.p5_has_high_point IS '5 分钟周期 - 是否出现高点 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p5_consecutive_high_point IS '5 分钟周期 - 连续高点天数';
COMMENT ON COLUMN stock_analysis_result.p5_magic_nine IS '5 分钟周期 - 神奇九转信号 (1-9)';
COMMENT ON COLUMN stock_analysis_result.p5_limit_up IS '5 分钟周期 - 涨停标志 (1=涨停)';
COMMENT ON COLUMN stock_analysis_result.p5_limit_down IS '5 分钟周期 - 跌停标志 (1=跌停)';

-- ==================== 10 分钟周期数据 (p10_*) ====================
COMMENT ON COLUMN stock_analysis_result.p10_open IS '10 分钟周期 - 开盘价';
COMMENT ON COLUMN stock_analysis_result.p10_close IS '10 分钟周期 - 收盘价';
COMMENT ON COLUMN stock_analysis_result.p10_high IS '10 分钟周期 - 最高价';
COMMENT ON COLUMN stock_analysis_result.p10_low IS '10 分钟周期 - 最低价';
COMMENT ON COLUMN stock_analysis_result.p10_change_rate IS '10 分钟周期 - 涨跌幅 (%)';
COMMENT ON COLUMN stock_analysis_result.p10_volume IS '10 分钟周期 - 成交量 (股)';
COMMENT ON COLUMN stock_analysis_result.p10_volume_ratio IS '10 分钟周期 - 量比';
COMMENT ON COLUMN stock_analysis_result.p10_amplitude IS '10 分钟周期 - 振幅 (%)';
COMMENT ON COLUMN stock_analysis_result.p10_upper_shadow IS '10 分钟周期 - 上影线长度';
COMMENT ON COLUMN stock_analysis_result.p10_lower_shadow IS '10 分钟周期 - 下影线长度';
COMMENT ON COLUMN stock_analysis_result.p10_body IS '10 分钟周期 - K 线实体长度';
COMMENT ON COLUMN stock_analysis_result.p10_consecutive_yang IS '10 分钟周期 - 连续阳线天数';
COMMENT ON COLUMN stock_analysis_result.p10_consecutive_yin IS '10 分钟周期 - 连续阴线天数';
COMMENT ON COLUMN stock_analysis_result.p10_ma5 IS '10 分钟周期 - 5 日均线';
COMMENT ON COLUMN stock_analysis_result.p10_break5 IS '10 分钟周期 - 是否突破 5 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p10_ma10 IS '10 分钟周期 - 10 日均线';
COMMENT ON COLUMN stock_analysis_result.p10_break10 IS '10 分钟周期 - 是否突破 10 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p10_ma20 IS '10 分钟周期 - 20 日均线';
COMMENT ON COLUMN stock_analysis_result.p10_break20 IS '10 分钟周期 - 是否突破 20 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p10_ma30 IS '10 分钟周期 - 30 日均线';
COMMENT ON COLUMN stock_analysis_result.p10_break30 IS '10 分钟周期 - 是否突破 30 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p10_ma60 IS '10 分钟周期 - 60 日均线';
COMMENT ON COLUMN stock_analysis_result.p10_break60 IS '10 分钟周期 - 是否突破 60 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p10_ma120 IS '10 分钟周期 - 120 日均线';
COMMENT ON COLUMN stock_analysis_result.p10_break120 IS '10 分钟周期 - 是否突破 120 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p10_has_low_point IS '10 分钟周期 - 是否出现低点 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p10_consecutive_low_point IS '10 分钟周期 - 连续低点天数';
COMMENT ON COLUMN stock_analysis_result.p10_has_high_point IS '10 分钟周期 - 是否出现高点 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p10_consecutive_high_point IS '10 分钟周期 - 连续高点天数';
COMMENT ON COLUMN stock_analysis_result.p10_magic_nine IS '10 分钟周期 - 神奇九转信号 (1-9)';
COMMENT ON COLUMN stock_analysis_result.p10_limit_up IS '10 分钟周期 - 涨停标志 (1=涨停)';
COMMENT ON COLUMN stock_analysis_result.p10_limit_down IS '10 分钟周期 - 跌停标志 (1=跌停)';

-- ==================== 30 分钟周期数据 (p30_*) ====================
COMMENT ON COLUMN stock_analysis_result.p30_open IS '30 分钟周期 - 开盘价';
COMMENT ON COLUMN stock_analysis_result.p30_close IS '30 分钟周期 - 收盘价';
COMMENT ON COLUMN stock_analysis_result.p30_high IS '30 分钟周期 - 最高价';
COMMENT ON COLUMN stock_analysis_result.p30_low IS '30 分钟周期 - 最低价';
COMMENT ON COLUMN stock_analysis_result.p30_change_rate IS '30 分钟周期 - 涨跌幅 (%)';
COMMENT ON COLUMN stock_analysis_result.p30_volume IS '30 分钟周期 - 成交量 (股)';
COMMENT ON COLUMN stock_analysis_result.p30_volume_ratio IS '30 分钟周期 - 量比';
COMMENT ON COLUMN stock_analysis_result.p30_amplitude IS '30 分钟周期 - 振幅 (%)';
COMMENT ON COLUMN stock_analysis_result.p30_upper_shadow IS '30 分钟周期 - 上影线长度';
COMMENT ON COLUMN stock_analysis_result.p30_lower_shadow IS '30 分钟周期 - 下影线长度';
COMMENT ON COLUMN stock_analysis_result.p30_body IS '30 分钟周期 - K 线实体长度';
COMMENT ON COLUMN stock_analysis_result.p30_consecutive_yang IS '30 分钟周期 - 连续阳线天数';
COMMENT ON COLUMN stock_analysis_result.p30_consecutive_yin IS '30 分钟周期 - 连续阴线天数';
COMMENT ON COLUMN stock_analysis_result.p30_ma5 IS '30 分钟周期 - 5 日均线';
COMMENT ON COLUMN stock_analysis_result.p30_break5 IS '30 分钟周期 - 是否突破 5 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p30_ma10 IS '30 分钟周期 - 10 日均线';
COMMENT ON COLUMN stock_analysis_result.p30_break10 IS '30 分钟周期 - 是否突破 10 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p30_ma20 IS '30 分钟周期 - 20 日均线';
COMMENT ON COLUMN stock_analysis_result.p30_break20 IS '30 分钟周期 - 是否突破 20 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p30_ma30 IS '30 分钟周期 - 30 日均线';
COMMENT ON COLUMN stock_analysis_result.p30_break30 IS '30 分钟周期 - 是否突破 30 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p30_ma60 IS '30 分钟周期 - 60 日均线';
COMMENT ON COLUMN stock_analysis_result.p30_break60 IS '30 分钟周期 - 是否突破 60 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p30_ma120 IS '30 分钟周期 - 120 日均线';
COMMENT ON COLUMN stock_analysis_result.p30_break120 IS '30 分钟周期 - 是否突破 120 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p30_has_low_point IS '30 分钟周期 - 是否出现低点 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p30_consecutive_low_point IS '30 分钟周期 - 连续低点天数';
COMMENT ON COLUMN stock_analysis_result.p30_has_high_point IS '30 分钟周期 - 是否出现高点 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p30_consecutive_high_point IS '30 分钟周期 - 连续高点天数';
COMMENT ON COLUMN stock_analysis_result.p30_magic_nine IS '30 分钟周期 - 神奇九转信号 (1-9)';
COMMENT ON COLUMN stock_analysis_result.p30_limit_up IS '30 分钟周期 - 涨停标志 (1=涨停)';
COMMENT ON COLUMN stock_analysis_result.p30_limit_down IS '30 分钟周期 - 跌停标志 (1=跌停)';

-- ==================== 60 分钟周期数据 (p60_*) ====================
COMMENT ON COLUMN stock_analysis_result.p60_open IS '60 分钟周期 - 开盘价';
COMMENT ON COLUMN stock_analysis_result.p60_close IS '60 分钟周期 - 收盘价';
COMMENT ON COLUMN stock_analysis_result.p60_high IS '60 分钟周期 - 最高价';
COMMENT ON COLUMN stock_analysis_result.p60_low IS '60 分钟周期 - 最低价';
COMMENT ON COLUMN stock_analysis_result.p60_change_rate IS '60 分钟周期 - 涨跌幅 (%)';
COMMENT ON COLUMN stock_analysis_result.p60_volume IS '60 分钟周期 - 成交量 (股)';
COMMENT ON COLUMN stock_analysis_result.p60_volume_ratio IS '60 分钟周期 - 量比';
COMMENT ON COLUMN stock_analysis_result.p60_amplitude IS '60 分钟周期 - 振幅 (%)';
COMMENT ON COLUMN stock_analysis_result.p60_upper_shadow IS '60 分钟周期 - 上影线长度';
COMMENT ON COLUMN stock_analysis_result.p60_lower_shadow IS '60 分钟周期 - 下影线长度';
COMMENT ON COLUMN stock_analysis_result.p60_body IS '60 分钟周期 - K 线实体长度';
COMMENT ON COLUMN stock_analysis_result.p60_consecutive_yang IS '60 分钟周期 - 连续阳线天数';
COMMENT ON COLUMN stock_analysis_result.p60_consecutive_yin IS '60 分钟周期 - 连续阴线天数';
COMMENT ON COLUMN stock_analysis_result.p60_ma5 IS '60 分钟周期 - 5 日均线';
COMMENT ON COLUMN stock_analysis_result.p60_break5 IS '60 分钟周期 - 是否突破 5 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p60_ma10 IS '60 分钟周期 - 10 日均线';
COMMENT ON COLUMN stock_analysis_result.p60_break10 IS '60 分钟周期 - 是否突破 10 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p60_ma20 IS '60 分钟周期 - 20 日均线';
COMMENT ON COLUMN stock_analysis_result.p60_break20 IS '60 分钟周期 - 是否突破 20 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p60_ma30 IS '60 分钟周期 - 30 日均线';
COMMENT ON COLUMN stock_analysis_result.p60_break30 IS '60 分钟周期 - 是否突破 30 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p60_ma60 IS '60 分钟周期 - 60 日均线';
COMMENT ON COLUMN stock_analysis_result.p60_break60 IS '60 分钟周期 - 是否突破 60 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p60_ma120 IS '60 分钟周期 - 120 日均线';
COMMENT ON COLUMN stock_analysis_result.p60_break120 IS '60 分钟周期 - 是否突破 120 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p60_has_low_point IS '60 分钟周期 - 是否出现低点 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p60_consecutive_low_point IS '60 分钟周期 - 连续低点天数';
COMMENT ON COLUMN stock_analysis_result.p60_has_high_point IS '60 分钟周期 - 是否出现高点 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p60_consecutive_high_point IS '60 分钟周期 - 连续高点天数';
COMMENT ON COLUMN stock_analysis_result.p60_magic_nine IS '60 分钟周期 - 神奇九转信号 (1-9)';
COMMENT ON COLUMN stock_analysis_result.p60_limit_up IS '60 分钟周期 - 涨停标志 (1=涨停)';
COMMENT ON COLUMN stock_analysis_result.p60_limit_down IS '60 分钟周期 - 跌停标志 (1=跌停)';

-- ==================== 120 分钟周期数据 (p120_*) ====================
COMMENT ON COLUMN stock_analysis_result.p120_open IS '120 分钟周期 - 开盘价';
COMMENT ON COLUMN stock_analysis_result.p120_close IS '120 分钟周期 - 收盘价';
COMMENT ON COLUMN stock_analysis_result.p120_high IS '120 分钟周期 - 最高价';
COMMENT ON COLUMN stock_analysis_result.p120_low IS '120 分钟周期 - 最低价';
COMMENT ON COLUMN stock_analysis_result.p120_change_rate IS '120 分钟周期 - 涨跌幅 (%)';
COMMENT ON COLUMN stock_analysis_result.p120_volume IS '120 分钟周期 - 成交量 (股)';
COMMENT ON COLUMN stock_analysis_result.p120_volume_ratio IS '120 分钟周期 - 量比';
COMMENT ON COLUMN stock_analysis_result.p120_amplitude IS '120 分钟周期 - 振幅 (%)';
COMMENT ON COLUMN stock_analysis_result.p120_upper_shadow IS '120 分钟周期 - 上影线长度';
COMMENT ON COLUMN stock_analysis_result.p120_lower_shadow IS '120 分钟周期 - 下影线长度';
COMMENT ON COLUMN stock_analysis_result.p120_body IS '120 分钟周期 - K 线实体长度';
COMMENT ON COLUMN stock_analysis_result.p120_consecutive_yang IS '120 分钟周期 - 连续阳线天数';
COMMENT ON COLUMN stock_analysis_result.p120_consecutive_yin IS '120 分钟周期 - 连续阴线天数';
COMMENT ON COLUMN stock_analysis_result.p120_ma5 IS '120 分钟周期 - 5 日均线';
COMMENT ON COLUMN stock_analysis_result.p120_break5 IS '120 分钟周期 - 是否突破 5 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p120_ma10 IS '120 分钟周期 - 10 日均线';
COMMENT ON COLUMN stock_analysis_result.p120_break10 IS '120 分钟周期 - 是否突破 10 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p120_ma20 IS '120 分钟周期 - 20 日均线';
COMMENT ON COLUMN stock_analysis_result.p120_break20 IS '120 分钟周期 - 是否突破 20 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p120_ma30 IS '120 分钟周期 - 30 日均线';
COMMENT ON COLUMN stock_analysis_result.p120_break30 IS '120 分钟周期 - 是否突破 30 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p120_ma60 IS '120 分钟周期 - 60 日均线';
COMMENT ON COLUMN stock_analysis_result.p120_break60 IS '120 分钟周期 - 是否突破 60 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p120_ma120 IS '120 分钟周期 - 120 日均线';
COMMENT ON COLUMN stock_analysis_result.p120_break120 IS '120 分钟周期 - 是否突破 120 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p120_has_low_point IS '120 分钟周期 - 是否出现低点 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p120_consecutive_low_point IS '120 分钟周期 - 连续低点天数';
COMMENT ON COLUMN stock_analysis_result.p120_has_high_point IS '120 分钟周期 - 是否出现高点 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.p120_consecutive_high_point IS '120 分钟周期 - 连续高点天数';
COMMENT ON COLUMN stock_analysis_result.p120_magic_nine IS '120 分钟周期 - 神奇九转信号 (1-9)';
COMMENT ON COLUMN stock_analysis_result.p120_limit_up IS '120 分钟周期 - 涨停标志 (1=涨停)';
COMMENT ON COLUMN stock_analysis_result.p120_limit_down IS '120 分钟周期 - 跌停标志 (1=跌停)';

-- ==================== 日周期数据 (pday_*) ====================
COMMENT ON COLUMN stock_analysis_result.pday_open IS '日周期 - 开盘价';
COMMENT ON COLUMN stock_analysis_result.pday_close IS '日周期 - 收盘价';
COMMENT ON COLUMN stock_analysis_result.pday_high IS '日周期 - 最高价';
COMMENT ON COLUMN stock_analysis_result.pday_low IS '日周期 - 最低价';
COMMENT ON COLUMN stock_analysis_result.pday_change_rate IS '日周期 - 涨跌幅 (%)';
COMMENT ON COLUMN stock_analysis_result.pday_volume IS '日周期 - 成交量 (股)';
COMMENT ON COLUMN stock_analysis_result.pday_volume_ratio IS '日周期 - 量比';
COMMENT ON COLUMN stock_analysis_result.pday_amplitude IS '日周期 - 振幅 (%)';
COMMENT ON COLUMN stock_analysis_result.pday_upper_shadow IS '日周期 - 上影线长度';
COMMENT ON COLUMN stock_analysis_result.pday_lower_shadow IS '日周期 - 下影线长度';
COMMENT ON COLUMN stock_analysis_result.pday_body IS '日周期 - K 线实体长度';
COMMENT ON COLUMN stock_analysis_result.pday_consecutive_yang IS '日周期 - 连续阳线天数';
COMMENT ON COLUMN stock_analysis_result.pday_consecutive_yin IS '日周期 - 连续阴线天数';
COMMENT ON COLUMN stock_analysis_result.pday_ma5 IS '日周期 - 5 日均线';
COMMENT ON COLUMN stock_analysis_result.pday_break5 IS '日周期 - 是否突破 5 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.pday_ma10 IS '日周期 - 10 日均线';
COMMENT ON COLUMN stock_analysis_result.pday_break10 IS '日周期 - 是否突破 10 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.pday_ma20 IS '日周期 - 20 日均线';
COMMENT ON COLUMN stock_analysis_result.pday_break20 IS '日周期 - 是否突破 20 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.pday_ma30 IS '日周期 - 30 日均线';
COMMENT ON COLUMN stock_analysis_result.pday_break30 IS '日周期 - 是否突破 30 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.pday_ma60 IS '日周期 - 60 日均线';
COMMENT ON COLUMN stock_analysis_result.pday_break60 IS '日周期 - 是否突破 60 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.pday_ma120 IS '日周期 - 120 日均线';
COMMENT ON COLUMN stock_analysis_result.pday_break120 IS '日周期 - 是否突破 120 日均线 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.pday_has_low_point IS '日周期 - 是否出现低点 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.pday_consecutive_low_point IS '日周期 - 连续低点天数';
COMMENT ON COLUMN stock_analysis_result.pday_has_high_point IS '日周期 - 是否出现高点 (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.pday_consecutive_high_point IS '日周期 - 连续高点天数';
COMMENT ON COLUMN stock_analysis_result.pday_magic_nine IS '日周期 - 神奇九转信号 (1-9)';
COMMENT ON COLUMN stock_analysis_result.pday_limit_up IS '日周期 - 涨停标志 (1=涨停)';
COMMENT ON COLUMN stock_analysis_result.pday_limit_down IS '日周期 - 跌停标志 (1=跌停)';

-- ==================== 分析指标 ====================
COMMENT ON COLUMN stock_analysis_result.buy_target_05 IS '买入目标位 0.5%: 该时刻后最高价是否超过当前最高价 0.5% (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.buy_target_1 IS '买入目标位 1%: 该时刻后最高价是否超过当前最高价 1% (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.buy_target_15 IS '买入目标位 1.5%: 该时刻后最高价是否超过当前最高价 1.5% (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.sell_target_05 IS '卖出目标位 0.5%: 该时刻后最低价是否低于当前最低价 0.5% (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.sell_target_1 IS '卖出目标位 1%: 该时刻后最低价是否低于当前最低价 1% (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.sell_target_15 IS '卖出目标位 1.5%: 该时刻后最低价是否低于当前最低价 1.5% (1=是，0=否)';
COMMENT ON COLUMN stock_analysis_result.subsequent_high IS '后续最高价：从该时刻到收盘的最高价';
COMMENT ON COLUMN stock_analysis_result.subsequent_low IS '后续最低价：从该时刻到收盘的最低价';

-- ==================== 系统字段 ====================
COMMENT ON COLUMN stock_analysis_result.created_at IS '记录创建时间';
COMMENT ON COLUMN stock_analysis_result.updated_at IS '记录更新时间';

-- ============================================================
-- 示例查询
-- ============================================================

-- 查询某股票某天的所有数据
-- SELECT * FROM stock_analysis_result WHERE stock_code = '300251' AND trade_date = '2026-03-02' ORDER BY trade_time;

-- 根据 ID 查询
-- SELECT * FROM stock_analysis_result WHERE id = '300251_2026-03-02_09:35:00';

-- 查询触发买入信号的记录
-- SELECT id, stock_code, trade_time, p5_close, subsequent_high
--   FROM stock_analysis_result
--  WHERE trade_date = '2026-03-02' AND buy_target_1 = 1;

-- 查询某股票的最新数据
-- SELECT * FROM stock_analysis_result WHERE stock_code = '300251' ORDER BY trade_date DESC, trade_time DESC LIMIT 1;
