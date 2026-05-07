# -*- coding: utf-8 -*-
"""
修改 DailySleepAnalysis.scala 中的 readSleepData 函数，使用 rq 索引优化查询
"""

file_path = r"D:\windows\java\intellij20250103\project\lenganOffline\src\main\java\com\penumaai\DailySleepAnalysis.scala"

# 读取文件内容
with open(file_path, 'r', encoding='utf-8') as f:
    content = f.read()

# 原始代码
old_code = '''    // 定义要查询的列，避免读取不必要的大数据列
    val columns = Array("dev_id", "range", "move", "heart", "resp", "datetime", "phone")

    try {
      // 使用更具体的查询条件来减少数据量，直接在 SQL 层面过滤
      val df = measureTime("从数据库读取数据")(spark.read
        .jdbc(postgresUrl, tableName, props)
        .selectExpr(columns: _*)
        .filter(s"heart is not null and resp is not null and dev_id is not null and dev_id != '' and heart > 0 and rq >= $minDate and rq <= $maxDate"))'''

# 新代码 - 使用 rq 索引进行分区查询
new_code = '''    // 定义要查询的列，添加 rq 字段用于索引查询
    val columns = Array("dev_id", "range", "move", "heart", "resp", "datetime", "phone", "rq")

    try {
      // 使用分区读取优化，利用 rq 索引进行并行查询
      val df = measureTime("从数据库读取数据")(
        spark.read
          .jdbc(
            postgresUrl,
            tableName,
            Array(s"rq >= $minDate AND rq <= $maxDate"),  // 使用 rq 索引条件进行分区过滤
            props
          )
          .selectExpr(columns: _*)
          .filter(s"heart is not null and resp is not null and dev_id is not null and dev_id != '' and heart > 0")
      )'''

# 替换代码
if old_code in content:
    content = content.replace(old_code, new_code)
    # 写回文件
    with open(file_path, 'w', encoding='utf-8') as f:
        f.write(content)
    print("修改成功！")
    print("已更新 readSleepData 函数，使用 rq 索引进行分区查询优化")
else:
    print("未找到要替换的代码片段")
    print("请检查代码格式是否匹配")
